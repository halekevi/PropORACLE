#!/usr/bin/env python3
"""Shadow-only feature watchlist. Logs tags and grades; never gates tickets.

Cells come from the 2026-12-21 chronological 60/20/20 scan (quintile cuts fixed
on the train split; Q5 means strictly above the 4th cut):

  NBA_STD_UNDER_L10GAP     NBA Standard UNDER, (L10 avg - line)/line <= -0.2235
  NBA_GOB_DISCOUNT_Q5      NBA Goblin OVER, Standard line - Goblin line > 5.0
  NBA_GOB_SEASONHIT_Q5     NBA Goblin OVER, season hit% > 79.1 (comparison cell)
  NBA_GOB_DISCOUNT_SEASONHIT  both of the above
  NBA_GOB_CV_Q5_FADE       NBA Goblin OVER, CV% > 71.0 (fade watch; expect below base)
  CFB_GOB_PROJGAP_Q5       CFB Goblin OVER, (projection - line)/line > 1.56

Tags use dated Step 8 only (pregame). Grades use graded_props_<date>.json
HIT/MISS. Output is data/reports/feature_shadow/ plus a rolling summary at
data/reports/feature_shadow_watchlist_latest.json. Nothing here is read by the
ticket builders.

  py -3.14 scripts/shadow_feature_watchlist.py --date 2026-12-20
  py -3.14 scripts/shadow_feature_watchlist.py --backfill --out-dir %TEMP%\\fsw
"""
from __future__ import annotations

import argparse
import json
import math
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from utils.goblin_demon_multiplier import BASE_POWER, goblin_factor, load_params  # noqa: E402

POWER3 = BASE_POWER[3]
STD_LEG_BREAK_EVEN = POWER3 ** (-1.0 / 3.0)

CELLS = {
    "NBA_STD_UNDER_L10GAP": {
        "sport": "NBA", "pick": "standard", "direction": "UNDER",
        "rule": "gap_l10_pct <= -0.223529",
        "backtest": {"train": [56.7, 1878], "val": [56.8, 229], "hold": [57.4, 502], "hold_wilson_lb": 53.0, "hold_base": 50.6},
    },
    "NBA_GOB_DISCOUNT_Q5": {
        "sport": "NBA", "pick": "goblin", "direction": "OVER",
        "rule": "standard_line - line > 5.0",
        "backtest": {"train": [79.2, 4085], "val": [78.7, 1340], "hold": [79.0, 1441], "hold_wilson_lb": 76.8, "hold_base": 68.8},
    },
    "NBA_GOB_SEASONHIT_Q5": {
        "sport": "NBA", "pick": "goblin", "direction": "OVER",
        "rule": "season_hit_pct > 79.1",
        "backtest": {"train": [76.3, 6957], "val": [75.6, 2316], "hold": [78.3, 2833], "hold_wilson_lb": 76.7, "hold_base": 67.0},
    },
    "NBA_GOB_DISCOUNT_SEASONHIT": {
        "sport": "NBA", "pick": "goblin", "direction": "OVER",
        "rule": "standard_line - line > 5.0 AND season_hit_pct > 79.1",
        "backtest": None,
    },
    "NBA_GOB_CV_Q5_FADE": {
        "sport": "NBA", "pick": "goblin", "direction": "OVER",
        "rule": "cv_pct > 71.0 (fade watch)",
        "backtest": {"train": [63.1, 6965], "val": [62.0, 1684], "hold": [64.0, 2531], "hold_wilson_lb": 62.1, "hold_base": 67.0},
    },
    "CFB_GOB_PROJGAP_Q5": {
        "sport": "CFB", "pick": "goblin", "direction": "OVER",
        "rule": "(projection - line)/line > 1.56",
        "backtest": {"train": [78.5, 1034], "val": [73.7, 114], "hold": [80.7, 228], "hold_wilson_lb": 75.1, "hold_base": 66.7},
    },
}

BASELINES = {
    "NBA_STD_UNDER_ALL": ("NBA", "standard", "UNDER"),
    "NBA_GOB_OVER_ALL": ("NBA", "goblin", "OVER"),
    "CFB_GOB_OVER_ALL": ("CFB", "goblin", "OVER"),
}


def norm_text(v) -> str:
    s = "" if v is None or (isinstance(v, float) and math.isnan(v)) else str(v)
    return re.sub(r"[^a-z0-9]+", "", s.lower())


def norm_pick(v) -> str:
    s = str(v or "").strip().lower()
    if s.startswith("gob"):
        return "goblin"
    if s.startswith("dem"):
        return "demon"
    return "standard"


def norm_dir(v) -> str:
    s = str(v or "").strip().upper()
    return "UNDER" if s.startswith("U") or s == "LESS" else "OVER"


def wilson_lb(hits: int, n: int, z: float = 1.96) -> float | None:
    if n <= 0:
        return None
    p = hits / n
    den = 1 + z * z / n
    center = p + z * z / (2 * n)
    adj = z * math.sqrt((p * (1 - p) + z * z / (4 * n)) / n)
    return (center - adj) / den


def _col(df: pd.DataFrame, *names: str) -> str | None:
    lower = {str(c).strip().lower(): c for c in df.columns}
    for n in names:
        if n in df.columns:
            return n
        if n.lower() in lower:
            return lower[n.lower()]
    return None


def _num(df: pd.DataFrame, *names: str) -> pd.Series:
    c = _col(df, *names)
    if c is None:
        return pd.Series([float("nan")] * len(df), index=df.index, dtype=float)
    return pd.to_numeric(df[c], errors="coerce")


def find_step8(root: Path, sport: str, date: str) -> Path | None:
    base = root / "outputs" / date
    cands = {
        "NBA": [base / f"step8_nba_direction_clean_{date}.xlsx", base / "step8_nba_direction_clean.xlsx"],
        "CFB": [base / "cfb" / f"step8_cfb_direction_clean_{date}.xlsx", base / "cfb" / "step8_cfb_direction_clean.xlsx"],
    }[sport]
    return next((p for p in cands if p.exists()), None)


def read_step8(path: Path) -> pd.DataFrame:
    xl = pd.ExcelFile(path)
    names = [s for s in xl.sheet_names if s != "_META"]
    sheet = next((s for s in ("ALL", "All Props", "Full Slate") if s in names), names[0])
    df = pd.read_excel(path, sheet_name=sheet)
    df.columns = [str(c).strip() for c in df.columns]
    if _col(df, "Player", "player") is None:
        raise ValueError(f"{path.name}: no player column")
    return df


def _history_standard_lines(root: Path, sport: str, date: str) -> dict[tuple[str, str], float]:
    db = root / "data" / "line_history.db"
    if not db.exists():
        return {}
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            h = pd.read_sql_query(
                "SELECT player, prop_type, standard_line, fetched_at FROM line_history "
                "WHERE sport = ? AND game_date = ? AND standard_line IS NOT NULL",
                con,
                params=(sport, date),
            )
        finally:
            con.close()
    except Exception:
        return {}
    if h.empty:
        return {}
    h["standard_line"] = pd.to_numeric(h["standard_line"], errors="coerce")
    h = h.dropna(subset=["standard_line"]).sort_values("fetched_at")
    h["_k"] = list(zip(h["player"].map(norm_text), h["prop_type"].map(norm_text)))
    return h.groupby("_k")["standard_line"].last().to_dict()


def board_features(root: Path, sport: str, date: str, df: pd.DataFrame, *, use_db: bool) -> pd.DataFrame:
    out = pd.DataFrame(
        {
            "player_raw": df[_col(df, "Player", "player")].astype(str),
            "player": df[_col(df, "Player", "player")].map(norm_text),
            "prop_raw": df[_col(df, "Prop", "prop_type", "prop_display", "prop", "Prop Type")].astype(str),
            "line": _num(df, "Line", "line", "line_num"),
            "pick": df[_col(df, "Pick Type", "pick_type")].map(norm_pick) if _col(df, "Pick Type", "pick_type") else "standard",
        }
    )
    out["prop"] = out["prop_raw"].map(norm_text)
    dir_c = _col(df, "Direction", "direction", "bet_direction", "final_bet_direction")
    out["direction"] = df[dir_c].map(norm_dir) if dir_c else "OVER"
    out.loc[out["pick"].isin(["goblin", "demon"]), "direction"] = "OVER"
    out["l10_avg"] = _num(df, "Intel L10 Avg", "Last 10 Avg", "stat_last10_avg", "avg_L10", "last10_avg")
    out["season_hit_pct"] = _num(df, "Season Hit%", "hr_season")
    out["cv_pct"] = _num(df, "CV%", "cv")
    out["projection"] = _num(df, "Projection", "projection", "proj_mu")
    out["standard_line"] = _num(df, "Standard Line", "standard_line")
    if use_db and out["standard_line"].isna().any():
        lut = _history_standard_lines(root, sport, date)
        if lut:
            fill = pd.Series([lut.get(k, float("nan")) for k in zip(out["player"], out["prop"])], index=out.index)
            out["standard_line"] = out["standard_line"].where(out["standard_line"].notna(), fill)
    is_std = out["pick"].eq("standard")
    std_lut = (
        out.loc[is_std, ["player", "prop", "line"]]
        .dropna(subset=["line"])
        .drop_duplicates(["player", "prop"])
        .set_index(["player", "prop"])["line"]
        .to_dict()
    )
    if std_lut:
        fill = pd.Series([std_lut.get(k, float("nan")) for k in zip(out["player"], out["prop"])], index=out.index)
        out["standard_line"] = out["standard_line"].where(out["standard_line"].notna(), fill)
    denom = out["line"].abs().clip(lower=0.5)
    out["gap_l10_pct"] = (out["l10_avg"] - out["line"]) / denom
    out["gap_proj_pct"] = (out["projection"] - out["line"]) / denom
    out["discount"] = out["standard_line"] - out["line"]
    return out


def tag_cells(sport: str, b: pd.DataFrame) -> pd.DataFrame:
    masks = {}
    if sport == "NBA":
        std_u = (b["pick"] == "standard") & (b["direction"] == "UNDER")
        gob = b["pick"] == "goblin"
        disc = b["discount"] > 5.0
        shit = b["season_hit_pct"] > 79.1
        masks["NBA_STD_UNDER_L10GAP"] = std_u & (b["gap_l10_pct"] <= -0.223529)
        masks["NBA_GOB_DISCOUNT_Q5"] = gob & disc
        masks["NBA_GOB_SEASONHIT_Q5"] = gob & shit
        masks["NBA_GOB_DISCOUNT_SEASONHIT"] = gob & disc & shit
        masks["NBA_GOB_CV_Q5_FADE"] = gob & (b["cv_pct"] > 71.0)
    elif sport == "CFB":
        masks["CFB_GOB_PROJGAP_Q5"] = (b["pick"] == "goblin") & (b["gap_proj_pct"] > 1.56)
    parts = []
    for cell, m in masks.items():
        sub = b[m.fillna(False)].copy()
        if sub.empty:
            continue
        sub.insert(0, "cell", cell)
        parts.append(sub)
    if not parts:
        return pd.DataFrame()
    tags = pd.concat(parts, ignore_index=True)
    g_exp = float(load_params().get("G_EXP", 1.0))

    def leg_factor(r) -> float:
        if r["pick"] != "goblin":
            return 1.0
        sl, ln = r["standard_line"], r["line"]
        if pd.isna(sl) or pd.isna(ln) or sl <= 0:
            return float("nan")
        return goblin_factor(ln / sl, g_exp)

    tags["leg_factor"] = tags.apply(leg_factor, axis=1)
    tags["power3_payout_same_legs"] = POWER3 * tags["leg_factor"] ** 3
    tags["leg_break_even"] = (STD_LEG_BREAK_EVEN / tags["leg_factor"]).clip(upper=1.0)
    return tags


def load_graded(root: Path, date: str) -> pd.DataFrame:
    path = root / "ui_runner" / "templates" / f"graded_props_{date}.json"
    if not path.exists():
        return pd.DataFrame()
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return pd.DataFrame()
    rows = []
    for r in payload.get("props") or []:
        res = str(r.get("result") or "").upper()
        if res not in ("HIT", "MISS"):
            continue
        pick = norm_pick(r.get("pick_type"))
        direction = "OVER" if pick in ("goblin", "demon") else norm_dir(r.get("direction") or r.get("over_under"))
        rows.append(
            {
                "sport": str(r.get("sport") or "").upper(),
                "player": norm_text(r.get("player")),
                "prop": norm_text(r.get("prop")),
                "line": pd.to_numeric(r.get("line"), errors="coerce"),
                "pick": pick,
                "direction": direction,
                "hit": 1 if res == "HIT" else 0,
            }
        )
    return pd.DataFrame(rows)


def process_date(root: Path, date: str, out_dir: Path, *, use_db: bool) -> dict:
    tags_all = []
    meta = {"date": date, "sports": {}}
    for sport in ("NBA", "CFB"):
        p = find_step8(root, sport, date)
        if p is None:
            meta["sports"][sport] = "no_step8"
            continue
        try:
            board = board_features(root, sport, date, read_step8(p), use_db=use_db)
        except Exception as exc:
            meta["sports"][sport] = f"step8_unreadable:{type(exc).__name__}"
            continue
        t = tag_cells(sport, board)
        meta["sports"][sport] = {"board_rows": int(len(board)), "tagged": int(len(t))}
        if not t.empty:
            t.insert(1, "sport", sport)
            tags_all.append(t)
    tags = pd.concat(tags_all, ignore_index=True) if tags_all else pd.DataFrame()

    graded = load_graded(root, date)
    baselines = {}
    if not graded.empty:
        for name, (sport, pick, direction) in BASELINES.items():
            g = graded[(graded.sport == sport) & (graded.pick == pick) & (graded.direction == direction)]
            baselines[name] = {"n": int(len(g)), "hits": int(g["hit"].sum()) if len(g) else 0}
    if not tags.empty:
        tags["line_key"] = tags["line"].round(2)
        tags["hit"] = pd.NA
        if not graded.empty:
            g = graded.copy()
            g["line_key"] = g["line"].round(2)
            keys = ["sport", "player", "prop", "line_key", "pick", "direction"]
            g = g.drop_duplicates(keys, keep="first")
            tags = tags.drop(columns=["hit"]).merge(g[keys + ["hit"]], on=keys, how="left")
    payload = {
        "date": date,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "shadow_only": True,
        "meta": meta,
        "baselines": baselines,
        "rows": [] if tags.empty else json.loads(
            tags.drop(columns=["line_key"], errors="ignore").to_json(orient="records", double_precision=4)
        ),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"feature_watch_{date}.json").write_text(json.dumps(payload, indent=1), encoding="utf-8")
    return payload


def summarize(out_dir: Path) -> dict:
    rows, base = [], {}
    for p in sorted(out_dir.glob("feature_watch_*.json")):
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            continue
        for r in d.get("rows") or []:
            r["date"] = d.get("date")
            rows.append(r)
        for name, b in (d.get("baselines") or {}).items():
            acc = base.setdefault(name, {"n": 0, "hits": 0})
            acc["n"] += int(b.get("n") or 0)
            acc["hits"] += int(b.get("hits") or 0)
    df = pd.DataFrame(rows)
    cells = {}
    for cell, spec in CELLS.items():
        sub = df[(df["cell"] == cell)] if not df.empty else df
        graded = sub[sub["hit"].notna()] if not sub.empty else sub
        n = int(len(graded))
        hits = int(pd.to_numeric(graded["hit"]).sum()) if n else 0
        p = hits / n if n else None
        lb = wilson_lb(hits, n)
        be = float(pd.to_numeric(graded["leg_break_even"], errors="coerce").mean()) if n else None
        pay = float(pd.to_numeric(graded["power3_payout_same_legs"], errors="coerce").mean()) if n else None
        ev3 = (pay * p ** 3 - 1.0) if (p is not None and pay is not None and not math.isnan(pay)) else None
        weekly = {}
        if n:
            wk = pd.to_datetime(graded["date"]).dt.strftime("%G-W%V")
            for w, part in graded.groupby(wk):
                weekly[w] = {"n": int(len(part)), "hr": round(100.0 * pd.to_numeric(part["hit"]).mean(), 1)}
        bname = {"NBA": {"standard": "NBA_STD_UNDER_ALL", "goblin": "NBA_GOB_OVER_ALL"}, "CFB": {"goblin": "CFB_GOB_OVER_ALL"}}[spec["sport"]][spec["pick"]]
        b = base.get(bname, {"n": 0, "hits": 0})
        base_hr = round(100.0 * b["hits"] / b["n"], 1) if b["n"] else None
        cells[cell] = {
            "rule": spec["rule"],
            "tagged": int(len(sub)),
            "graded_n": n,
            "hits": hits,
            "hr": None if p is None else round(100.0 * p, 1),
            "wilson_lb": None if lb is None else round(100.0 * lb, 1),
            "baseline": bname,
            "baseline_hr": base_hr,
            "lift_vs_baseline": None if p is None or base_hr is None else round(100.0 * p - base_hr, 1),
            "mean_leg_break_even": None if be is None or math.isnan(be) else round(100.0 * be, 1),
            "mean_power3_payout": None if pay is None or math.isnan(pay) else round(pay, 3),
            "power3_ev_per_dollar_iid": None if ev3 is None else round(ev3, 3),
            "clears_break_even_at_lb": (lb is not None and be is not None and not math.isnan(be) and lb > be),
            "ev_edge_pp": ev_edge(p, be),
            "ev_edge_at_lb_pp": ev_edge(lb, be),
            "weekly": weekly,
            "backtest": spec["backtest"],
        }
    summary = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "shadow_only": True,
        "note": (
            "Log only. No ticket builder reads this file. Break-even is the per-leg rate for a 3-leg "
            "Power slip of identical legs (Standard 6x -> 55.0%; Goblin scaled by goblin_factor). "
            "EV assumes independent legs."
        ),
        "dates": sorted({r.get("date") for r in rows if r.get("date")}),
        "baselines": {k: {**v, "hr": round(100.0 * v["hits"] / v["n"], 1) if v["n"] else None} for k, v in base.items()},
        "cells": cells,
        "ev_rank": ev_rank(cells),
    }
    return summary


def ev_edge(hit_rate: float | None, break_even: float | None) -> float | None:
    """Hit rate minus the leg break-even, in percentage points."""
    if hit_rate is None or break_even is None or math.isnan(break_even):
        return None
    return round(100.0 * (hit_rate - break_even), 1)


def ev_rank(cells: dict) -> list[dict]:
    """Cells ordered by edge over break-even at the Wilson lower bound (then raw edge).

    A steep Goblin haircut (break-even near 100%) ranks last even when its raw hit rate is high.
    """
    rows = [
        {
            "cell": name,
            "graded_n": c.get("graded_n"),
            "hr": c.get("hr"),
            "break_even": c.get("mean_leg_break_even"),
            "ev_edge_pp": c.get("ev_edge_pp"),
            "ev_edge_at_lb_pp": c.get("ev_edge_at_lb_pp"),
        }
        for name, c in cells.items()
    ]

    def key(r: dict) -> tuple:
        lb, raw = r["ev_edge_at_lb_pp"], r["ev_edge_pp"]
        return (lb is None, -(lb if lb is not None else 0.0), -(raw if raw is not None else 0.0))

    ranked = sorted(rows, key=key)
    for i, r in enumerate(ranked, 1):
        r["rank"] = i
    return ranked


def main() -> int:
    ap = argparse.ArgumentParser(description="Shadow-only feature watchlist (never gates tickets)")
    ap.add_argument("--date", default="", help="Slate date YYYY-MM-DD (default: yesterday ET)")
    ap.add_argument("--backfill", action="store_true", help="Tag + grade every date with an NBA/CFB step8 and graded_props")
    ap.add_argument("--repo-root", default=str(_ROOT), help="Where outputs/, data/, ui_runner/templates live")
    ap.add_argument("--out-dir", default="", help="Default: <repo-root>/data/reports/feature_shadow")
    ap.add_argument("--no-db", action="store_true", help="Skip line_history standard_line fallback")
    args = ap.parse_args()

    root = Path(args.repo_root)
    out_dir = Path(args.out_dir) if args.out_dir else root / "data" / "reports" / "feature_shadow"
    if args.backfill:
        dates = sorted(
            p.stem.replace("graded_props_", "")
            for p in (root / "ui_runner" / "templates").glob("graded_props_20*.json")
        )
    else:
        d = args.date or (datetime.now(timezone(timedelta(hours=-5))) - timedelta(days=1)).strftime("%Y-%m-%d")
        dates = [d]
    for d in dates:
        res = process_date(root, d, out_dir, use_db=not args.no_db)
        n = len(res["rows"])
        graded = sum(1 for r in res["rows"] if r.get("hit") is not None)
        print(f"[feature-watch] {d}: tagged={n} graded={graded} {res['meta']['sports']}")
    summary = summarize(out_dir)
    summary_path = (
        out_dir / "feature_shadow_watchlist_latest.json"
        if args.out_dir
        else root / "data" / "reports" / "feature_shadow_watchlist_latest.json"
    )
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    for cell, c in summary["cells"].items():
        print(
            f"  {cell:28s} n={c['graded_n']:5d} hr={c['hr']} lb={c['wilson_lb']} "
            f"base={c['baseline_hr']} be={c['mean_leg_break_even']} ev3={c['power3_ev_per_dollar_iid']}"
        )
    print("[feature-watch] EV rank (hit rate - break-even, at Wilson LB):")
    for r in summary["ev_rank"]:
        print(f"  {r['rank']:>2}. {r['cell']:28s} edge@lb={r['ev_edge_at_lb_pp']} edge={r['ev_edge_pp']} be={r['break_even']}")
    print(f"[feature-watch] summary -> {summary_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
