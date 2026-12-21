#!/usr/bin/env python3
"""
Closing line value (CLV) report from the FanDuel/DraftKings odds tape.

For every graded PrizePicks leg, find the same player/prop/line at each book and compare the
probability of the picked side at the first captured snapshot ("entry") with the last
snapshot before the game started ("close"). CLV > 0 means the market moved toward our side.

Uses Power de-vig when both sides were priced at entry and close, else the one-sided implied
probability of the picked side (vig roughly cancels in the difference). Report only: no
PrizePicks calls, no ticket or gate changes.

  py -3.14 scripts/report_clv_closing.py --start 2026-12-21 --end 2026-12-31
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

_SCRIPT_DIR = Path(__file__).resolve().parent
_ROOT = _SCRIPT_DIR.parent
sys.path.insert(0, str(_SCRIPT_DIR))
sys.path.insert(0, str(_ROOT))

from combined_slate_tickets import _canon_join_prop, _join_sport_key, _norm_player_join  # noqa: E402
from utils.book_line_ladder import american_to_prob, load_history, power_devig  # noqa: E402
from utils.grade_cell_exclusions import row_reason  # noqa: E402

GROUPS = ("Std OVER", "Std UNDER", "Goblin", "Demon")
SNAP_KEYS = ["book", "_js", "_jp", "_jpr", "line", "kind"]


def pick_group(pick_type: object, direction: object) -> str:
    p = str(pick_type or "").strip().lower()
    d = str(direction or "").strip().upper()
    if p.startswith("gob"):
        return "Goblin"
    if p.startswith("dem"):
        return "Demon"
    if p.startswith("std") or p.startswith("stand"):
        return "Std UNDER" if d == "UNDER" else "Std OVER"
    return ""


def _keys(df: pd.DataFrame, sport: str, player: str, prop: str) -> pd.DataFrame:
    out = df.copy()
    out["_js"] = out[sport].map(_join_sport_key)
    out["_jp"] = out[player].map(_norm_player_join)
    out["_jpr"] = [_canon_join_prop(a, b) for a, b in zip(out["_js"], out[prop])]
    out["line"] = pd.to_numeric(out["line"], errors="coerce")
    return out.dropna(subset=["line"])


def snapshot_probs(rungs: pd.DataFrame) -> pd.DataFrame:
    """One row per book/player/prop/line/kind/hour with Over and Under implied + Power fair."""
    if rungs is None or rungs.empty:
        return pd.DataFrame()
    r = _keys(rungs, "sport", "player", "prop")
    r["side"] = r["side"].astype(str).str.upper()
    r["hour"] = pd.to_datetime(r["fetched_at"], utc=True, errors="coerce").dt.floor("h")
    r["p"] = r["american_odds"].map(american_to_prob)
    r = r.dropna(subset=["hour", "p"])
    if "event_start" not in r.columns:
        r["event_start"] = ""
    idx = SNAP_KEYS + ["hour"]
    ov = r[r["side"].eq("OVER")].drop_duplicates(idx, keep="last").set_index(idx)
    un = r[r["side"].eq("UNDER")].drop_duplicates(idx, keep="last").set_index(idx)
    snap = pd.DataFrame({"over_p": ov["p"], "event_start": ov["event_start"]}).join(
        un[["p"]].rename(columns={"p": "under_p"}), how="outer"
    )
    snap["event_start"] = snap["event_start"].fillna("")
    snap["fair_over_power"] = [
        power_devig(o, u) if pd.notna(o) and pd.notna(u) else np.nan
        for o, u in zip(snap["over_p"], snap["under_p"])
    ]
    return snap.reset_index()


def _graded_legs(root: Path, days: list[str]) -> pd.DataFrame:
    rows = []
    for d in days:
        path = root / "ui_runner" / "templates" / f"graded_props_{d}.json"
        if not path.is_file():
            path = root / "mobile" / "www" / f"graded_props_{d}.json"
        if not path.is_file():
            continue
        try:
            props = json.loads(path.read_text(encoding="utf-8")).get("props") or []
        except (OSError, json.JSONDecodeError):
            continue
        for p in props:
            if not isinstance(p, dict) or row_reason(p, date=d):
                continue
            grp = pick_group(p.get("pick_type"), p.get("direction"))
            if not grp:
                continue
            rows.append(
                {
                    "slate_date": d,
                    "sport": p.get("sport"),
                    "player": p.get("player"),
                    "prop": p.get("prop"),
                    "line": p.get("line"),
                    "direction": str(p.get("direction") or "").upper(),
                    "group": grp,
                    "on_ticket": bool(p.get("on_ticket")),
                    "result": str(p.get("result") or "").upper(),
                }
            )
    if not rows:
        return pd.DataFrame()
    return _keys(pd.DataFrame(rows), "sport", "player", "prop")


def _pp_starts(root: Path, days: list[str]) -> dict[tuple[str, str, str], pd.Timestamp]:
    """Game start per (date, sport key, player key) from PrizePicks step1 files already on disk."""
    out: dict[tuple[str, str, str], pd.Timestamp] = {}
    for d in days:
        for path in (root / "outputs" / d).glob("*/step1*.csv"):
            try:
                df = pd.read_csv(path, low_memory=False)
            except Exception:
                continue
            pcol = next((c for c in ("player", "player_name") if c in df.columns), None)
            scol = next((c for c in ("start_time", "game_start", "start") if c in df.columns), None)
            if not pcol or not scol:
                continue
            scol_sport = next((c for c in ("sport", "league") if c in df.columns), None)
            sports = df[scol_sport] if scol_sport else pd.Series(path.parent.name, index=df.index)
            ts = pd.to_datetime(df[scol], utc=True, errors="coerce")
            for s, pl, t in zip(sports.map(_join_sport_key), df[pcol], ts):
                if pd.notna(t):
                    out.setdefault((d, s, _norm_player_join(pl)), t)
    return out


def score_clv(legs: pd.DataFrame, snaps: pd.DataFrame, starts: dict | None = None) -> pd.DataFrame:
    """One row per (leg, book) with entry/close probability of the picked side and CLV."""
    if legs is None or legs.empty or snaps is None or snaps.empty:
        return pd.DataFrame()
    starts = starts or {}
    m = legs.merge(snaps, on=["_js", "_jp", "_jpr", "line"])
    if m.empty:
        return pd.DataFrame()
    m["kind_rank"] = (m["kind"].astype(str) != "main").astype(int)
    out = []
    leg_book = ["slate_date", "_js", "_jp", "_jpr", "line", "group", "direction", "book"]
    for _, g in m.groupby(leg_book, sort=False):
        g = g.sort_values(["kind_rank", "hour"])
        g = g[g["kind"] == g["kind"].iloc[0]].sort_values("hour")
        known = g["event_start"].astype(str).str.strip()
        known = known[known.ne("") & known.ne("nan")]
        start = pd.to_datetime(known.iloc[0], utc=True, errors="coerce") if not known.empty else pd.NaT
        if pd.isna(start):
            start = starts.get((g["slate_date"].iloc[0], g["_js"].iloc[0], g["_jp"].iloc[0]), pd.NaT)
        pre = g[g["hour"] < start] if pd.notna(start) else g
        if pre["hour"].nunique() < 2:
            continue
        entry, close = pre.iloc[0], pre.iloc[-1]
        over = g["direction"].iloc[0] != "UNDER"
        if pd.notna(entry["fair_over_power"]) and pd.notna(close["fair_over_power"]):
            method = "two_sided_power"
            pe = entry["fair_over_power"] if over else 1 - entry["fair_over_power"]
            pc = close["fair_over_power"] if over else 1 - close["fair_over_power"]
        else:
            col = "over_p" if over else "under_p"
            pe, pc = entry[col], close[col]
            method = "one_sided"
        if pd.isna(pe) or pd.isna(pc):
            continue
        first = g.iloc[0]
        out.append(
            {
                "slate_date": first["slate_date"],
                "sport": first["sport"],
                "player": first["player"],
                "prop": first["prop"],
                "line": float(first["line"]),
                "group": first["group"],
                "direction": first["direction"],
                "on_ticket": bool(first["on_ticket"]),
                "result": first["result"],
                "book": first["book"],
                "kind": first["kind"],
                "method": method,
                "start_known": bool(pd.notna(start)),
                "entry_hour": str(entry["hour"]),
                "close_hour": str(close["hour"]),
                "p_entry": float(pe),
                "p_close": float(pc),
                "clv": float(pc - pe),
            }
        )
    return pd.DataFrame(out)


def summarize(clv: pd.DataFrame, by: list[str]) -> list[dict]:
    if clv is None or clv.empty:
        return []
    rows = []
    for key, g in clv.groupby(by, sort=True):
        key = key if isinstance(key, tuple) else (key,)
        rows.append(
            {
                **dict(zip(by, key)),
                "n": int(len(g)),
                "mean_clv_pp": round(float(g["clv"].mean()) * 100, 3),
                "median_clv_pp": round(float(g["clv"].median()) * 100, 3),
                "pct_beat_close": round(float((g["clv"] > 0).mean()) * 100, 1),
                "pct_flat": round(float((g["clv"].abs() < 1e-9).mean()) * 100, 1),
                "two_sided_share": round(float((g["method"] == "two_sided_power").mean()) * 100, 1),
                "start_known_share": round(float(g["start_known"].mean()) * 100, 1),
            }
        )
    return rows


def main() -> None:
    ap = argparse.ArgumentParser(description="CLV vs pre-tip close from the FD/DK odds tape (report only)")
    ap.add_argument("--start", default="")
    ap.add_argument("--end", default="")
    ap.add_argument("--repo-root", default=str(_ROOT))
    ap.add_argument("--out-json", default="")
    args = ap.parse_args()

    root = Path(args.repo_root)
    end = date.fromisoformat(args.end) if args.end else date.today() - timedelta(days=1)
    start = date.fromisoformat(args.start) if args.start else end - timedelta(days=13)
    days = [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]

    rungs = load_history(root, "rungs", months={d[:7] for d in days})
    if not rungs.empty:
        rungs = rungs[rungs["slate_date"].astype(str).isin(days)]
    snaps = snapshot_probs(rungs)
    legs = _graded_legs(root, days)
    clv = score_clv(legs, snaps, _pp_starts(root, days))

    report = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window": {"start": days[0], "end": days[-1]},
        "inputs": {
            "rung_rows": int(len(rungs)),
            "snapshot_hours": int(snaps["hour"].nunique()) if not snaps.empty else 0,
            "graded_legs": int(len(legs)),
            "scored_leg_books": int(len(clv)),
        },
        "by_group": summarize(clv, ["group"]),
        "by_group_on_ticket": summarize(clv[clv["on_ticket"]] if not clv.empty else clv, ["group"]),
        "by_sport_group": summarize(clv, ["sport", "group"]),
        "by_group_method": summarize(clv, ["group", "method"]),
        "note": "CLV = close - entry probability of the picked side, in percentage points. Report only.",
    }
    out = Path(args.out_json) if args.out_json else root / "data" / "reports" / "clv" / "clv_latest.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    if not clv.empty and not args.out_json:
        clv.to_csv(out.parent / f"clv_legs_{days[0]}_{days[-1]}.csv", index=False)
    print(f"[clv] {days[0]}..{days[-1]} rungs={len(rungs)} hours={report['inputs']['snapshot_hours']} "
          f"legs={len(legs)} scored={len(clv)} -> {out}")
    for r in report["by_group"]:
        print(f"  {r['group']:<10} n={r['n']:>5}  mean CLV {r['mean_clv_pp']:+.2f}pp  beat close {r['pct_beat_close']:.1f}%  "
              f"two-sided {r['two_sided_share']:.0f}%")
    if not report["by_group"]:
        print("  no legs had two pre-tip snapshots at the same line yet")


if __name__ == "__main__":
    main()
