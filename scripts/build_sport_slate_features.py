"""Generic slate features join for non-NBA sports (side path, cutover OFF).

Reuses build_master_graded_sport attach (played-first L-windows). Adds join_via
tagging and step3-style defense when a defense CSV / step3 enrich exists.

  py -3.14 scripts/build_sport_slate_features.py --sport NHL --date 2026-12-10
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts import build_master_graded_sport as mg  # noqa: E402
from utils.pp_player_ids import fold_name, load_sport_map  # noqa: E402

_STEP1_GLOBS = {
    "NHL": ["step1_nhl_props.csv", "step1*.csv"],
    "CBB": ["step1_cbb.csv", "step1*.csv"],
    "WCBB": ["step1_wcbb.csv", "step1*.csv"],
    "CFB": ["step1_cfb.csv", "step1*.csv"],
    "TENNIS": ["step1_tennis_props.csv", "step1*.csv"],
    "GOLF": ["step1_golf_props.csv", "step1*.csv"],
    "WNBA": ["step1_wnba_props.csv", "step1*.csv", "step1_pp_props*.csv"],
    "MLB": ["step1_mlb_props.csv", "step1*.csv"],
    "SOCCER": ["step1_soccer_props.csv", "step1*.csv"],
}


def _find_step1(sport: str, day: str) -> Path:
    sport_l = sport.lower()
    patterns = _STEP1_GLOBS.get(sport, ["step1*.csv"])
    roots = [
        _REPO / "outputs" / day / sport_l,
        _REPO / "outputs" / day,
        _REPO / "Sports" / sport / "data" / "outputs",
        _REPO / "Sports" / sport,
    ]
    cands: list[Path] = []
    for root in roots:
        if not root.is_dir():
            continue
        for pat in patterns:
            cands.extend(root.glob(pat))
    # also search prior dated outputs
    if not cands:
        for p in sorted((_REPO / "outputs").glob(f"*/{sport_l}/step1*.csv"), reverse=True):
            cands.append(p)
            if len(cands) >= 5:
                break
    if not cands:
        raise FileNotFoundError(f"no step1 for {sport} near {day}")
    cands = sorted(set(cands), key=lambda p: p.stat().st_mtime, reverse=True)
    return cands[0]


def _blank_rate(series: pd.Series) -> float:
    s = series.astype(str).str.strip()
    return float((series.isna() | s.isin({"", "nan", "None", "none", "—", "-", "<NA>"})).mean())


def _enrich_defense(sport: str, day: str, board: pd.DataFrame) -> pd.DataFrame:
    sport_l = sport.lower()
    enrich_paths = [
        _REPO / "outputs" / day / sport_l / f"step3_{sport_l}_with_defense.csv",
        _REPO / "outputs" / day / sport_l / "step3_with_defense.csv",
        _REPO / "Sports" / sport / "data" / "outputs" / f"step3_{sport_l}_with_defense.csv",
        _REPO / "Sports" / sport / "data" / "outputs" / "step3_with_defense.csv",
        _REPO / "Sports" / sport / f"step3_{sport_l}_with_defense.csv",
    ]
    # NHL / CBB often stash step8 with Def Rank; prefer step3 when present
    for path in enrich_paths:
        if not path.is_file():
            continue
        extra = pd.read_csv(path, low_memory=False)
        if "projection_id" not in extra.columns or "projection_id" not in board.columns:
            continue
        need = [
            c
            for c in (
                "projection_id",
                "opp_team",
                "team",
                "OVERALL_DEF_RANK",
                "DEF_TIER",
                "opp_def_rank_prop",
                "Def Rank",
                "def_rank",
            )
            if c in extra.columns
        ]
        if len(need) <= 1:
            continue
        extra = extra[need].copy()
        extra["projection_id"] = extra["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True)
        board = board.copy()
        board["projection_id"] = board["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True)
        keep = ["projection_id"]
        for c in need:
            if c == "projection_id":
                continue
            if c not in board.columns or (c in {"opp_team", "team"} and _blank_rate(board[c]) > 0.2):
                keep.append(c)
        if len(keep) > 1:
            board = board.drop(columns=[c for c in keep if c != "projection_id" and c in board.columns], errors="ignore")
            board = board.merge(extra[keep].drop_duplicates("projection_id"), on="projection_id", how="left")
            print(f"  [enrich] {path.name} cols={keep[1:]}")
        break
    return board


def _tip_et_date(start_time: object, fallback: str) -> str:
    """ET calendar date of the tip. L-windows must be strictly before this day."""
    fb = str(fallback or "")[:10]
    raw = str(start_time or "").strip()
    if not raw or raw.lower() in {"nan", "none"}:
        return fb
    ts = pd.to_datetime(raw, errors="coerce", utc=True)
    if pd.isna(ts):
        ts = pd.to_datetime(raw, errors="coerce")
    if pd.isna(ts):
        return fb
    try:
        if getattr(ts, "tzinfo", None) is not None:
            ts = ts.tz_convert("America/New_York")
        else:
            ts = ts.tz_localize("UTC").tz_convert("America/New_York")
    except Exception:
        pass
    return str(ts.date())


def _board_rows(sport: str, day: str, board: pd.DataFrame) -> pd.DataFrame:
    id_map = load_sport_map(sport)
    pcol = next((c for c in ("player_name", "player", "Player") if c in board.columns), None)
    propcol = next((c for c in ("prop_type", "prop", "stat_type", "Prop") if c in board.columns), None)
    linecol = next((c for c in ("line", "line_score", "Line") if c in board.columns), None)
    pickcol = next((c for c in ("pick_type", "odds_type", "Pick Type") if c in board.columns), None)
    idcol = next((c for c in ("player_id", "pp_player_id") if c in board.columns), None)
    gcol = next((c for c in ("game_date", "Game Date", "match_date") if c in board.columns), None)
    startcol = next((c for c in ("start_time", "Start Time", "commence_time", "tip") if c in board.columns), None)
    if not all([pcol, propcol, linecol, pickcol]):
        raise ValueError(f"{sport} board missing columns: {list(board.columns)[:20]}")

    rows = []
    for r in board.itertuples(index=False):
        player = str(getattr(r, pcol) or "").strip()
        prop = str(getattr(r, propcol) or "").strip()
        pick_raw = str(getattr(r, pickcol) or "").strip().lower()
        pick = {
            "goblin": "Goblin",
            "demon": "Demon",
            "discount": "Discount",
            "promo": "Discount",
            "standard": "Standard",
        }.get(pick_raw, "Standard")
        line = pd.to_numeric(getattr(r, linecol), errors="coerce")
        if not player or not prop or pd.isna(line):
            continue
        pp_id = str(getattr(r, idcol) or "").strip().split(".")[0] if idcol else ""
        rec = id_map.get(pp_id) if pp_id else None
        if rec is None:
            rec = id_map.get(f"name:{fold_name(player)}")
        feature_key = rec.log_player_id if rec else ""
        via_hint = "id" if (rec and str(rec.log_player_id).isdigit()) else ("name" if rec else "")
        proj = ""
        for attr in ("projection_id", "pp_projection_id", "proj_id"):
            if hasattr(r, attr):
                proj = str(getattr(r, attr) or "").split(".")[0]
                if proj.lower() not in {"", "nan", "none"}:
                    break
        team = str(getattr(r, "team", "") or getattr(r, "Team", "") or "")
        opp = str(getattr(r, "opp_team", "") or getattr(r, "Opp", "") or getattr(r, "pp_opp_team", "") or "")
        gd = str(getattr(r, gcol) or "")[:10] if gcol else ""
        if not gd or gd.lower() in {"nan", "none"}:
            gd = day
        # Prefer tip ET date so prior_games excludes the prop's own box
        # (slate folder date can be tip+1 when tip is late ET).
        if startcol:
            gd = _tip_et_date(getattr(r, startcol, None), gd)
        sides = ("OVER",) if pick in {"Goblin", "Demon", "Discount"} else ("OVER", "UNDER")
        for side in sides:
            rows.append(
                {
                    "game_date": gd,
                    "player": player,
                    "pp_player_id": pp_id,
                    "feature_key": feature_key or fold_name(player),
                    "via_hint": via_hint,
                    "team": team,
                    "opp_team": opp,
                    "prop": prop,
                    "pick_type": pick,
                    "side": side,
                    "line": float(line),
                    "projection_id": proj,
                    "source": f"{sport.lower()}_slate_features",
                }
            )
    return pd.DataFrame(rows)


def _tag_join_via(feat: pd.DataFrame) -> pd.DataFrame:
    out = feat.copy()
    l5 = pd.to_numeric(out.get("l5_n"), errors="coerce").fillna(0)
    hint = out["via_hint"].astype(str) if "via_hint" in out.columns else pd.Series("", index=out.index)
    key = out["feature_key"].astype(str) if "feature_key" in out.columns else pd.Series("", index=out.index)
    stat = out["stat_col"].astype(str) if "stat_col" in out.columns else pd.Series("", index=out.index)
    via = np.where(
        (stat.str.len() == 0) | (stat.isin({"", "nan", "None"})),
        "no_prop",
        np.where(
            l5.le(0),
            np.where(hint.eq("id") | key.str.fullmatch(r"\d+"), "id_empty", "name_empty"),
            np.where(hint.eq("id") | key.str.fullmatch(r"\d+"), "id", "name"),
        ),
    )
    out["join_via"] = via
    if "minutes_l5_avg" in out.columns and "minutes_l5" not in out.columns:
        out["minutes_l5"] = out["minutes_l5_avg"]
    return out


def _attach_defense(feat: pd.DataFrame, board: pd.DataFrame) -> pd.DataFrame:
    out = feat.copy()
    src = board.copy()
    if "projection_id" not in src.columns:
        out["opp_def_rank"] = np.nan
        out["opp_def_tier"] = ""
        out["def_rank_source"] = "missing_board"
        return out
    src["projection_id"] = src["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
    keep = ["projection_id"]
    rename = {}
    for c, dest in (
        ("OVERALL_DEF_RANK", "opp_def_rank"),
        ("opp_def_rank_prop", "opp_def_rank"),
        ("Def Rank", "opp_def_rank"),
        ("def_rank", "opp_def_rank"),
        ("DEF_TIER", "opp_def_tier"),
        ("def_tier", "opp_def_tier"),
        ("Def Tier", "opp_def_tier"),
    ):
        if c in src.columns and dest not in rename.values():
            keep.append(c)
            rename[c] = dest
    src = src[keep].drop_duplicates("projection_id")
    out["projection_id"] = out["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
    out = out.drop(columns=[c for c in ("opp_def_rank", "opp_def_tier") if c in out.columns], errors="ignore")
    out = out.merge(src.rename(columns=rename), on="projection_id", how="left")
    out["opp_def_rank"] = pd.to_numeric(out.get("opp_def_rank"), errors="coerce")
    if "opp_def_tier" not in out.columns:
        out["opp_def_tier"] = ""
    out["def_rank_source"] = np.where(out["opp_def_rank"].notna(), "step3_or_board", "unmatched")
    return out


def build_one(sport: str, day: str) -> dict:
    sport = sport.upper()
    t0 = time.perf_counter()
    path = _find_step1(sport, day)
    board = pd.read_csv(path, low_memory=False)
    board["_step1_path"] = str(path)
    print(f"[{sport}] step1 {len(board):,} from {path}")
    board = _enrich_defense(sport, day, board)

    boxes, notes = mg.load_boxes(sport)
    for n in notes[:3]:
        print(f"  note: {n}")
    if boxes is None or boxes.empty:
        print(f"[{sport}] no boxes — features will be thin / no_prop heavy")
        boxes = pd.DataFrame()
    else:
        # CFB/NFL: drop August preseason when present
        if sport in {"NFL", "CFB"} and "game_date" in boxes.columns:
            gd = pd.to_datetime(boxes["game_date"], errors="coerce")
            pre = int((gd.dt.month == 8).sum())
            if pre:
                boxes = boxes.loc[gd.dt.month != 8].copy()
                print(f"  dropped {pre} August preseason box rows")
        print(f"[{sport}] boxes {len(boxes):,}")

    base = _board_rows(sport, day, board)
    print(f"[{sport}] feature rows {len(base):,}")
    if base.empty:
        raise SystemExit(f"{sport}: no feature rows")
    base["prop"] = [mg.canon_prop(sport, p) for p in base["prop"]]
    boxes_idx = mg.index_boxes(boxes) if not boxes.empty else {}
    print(
        f"[{sport}] box index name={sum(1 for k in boxes_idx if not str(k).isdigit())} "
        f"id={sum(1 for k in boxes_idx if str(k).isdigit())}"
    )
    feat = mg.attach_features(base, sport, boxes_idx) if boxes_idx else base.copy()
    if boxes_idx:
        feat = mg.attach_rest(feat, boxes_idx)
        try:
            feat = mg.attach_team_context(feat, sport, boxes)
        except Exception as exc:
            print(f"  [warn] team_context skipped: {exc}")
    else:
        for c in ("l5_hits", "l5_n", "l10_hits", "l10_n", "l5_avg", "l10_avg", "stat_col", "minutes_l5"):
            if c not in feat.columns:
                feat[c] = np.nan if c != "stat_col" else ""
    feat = _tag_join_via(feat)
    feat = _attach_defense(feat, board)

    elapsed = time.perf_counter() - t0
    out_dir = _REPO / "outputs" / day / sport.lower()
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"features_{sport.lower()}_{day}.parquet"
    feat.to_parquet(out, index=False)
    via = feat["join_via"].astype(str).value_counts(dropna=False).to_dict()
    report = {
        "date": day,
        "sport": sport,
        "rows": int(len(feat)),
        "elapsed_sec": round(elapsed, 2),
        "out": str(out),
        "step1": str(path),
        "join_via": {str(k): int(v) for k, v in via.items()},
        "l5_fill_pct": round(float(pd.to_numeric(feat["l5_n"], errors="coerce").fillna(0).gt(0).mean() * 100), 2),
        "cutover": "OFF",
    }
    rep = _REPO / "data" / "reports" / f"{sport.lower()}_slate_features_runtime_{day}.json"
    rep.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"WROTE {out} rows={len(feat):,} elapsed={elapsed:.2f}s l5_fill={report['l5_fill_pct']}% via={via}")
    return report


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sport", required=True)
    ap.add_argument("--date", required=True)
    args = ap.parse_args()
    build_one(str(args.sport).strip().upper(), str(args.date).strip()[:10])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
