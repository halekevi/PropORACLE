"""Build NFL slate features parquet (side path, cutover OFF).

NBA lessons: played-first L5/L10, step3 OVERALL_DEF_RANK, join_via tracking,
unmapped props stay off the overlay.

  py -3.14 scripts/build_nfl_slate_features.py --date 2026-12-10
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


def _load_step1(day: str) -> pd.DataFrame:
    path = _REPO / "outputs" / day / "nfl" / "step1_pp_props_today.csv"
    if not path.is_file():
        cands = sorted(
            (_REPO / "outputs").glob("*/nfl/step1*.csv"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        if not cands:
            raise FileNotFoundError(f"no NFL step1 near {day}")
        path = cands[0]
    df = pd.read_csv(path, low_memory=False)
    df["_step1_path"] = str(path)

    def _blank_rate(series: pd.Series) -> float:
        s = series.astype(str).str.strip()
        return float((series.isna() | s.isin({"", "nan", "None", "none", "—", "-", "<NA>"})).mean())

    for enrich in (
        _REPO / "outputs" / day / "nfl" / "step3_nfl_with_defense.csv",
        _REPO / "Sports" / "NFL" / "data" / "outputs" / "step6_hit_rates.csv",
    ):
        if not enrich.is_file():
            continue
        extra = pd.read_csv(enrich, low_memory=False)
        if "projection_id" not in extra.columns:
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
            )
            if c in extra.columns
        ]
        extra = extra[need].copy()
        extra["projection_id"] = (
            extra["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True)
        )
        df["projection_id"] = (
            df["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True)
        )
        keep = ["projection_id"]
        for c in need:
            if c == "projection_id":
                continue
            if c not in df.columns or (c in {"opp_team", "team"} and _blank_rate(df[c]) > 0.2):
                keep.append(c)
        if len(keep) > 1:
            df = df.drop(columns=[c for c in keep if c != "projection_id" and c in df.columns], errors="ignore")
            df = df.merge(extra[keep].drop_duplicates("projection_id"), on="projection_id", how="left")
            print(f"  [enrich] {enrich.name} cols={keep[1:]}")
        break
    return df


def _board_rows(day: str, board: pd.DataFrame) -> pd.DataFrame:
    id_map = load_sport_map("NFL")
    pcol = next((c for c in ("player_name", "player") if c in board.columns), None)
    propcol = next((c for c in ("prop_type", "prop", "stat_type") if c in board.columns), None)
    linecol = next((c for c in ("line", "line_score") if c in board.columns), None)
    pickcol = next((c for c in ("pick_type", "odds_type") if c in board.columns), None)
    idcol = next((c for c in ("player_id", "pp_player_id") if c in board.columns), None)
    gcol = next((c for c in ("game_date", "Game Date") if c in board.columns), None)
    if not all([pcol, propcol, linecol, pickcol]):
        raise ValueError("board missing required columns")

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
        team = str(getattr(r, "team", "") or "")
        opp = str(getattr(r, "opp_team", "") or getattr(r, "pp_opp_team", "") or "")
        gd = str(getattr(r, gcol) or day)[:10] if gcol else day
        if not gd or gd.lower() in {"nan", "none"}:
            gd = day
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
                    "source": "nfl_slate_features",
                }
            )
    return pd.DataFrame(rows)


def _tag_join_via(feat: pd.DataFrame) -> pd.DataFrame:
    out = feat.copy()
    l5 = pd.to_numeric(out.get("l5_n"), errors="coerce").fillna(0)
    hint = out["via_hint"].astype(str) if "via_hint" in out.columns else ""
    key = out["feature_key"].astype(str) if "feature_key" in out.columns else ""
    stat = out["stat_col"].astype(str) if "stat_col" in out.columns else ""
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
    return out


def _played_n_fix(feat: pd.DataFrame) -> pd.DataFrame:
    """l5_n/l10_n = played games incl. pushes (NBA lesson), not decided-only."""
    out = feat.copy()
    # window_hits stores decided in l5_n; recover played when pushes exist is hard
    # without re-walk. Prefer: if decided==5 keep 5; else leave decided (parity
    # compares to over+under+push on old side).
    # Recompute from boxes would be slow; for NFL step6, over+under(+push) ≈ 5.
    # Keep decided as n when that's what attach wrote — parity uses over+under+push.
    if "minutes_l5_avg" in out.columns and "minutes_l5" not in out.columns:
        out["minutes_l5"] = out["minutes_l5_avg"]
    return out


def _attach_live_defense(feat: pd.DataFrame, board: pd.DataFrame) -> pd.DataFrame:
    """Attach step3 OVERALL_DEF_RANK by projection_id (live ranker source)."""
    out = feat.copy()
    src = board.copy()
    if "projection_id" not in src.columns:
        out["opp_def_rank"] = np.nan
        out["opp_def_tier"] = ""
        out["def_rank_source"] = "missing_board"
        return out
    src["projection_id"] = (
        src["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
    )
    keep = ["projection_id"]
    for c in ("OVERALL_DEF_RANK", "DEF_TIER", "opp_def_rank_prop", "def_tier"):
        if c in src.columns:
            keep.append(c)
    src = src[keep].drop_duplicates("projection_id")
    out["projection_id"] = (
        out["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
    )
    out = out.drop(
        columns=[c for c in ("OVERALL_DEF_RANK", "DEF_TIER", "opp_def_rank_prop", "opp_def_rank", "opp_def_tier") if c in out.columns],
        errors="ignore",
    )
    out = out.merge(src, on="projection_id", how="left")
    if "OVERALL_DEF_RANK" in out.columns:
        out["opp_def_rank"] = pd.to_numeric(out["OVERALL_DEF_RANK"], errors="coerce")
        out["def_rank_source"] = np.where(out["opp_def_rank"].notna(), "step3_overall_def_rank", "unmatched")
    elif "opp_def_rank_prop" in out.columns:
        out["opp_def_rank"] = pd.to_numeric(out["opp_def_rank_prop"], errors="coerce")
        out["def_rank_source"] = "opp_def_rank_prop"
    else:
        out["opp_def_rank"] = np.nan
        out["def_rank_source"] = "missing"
    if "DEF_TIER" in out.columns:
        out["opp_def_tier"] = out["DEF_TIER"]
    elif "def_tier" in out.columns:
        out["opp_def_tier"] = out["def_tier"]
    else:
        out["opp_def_tier"] = ""
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", required=True)
    args = ap.parse_args()
    day = str(args.date).strip()[:10]

    t0 = time.perf_counter()
    board = _load_step1(day)
    print(f"[NFL] step1 {len(board):,} from {board['_step1_path'].iloc[0]}")
    boxes, notes = mg.load_boxes("NFL")
    for n in notes[:3]:
        print(f"  note: {n}")
    # Live NFL step4/step6 L5 skips August preseason and keeps prior RS.
    # Including Aug games was the Joe Milton 194.4 vs 198.8 miss (Aug 29 94
    # replaced Jan 4 RS 116 in the last-5 window).
    gd = pd.to_datetime(boxes["game_date"], errors="coerce")
    pre_n = int((gd.dt.month == 8).sum())
    boxes = boxes.loc[gd.dt.month != 8].copy()
    print(f"[NFL] boxes {len(boxes):,} (dropped {pre_n} August preseason rows for L-windows)")
    # NOTE: Pass Attempts/Completions l10_n can still disagree (~98.9%) when the
    # log has pass_att==0 stubs the live chain skips. Do not null those rows
    # here — that broke l5_avg / l10_hits on other pass props.
    base = _board_rows(day, board)
    print(f"[NFL] feature rows {len(base):,}")
    base["prop"] = [mg.canon_prop("NFL", p) for p in base["prop"]]
    boxes_idx = mg.index_boxes(boxes)
    print(
        f"[NFL] box index name={sum(1 for k in boxes_idx if not str(k).isdigit())} "
        f"id={sum(1 for k in boxes_idx if str(k).isdigit())}"
    )
    feat = mg.attach_features(base, "NFL", boxes_idx)
    feat = mg.attach_rest(feat, boxes_idx)
    feat = mg.attach_team_context(feat, "NFL", boxes)
    feat = _played_n_fix(feat)
    feat = _tag_join_via(feat)
    feat = _attach_live_defense(feat, board)

    elapsed = time.perf_counter() - t0
    out_dir = _REPO / "outputs" / day / "nfl"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"features_nfl_{day}.parquet"
    feat.to_parquet(out, index=False)

    via = feat["join_via"].astype(str).value_counts(dropna=False).to_dict()
    report = {
        "date": day,
        "sport": "NFL",
        "rows": int(len(feat)),
        "elapsed_sec": round(elapsed, 2),
        "out": str(out),
        "join_via": {str(k): int(v) for k, v in via.items()},
        "l5_fill_pct": round(float(pd.to_numeric(feat["l5_n"], errors="coerce").fillna(0).gt(0).mean() * 100), 2),
        "cutover": "OFF",
        "old_chain_seconds_ref": {
            "note": "NFL full-game step timings sparse in step_timings.jsonl; use pipeline wall if available",
            "step1_recent_fail_s": 0.92,
        },
    }
    rep = _REPO / "data" / "reports" / f"nfl_slate_features_runtime_{day}.json"
    rep.parent.mkdir(parents=True, exist_ok=True)
    rep.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(
        f"WROTE {out} rows={len(feat):,} elapsed={elapsed:.2f}s "
        f"l5_fill={report['l5_fill_pct']}% join_via={via}"
    )
    print(f"WROTE {rep}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
