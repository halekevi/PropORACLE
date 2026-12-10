"""Build NBA slate features parquet (side path, cutover OFF).

Same design as soccer's build_slate_features: one row per prop/side, L5/L10
from boxes strictly before the slate date, plus opp defense rank / role / minutes.

Does not wire into the nightly pipeline. Writes only:
  outputs/<date>/nba/features_nba_<date>.parquet
  data/reports/nba_slate_features_runtime_<date>.json

  py -3.14 scripts/build_nba_slate_features.py --date 2026-12-10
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

from scripts import build_master_graded_nba as nba  # noqa: E402
from utils.pp_player_ids import fold_name, load_sport_map  # noqa: E402


def _load_step1(day: str) -> pd.DataFrame:
    path = _REPO / "outputs" / day / "nba" / "step1_pp_props_today.csv"
    if not path.is_file():
        cands = sorted(
            (_REPO / "outputs").glob("*/nba/step1*.csv"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        if not cands:
            raise FileNotFoundError(f"no NBA step1 near {day}")
        path = cands[0]
    df = pd.read_csv(path, low_memory=False)
    df["_step1_path"] = str(path)
    # Day-ahead step1 often leaves opp_team blank (NaN); step3 has the matchup.
    def _blank_rate(series: pd.Series) -> float:
        s = series.astype(str).str.strip()
        return float((series.isna() | s.isin({"", "nan", "None", "none", "—", "-", "<NA>"})).mean())

    for enrich in (
        _REPO / "outputs" / day / "nba" / "step3_with_defense.csv",
        _REPO / "outputs" / day / "nba" / "step5_with_hit_rates.csv",
    ):
        if not enrich.is_file():
            continue
        extra = pd.read_csv(enrich, low_memory=False)
        need = [c for c in ("projection_id", "opp_team", "team", "nba_player_id") if c in extra.columns]
        if "projection_id" not in need:
            continue
        extra = extra[need].copy()
        extra["projection_id"] = (
            extra["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True)
        )
        df["projection_id"] = (
            df["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True)
        )
        keep = ["projection_id"]
        for c in ("opp_team", "team", "nba_player_id"):
            if c in extra.columns and (c not in df.columns or _blank_rate(df[c]) > 0.2):
                keep.append(c)
        if len(keep) > 1:
            df = df.drop(
                columns=[c for c in keep if c != "projection_id" and c in df.columns],
                errors="ignore",
            )
            df = df.merge(extra[keep].drop_duplicates("projection_id"), on="projection_id", how="left")
            print(
                f"  [enrich] {enrich.name} cols={keep[1:]} "
                f"opp_blank={_blank_rate(df['opp_team']) if 'opp_team' in df.columns else 1:.2f}"
            )
        break
    return df


def _load_boxes_with_id() -> pd.DataFrame:
    """Like nba.load_boxes but keep espn_athlete_id for ID-first joins."""
    db = _REPO / "data" / "cache" / "proporacle_ref.db"
    boxes = nba.load_boxes(db)
    # Re-pull id column and merge onto name+date+team when missing from load_boxes.
    import sqlite3

    con = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
    ids = pd.read_sql(
        "SELECT game_date, player, team, espn_athlete_id FROM nba "
        "WHERE espn_athlete_id IS NOT NULL AND TRIM(espn_athlete_id) != ''",
        con,
    )
    con.close()
    ids["game_date"] = ids["game_date"].astype(str).str[:10]
    ids["espn_athlete_id"] = (
        ids["espn_athlete_id"].astype(str).str.replace(r"\.0$", "", regex=True).str.strip()
    )
    ids["k"] = ids["player"].map(nba.nm)
    ids["team_n"] = ids["team"].map(nba.norm_team)
    boxes = boxes.merge(
        ids[["game_date", "k", "team_n", "espn_athlete_id"]].drop_duplicates(
            ["game_date", "k", "team_n"]
        ),
        on=["game_date", "k", "team_n"],
        how="left",
    )
    return boxes


def _index_boxes_dual(boxes: pd.DataFrame) -> dict[str, dict]:
    """Index by folded name and by espn_athlete_id (ID wins when both present)."""
    by_name = nba.index_boxes(boxes)
    out = dict(by_name)
    if "espn_athlete_id" not in boxes.columns:
        return out
    for eid, g in boxes.dropna(subset=["espn_athlete_id"]).groupby("espn_athlete_id", sort=False):
        eid_s = str(eid).strip()
        if not eid_s or eid_s.lower() in {"nan", "none"}:
            continue
        g = g.sort_values("game_date").reset_index(drop=True)
        out[eid_s] = {"df": g, "dates": g["game_date"].to_numpy()}
    return out


def _attach_features_keyed(df: pd.DataFrame, boxes_idx: dict[str, dict]) -> pd.DataFrame:
    """nba.attach_features but look up feature_key first, then folded player name."""
    n = len(df)
    l5_hits = np.full(n, np.nan)
    l5_n = np.zeros(n)
    l10_hits = np.full(n, np.nan)
    l10_n = np.zeros(n)
    l5_avg = np.full(n, np.nan)
    l10_avg = np.full(n, np.nan)
    gap = np.full(n, np.nan)
    minutes_l5 = np.full(n, np.nan)
    starter_l5 = np.full(n, np.nan)
    join_via = np.empty(n, dtype=object)

    keys = df["feature_key"].astype(str).to_numpy()
    players = df["player"].astype(str).to_numpy()
    props = df["prop"].to_numpy()
    lines = pd.to_numeric(df["line"], errors="coerce").to_numpy()
    sides = df["side"].astype(str).to_numpy()
    dates = df["game_date"].astype(str).to_numpy()

    for i in range(n):
        col = nba.prop_col(props[i])
        if not col or np.isnan(lines[i]):
            join_via[i] = "no_prop"
            continue
        key = str(keys[i] or "").strip()
        prec = boxes_idx.get(key) if key else None
        via = "id"
        if prec is None:
            prec = boxes_idx.get(nba.nm(players[i]))
            via = "name"
        if prec is None:
            join_via[i] = "miss"
            continue
        prior = nba.prior_games(prec, dates[i])
        if prior.empty or col not in prior.columns:
            join_via[i] = f"{via}_empty"
            continue
        line = float(lines[i])
        side = str(sides[i]).upper()
        # Match step4: walk calendar DESC, skip DNP-zero, then take last N played.
        # (window_hits alone does prior.tail(N) first — that is calendar-then-drop.)
        played = prior
        if "minutes" in prior.columns:
            mins = pd.to_numeric(prior["minutes"], errors="coerce").fillna(0)
            played = prior.loc[mins > 0]
        h5, _dec5, a5, g5, _sd5 = nba.window_hits(played, col, line, side, 5)
        h10, _dec10, a10, _, _ = nba.window_hits(played, col, line, side, 10)
        # n = played games in the window (incl. pushes), matching step5 line_games_played_*.
        # window_hits' second return is decided-only (excludes pushes).
        def _played_n(frame: pd.DataFrame, c: str, k: int) -> float:
            if frame.empty or c not in frame.columns:
                return 0.0
            vals = pd.to_numeric(frame.tail(k)[c], errors="coerce")
            return float(vals.notna().sum())

        l5_hits[i], l5_n[i] = h5, _played_n(played, col, 5)
        l10_hits[i], l10_n[i] = h10, _played_n(played, col, 10)
        l5_avg[i], l10_avg[i] = a5, a10
        gap[i] = g5
        last_played = played.tail(5)
        minutes_l5[i] = float(pd.to_numeric(last_played["minutes"], errors="coerce").mean())
        if "starter_use" in last_played.columns and not last_played.empty:
            st = pd.to_numeric(last_played["starter_use"], errors="coerce")
            if st.notna().any():
                starter_l5[i] = float(st.mean())
        join_via[i] = via

    out = df.copy()
    out["l5_hits"] = l5_hits
    out["l5_n"] = l5_n
    out["l10_hits"] = l10_hits
    out["l10_n"] = l10_n
    out["l5_avg"] = l5_avg
    out["l10_avg"] = l10_avg
    out["gap"] = gap
    out["minutes_l5"] = minutes_l5
    out["starter_l5_rate"] = starter_l5
    out["join_via"] = join_via
    return out


def _attach_step3_defense(feat: pd.DataFrame) -> pd.DataFrame:
    """Overwrite opp_def_rank with the live step3 OVERALL_DEF_RANK.

    Ranker / tickets / badges use Sports/NBA/data/cache/defense_team_summary.csv
    via step3 (OVERALL_DEF_RANK + DEF_TIER), not day-as-of L10 pts-allowed.
    """
    path = _REPO / "Sports" / "NBA" / "data" / "cache" / "defense_team_summary.csv"
    if not path.is_file():
        path = _REPO / "Sports" / "NBA" / "data" / "defense_team_summary.csv"
    if not path.is_file():
        feat["opp_def_rank"] = np.nan
        feat["opp_def_tier"] = ""
        feat["def_rank_source"] = "missing_defense_csv"
        return feat

    # Canonicalize to the defense CSV abbreviations (BKN, GSW, …).
    # step3's BRK↔BKN swap is applied to both sides; we fold to one key instead.
    alias = {
        "BRK": "BKN",
        "GS": "GSW",
        "NO": "NOP",
        "NY": "NYK",
        "SA": "SAS",
        "PHO": "PHX",
        "WSH": "WAS",
        "UTAH": "UTA",
    }

    def _norm(t: object) -> str:
        s = str(t or "").strip().upper()
        if not s or s.lower() in {"nan", "none", "<na>"}:
            return ""
        return alias.get(s, s)

    d = pd.read_csv(path, dtype=str, encoding="utf-8-sig").fillna("")
    d["TEAM_ABBREVIATION"] = d["TEAM_ABBREVIATION"].map(_norm)
    keep = ["TEAM_ABBREVIATION"]
    for c in ("OVERALL_DEF_RANK", "DEF_TIER", "DEF_RANK"):
        if c in d.columns:
            keep.append(c)
    d = d[keep].drop_duplicates("TEAM_ABBREVIATION")

    out = feat.copy()
    out["_opp_key"] = out["opp_team"].map(_norm) if "opp_team" in out.columns else ""
    out = out.merge(
        d.rename(
            columns={
                "TEAM_ABBREVIATION": "_opp_key",
                "OVERALL_DEF_RANK": "opp_def_rank",
                "DEF_TIER": "opp_def_tier",
                "DEF_RANK": "opp_def_rank_alt_def_rank",
            }
        ),
        on="_opp_key",
        how="left",
    )
    out["opp_def_rank"] = pd.to_numeric(out.get("opp_def_rank"), errors="coerce")
    if "opp_def_tier" not in out.columns:
        out["opp_def_tier"] = ""
    out["def_rank_source"] = np.where(
        out["opp_def_rank"].notna(), "step3_overall_def_rank", "unmatched_opp"
    )
    return out.drop(columns=["_opp_key"], errors="ignore")


def _board_rows(day: str, board: pd.DataFrame) -> pd.DataFrame:
    id_map = load_sport_map("NBA")
    pcol = next((c for c in ("player", "player_name") if c in board.columns), None)
    propcol = next((c for c in ("prop_type", "prop", "stat_type") if c in board.columns), None)
    linecol = next((c for c in ("line", "line_score") if c in board.columns), None)
    pickcol = next((c for c in ("pick_type", "odds_type") if c in board.columns), None)
    idcol = next((c for c in ("player_id", "pp_player_id") if c in board.columns), None)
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
        proj = ""
        for attr in ("projection_id", "pp_projection_id", "proj_id"):
            if hasattr(r, attr):
                proj = str(getattr(r, attr) or "").split(".")[0]
                if proj.lower() not in {"", "nan", "none"}:
                    break
        team = str(getattr(r, "team", "") or "")
        opp = str(getattr(r, "opp_team", "") or getattr(r, "pp_opp_team", "") or "")
        sides = ("OVER",) if pick in {"Goblin", "Demon", "Discount"} else ("OVER", "UNDER")
        for side in sides:
            rows.append(
                {
                    "game_date": day,
                    "player": player,
                    "pp_player_id": pp_id,
                    "feature_key": feature_key,
                    "team": team,
                    "opp_team": opp,
                    "prop": prop,
                    "pick_type": pick,
                    "side": side,
                    "line": float(line),
                    "projection_id": proj,
                    "source": "nba_slate_features",
                }
            )
    return pd.DataFrame(rows)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", required=True)
    args = ap.parse_args()
    day = str(args.date).strip()[:10]

    t0 = time.perf_counter()
    board = _load_step1(day)
    print(f"[NBA] step1 {len(board):,} from {board['_step1_path'].iloc[0]}")
    boxes = _load_boxes_with_id()
    print(f"[NBA] boxes {len(boxes):,} id_fill={(boxes['espn_athlete_id'].notna().mean()*100):.2f}%")
    base = _board_rows(day, board)
    print(f"[NBA] feature rows {len(base):,}")
    boxes_idx = _index_boxes_dual(boxes)
    feat = _attach_features_keyed(base, boxes_idx)

    # Keep day-as-of L10 pts-allowed as a research column, but the live ranker /
    # tickets read step3 OVERALL_DEF_RANK from defense_team_summary.csv.
    team_games = nba.build_team_games(boxes)
    team_idx = nba.index_team_games(team_games)
    feat = nba.attach_opp_context(feat, boxes, team_idx)
    if "opp_def_rank" in feat.columns:
        feat = feat.rename(
            columns={
                "opp_def_rank": "opp_pts_def_rank_l10",
                "opp_def_tier": "opp_pts_def_tier_l10",
            }
        )
    feat = _attach_step3_defense(feat)

    elapsed = time.perf_counter() - t0
    out_dir = _REPO / "outputs" / day / "nba"
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"features_nba_{day}.parquet"
    feat.to_parquet(out, index=False)

    via = feat["join_via"].astype(str).value_counts(dropna=False).to_dict()
    id_mapped = float((feat["feature_key"].astype(str).str.strip() != "").mean() * 100)
    l5_fill = float(feat["l5_n"].fillna(0).gt(0).mean() * 100)
    report = {
        "date": day,
        "rows": int(len(feat)),
        "elapsed_sec": round(elapsed, 2),
        "out": str(out),
        "id_mapped_pct": round(id_mapped, 2),
        "l5_fill_pct": round(l5_fill, 2),
        "join_via": {str(k): int(v) for k, v in via.items()},
        "cutover": "OFF",
        "old_chain_seconds_ref": {
            "note": "from data/cache/step_timings.jsonl run 20261209-210033 (full-game NBA)",
            "step4": 31.23,
            "step4b": 105.17,
            "step6": 1.19,
            "step6a": 73.05,
            "step6d": 67.01,
            "step6e": 160.36,
            "step8": 39.81,
            "steps_4_6_8_sum": round(31.23 + 105.17 + 1.19 + 73.05 + 67.01 + 160.36 + 39.81, 2),
        },
    }
    rep_path = _REPO / "data" / "reports" / f"nba_slate_features_runtime_{day}.json"
    rep_path.parent.mkdir(parents=True, exist_ok=True)
    rep_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(
        f"WROTE {out} rows={len(feat):,} elapsed={elapsed:.2f}s "
        f"id_mapped={id_mapped:.2f}% l5_fill={l5_fill:.2f}% join_via={via}"
    )
    print(f"WROTE {rep_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
