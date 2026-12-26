#!/usr/bin/env python3
"""Build national (+ conference/division) team offense/defense ranks from game logs.

Sports: NBA, WNBA, NHL, MLB. Uses only games strictly before --as-of (no lookahead).

  py -3.14 scripts/build_team_unit_ranks_from_gamelog.py --sport NBA --as-of 2026-10-31
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

OUT_MAP = {
    "NBA": REPO / "Sports" / "NBA" / "data" / "reference" / "nba_team_unit_rankings.csv",
    "WNBA": REPO / "Sports" / "WNBA" / "data" / "reference" / "wnba_team_unit_rankings.csv",
    "NHL": REPO / "Sports" / "NHL" / "data" / "reference" / "nhl_team_unit_rankings.csv",
    "MLB": REPO / "Sports" / "MLB" / "data" / "reference" / "mlb_team_unit_rankings.csv",
}

GAMELOG_CANDIDATES = {
    "NBA": [
        REPO / "data" / "game_logs" / "nba_player_games.parquet",
        REPO / "data" / "game_logs" / "nba_team_games.parquet",
    ],
    "WNBA": [
        REPO / "data" / "game_logs" / "wnba_player_games.parquet",
        REPO / "data" / "game_logs" / "wnba_team_games.parquet",
    ],
    "NHL": [
        REPO / "data" / "game_logs" / "nhl_player_games.parquet",
        REPO / "data" / "game_logs" / "nhl_team_games.parquet",
    ],
    "MLB": [
        REPO / "data" / "game_logs" / "mlb_player_games.parquet",
        REPO / "data" / "game_logs" / "mlb_team_games.parquet",
    ],
}


def _load_gamelog(sport: str) -> pd.DataFrame:
    for p in GAMELOG_CANDIDATES.get(sport, []):
        if p.is_file():
            if p.suffix == ".parquet":
                return pd.read_parquet(p)
            return pd.read_csv(p, encoding="utf-8-sig")
    # Fall back: aggregate from proporacle_ref boxes when present
    db = REPO / "data" / "proporacle_ref.db"
    if not db.is_file():
        return pd.DataFrame()
    import sqlite3

    sport_key = sport.lower()
    con = sqlite3.connect(db)
    try:
        tables = {
            r[0]
            for r in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        # Prefer team_game style tables
        for t in (
            f"{sport_key}_team_games",
            f"{sport_key}_games",
            "nba_boxes",
            "boxscores",
        ):
            if t not in tables:
                continue
            df = pd.read_sql_query(f"SELECT * FROM {t} LIMIT 500000", con)
            if len(df):
                return df
    finally:
        con.close()
    return pd.DataFrame()


def _pick(df: pd.DataFrame, *names: str) -> str | None:
    lower = {c.lower(): c for c in df.columns}
    for n in names:
        if n.lower() in lower:
            return lower[n.lower()]
    return None


def build_ranks(df: pd.DataFrame, sport: str, as_of: str) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    date_col = _pick(df, "game_date", "date", "Date", "gameday")
    team_col = _pick(df, "team", "team_abbr", "Team", "team_abbreviation")
    opp_col = _pick(df, "opp", "opp_team", "opponent", "Opponent")
    pts_col = _pick(df, "pts", "points", "score", "goals", "runs")
    pa_col = _pick(df, "opp_pts", "points_allowed", "pa", "goals_against", "runs_allowed")
    conf_col = _pick(df, "conference", "conf", "league")
    div_col = _pick(df, "division", "div")

    work = df.copy()
    if date_col:
        work["_d"] = pd.to_datetime(work[date_col], errors="coerce")
        cutoff = pd.Timestamp(as_of[:10])
        work = work.loc[work["_d"].isna() | (work["_d"] < cutoff)].copy()
    if not team_col:
        return pd.DataFrame()

    # Team offense: mean points / primary scoring col
    g = work.groupby(team_col, dropna=False)
    rows = []
    for team, sub in g:
        n = len(sub)
        off = float(pd.to_numeric(sub[pts_col], errors="coerce").mean()) if pts_col else None
        # Defense: if pa present use it; else infer from opp rows later
        deff = float(pd.to_numeric(sub[pa_col], errors="coerce").mean()) if pa_col else None
        conf = str(sub[conf_col].iloc[0]) if conf_col else ""
        div = str(sub[div_col].iloc[0]) if div_col else ""
        rows.append(
            {
                "team_abbr": str(team),
                "conference": conf,
                "division": div,
                "games": n,
                "off_points_pg": off,
                "def_points_allowed_pg": deff,
            }
        )
    out = pd.DataFrame(rows)
    if out.empty:
        return out
    # If no PA column, estimate defense from opponent offense when opp present
    if out["def_points_allowed_pg"].isna().all() and opp_col and pts_col and team_col:
        # points scored by opponents against this team
        against = []
        for team in out["team_abbr"]:
            mask = work[opp_col].astype(str) == str(team)
            if mask.any():
                against.append(
                    float(pd.to_numeric(work.loc[mask, pts_col], errors="coerce").mean())
                )
            else:
                against.append(None)
        out["def_points_allowed_pg"] = against

    out["off_points_rank"] = out["off_points_pg"].rank(ascending=False, method="min").astype("Int64")
    out["def_points_rank"] = (
        out["def_points_allowed_pg"].rank(ascending=True, method="min").astype("Int64")
    )
    out["nat_size"] = len(out)
    if out["conference"].astype(str).str.strip().ne("").any():
        out["off_points_rank_conf"] = out.groupby("conference")["off_points_pg"].rank(
            ascending=False, method="min"
        ).astype("Int64")
        out["def_points_rank_conf"] = out.groupby("conference")["def_points_allowed_pg"].rank(
            ascending=True, method="min"
        ).astype("Int64")
        out["conference_size"] = out.groupby("conference")["team_abbr"].transform("count")
    else:
        out["off_points_rank_conf"] = pd.NA
        out["def_points_rank_conf"] = pd.NA
        out["conference_size"] = pd.NA
    if out["division"].astype(str).str.strip().ne("").any():
        out["off_points_rank_div"] = out.groupby("division")["off_points_pg"].rank(
            ascending=False, method="min"
        ).astype("Int64")
        out["def_points_rank_div"] = out.groupby("division")["def_points_allowed_pg"].rank(
            ascending=True, method="min"
        ).astype("Int64")
        out["div_size"] = out.groupby("division")["team_abbr"].transform("count")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    out["updated_at"] = now
    out["rank_as_of"] = as_of[:10]
    out["sport"] = sport
    out["rank_note"] = "1=best (offense most pts; defense fewest allowed)"
    return out.sort_values("off_points_rank").reset_index(drop=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sport", required=True, choices=sorted(OUT_MAP))
    ap.add_argument("--as-of", required=True, help="Board date YYYY-MM-DD (exclusive)")
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    sport = args.sport.upper()
    raw = _load_gamelog(sport)
    ranks = build_ranks(raw, sport, str(args.as_of))
    out = Path(args.out) if args.out else OUT_MAP[sport]
    out.parent.mkdir(parents=True, exist_ok=True)
    if ranks.empty:
        print(f"[{sport}] WARN: no gamelog rows — wrote empty stub header")
        ranks = pd.DataFrame(
            columns=[
                "team_abbr",
                "conference",
                "division",
                "games",
                "off_points_pg",
                "def_points_allowed_pg",
                "off_points_rank",
                "def_points_rank",
                "nat_size",
                "off_points_rank_conf",
                "def_points_rank_conf",
                "conference_size",
                "updated_at",
                "rank_as_of",
                "sport",
                "rank_note",
            ]
        )
    ranks.to_csv(out, index=False, encoding="utf-8-sig")
    oldest = ranks["rank_as_of"].min() if len(ranks) and "rank_as_of" in ranks.columns else ""
    print(
        f"[{sport}] source=gamelog rows={len(ranks)} teams_updated={len(ranks)} "
        f"oldest_rank_as_of={oldest} -> {out}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
