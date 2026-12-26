#!/usr/bin/env python3
"""Build NHL player-game log for WO readiness (skaters + goalies).

Sources (merged):
  1. data/cache/historical_actuals.db player_game_logs sport=NHL (NHLE, long history)
  2. data/cache/proporacle_ref.db nhl (ESPN — preferred when both; has hits/blocks/saves)

Unit: TOI minutes. DNP = toi <= 0. Card window = REGULAR + PLAYOFF (no preseason).
L5/L10 = last 5/10 played games, newest first, no lookahead.

  py -3.14 scripts/build_nhl_game_log_table.py
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from utils.game_log_windows import (
    add_card_l5_l10,
    add_rest_b2b,
    l5_lookahead_check,
    norm_player,
)

REPO = Path(__file__).resolve().parents[1]
REF_DB = REPO / "data" / "cache" / "proporacle_ref.db"
HIST_DB = REPO / "data" / "cache" / "historical_actuals.db"
OUT_DIR = REPO / "data" / "game_logs"
OUT_PARQUET = OUT_DIR / "nhl_player_games.parquet"
OUT_CSV = OUT_DIR / "nhl_player_games.csv"
OUT_META = OUT_DIR / "nhl_player_games_meta.json"
CHECKS = OUT_DIR / "nhl_gamelog_checks.json"
REPORTS = REPO / "data" / "reports"

STAT_COLS = (
    "goals",
    "assists",
    "points",
    "shots_on_goal",
    "hits",
    "blocked_shots",
    "pim",
    "plus_minus",
    "pp_points",
    "faceoffs_won",
    "saves",
    "goals_allowed",
    "toi",
)


def _nhl_phase(game_date: object) -> str:
    gd = str(game_date or "")[:10]
    if len(gd) < 10:
        return "REGULAR"
    mmdd = gd[5:]
    # NHL preseason typically mid–late Sep; RS early Oct; playoffs mid-Apr–Jun
    if "09-01" <= mmdd <= "09-30":
        return "PRESEASON"
    if "04-18" <= mmdd <= "06-30":
        return "PLAYOFF"
    return "REGULAR"


def _load_espn() -> pd.DataFrame:
    if not REF_DB.is_file():
        return pd.DataFrame()
    con = sqlite3.connect(str(REF_DB))
    df = pd.read_sql_query("SELECT * FROM nhl", con)
    con.close()
    if df.empty:
        return df
    df["source"] = "espn_ref"
    df["toi"] = pd.to_numeric(df.get("toi"), errors="coerce")
    for c in STAT_COLS:
        if c not in df.columns:
            df[c] = pd.NA
        else:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    df["player"] = df["player"].astype(str)
    df["event_id"] = df["event_id"].astype(str)
    df["game_date"] = df["game_date"].astype(str).str[:10]
    return df


def _load_nhle() -> pd.DataFrame:
    """Flat columns only — do not touch raw_json (huge; hung the prior build)."""
    if not HIST_DB.is_file():
        return pd.DataFrame()
    con = sqlite3.connect(str(HIST_DB))
    con.execute("PRAGMA query_only=ON")
    raw = pd.read_sql_query(
        "SELECT player_name, player_id, game_date, opponent, home_away, minutes, "
        "points, assists, goals, shots, saves "
        "FROM player_game_logs WHERE sport='NHL'",
        con,
    )
    con.close()
    if raw.empty:
        return raw
    team = pd.Series([""] * len(raw))
    opp = raw["opponent"].fillna("").astype(str)
    ha = raw["home_away"].fillna("").astype(str).str.upper()
    home_away = ha.map(lambda x: "HOME" if x in {"H", "HOME"} else "AWAY")
    # Without teamAbbrev from JSON, leave team blank; opponent stays from flat col.
    home = team.where(home_away.eq("HOME"), opp)
    away = opp.where(home_away.eq("HOME"), team)
    gd = raw["game_date"].astype(str).str[:10]
    gid = "nhle-" + gd + "-" + opp + "-" + raw["player_id"].astype(str)
    out = pd.DataFrame(
        {
            "game_date": gd,
            "event_id": gid,
            "home_team": home,
            "away_team": away,
            "player": raw["player_name"],
            "team": team,
            "position": "",
            "goals": pd.to_numeric(raw["goals"], errors="coerce"),
            "assists": pd.to_numeric(raw["assists"], errors="coerce"),
            "points": pd.to_numeric(raw["points"], errors="coerce"),
            "shots_on_goal": pd.to_numeric(raw["shots"], errors="coerce"),
            "hits": pd.NA,
            "blocked_shots": pd.NA,
            "pim": pd.NA,
            "plus_minus": pd.NA,
            "pp_points": pd.NA,
            "faceoffs_won": pd.NA,
            "toi": pd.to_numeric(raw["minutes"], errors="coerce"),
            "saves": pd.to_numeric(raw["saves"], errors="coerce"),
            "goals_allowed": pd.NA,
            "home_away": home_away,
            "opponent": opp,
            "source": "nhle_hist",
            "nhl_player_id": raw["player_id"],
        }
    )
    return out


def _merge(espn: pd.DataFrame, nhle: pd.DataFrame) -> pd.DataFrame:
    """Prefer ESPN on (game_date, player_key, team); keep NHLE-only history."""
    frames = []
    if not nhle.empty:
        frames.append(nhle)
    if not espn.empty:
        e = espn.copy()
        e["home_away"] = [
            "HOME"
            if str(r.team).upper() == str(r.home_team).upper()
            else "AWAY"
            if str(r.team).upper() == str(r.away_team).upper()
            else ""
            for r in e.itertuples(index=False)
        ]
        e["opponent"] = [
            str(r.away_team)
            if str(r.team).upper() == str(r.home_team).upper()
            else str(r.home_team)
            if str(r.team).upper() == str(r.away_team).upper()
            else ""
            for r in e.itertuples(index=False)
        ]
        frames.append(e)
    if not frames:
        raise SystemExit("no NHL sources found")
    df = pd.concat(frames, ignore_index=True, sort=False)
    df["player_key"] = df["player"].map(norm_player)
    df["team_key"] = df["team"].astype(str).str.upper().str.strip()
    df["game_date"] = df["game_date"].astype(str).str[:10]
    # source rank: espn overrides nhle
    df["_rank"] = df["source"].map({"espn_ref": 1, "nhle_hist": 0}).fillna(0)
    df = df.sort_values(["game_date", "player_key", "team_key", "_rank"])
    df = df.drop_duplicates(subset=["game_date", "player_key", "team_key"], keep="last")
    df = df.drop(columns=["_rank"], errors="ignore")
    return df


def build() -> pd.DataFrame:
    print("loading ESPN nhl…", flush=True)
    espn = _load_espn()
    print(f"  espn={len(espn)}", flush=True)
    print("loading NHLE hist…", flush=True)
    nhle = _load_nhle()
    print(f"  nhle={len(nhle)}", flush=True)
    stamp = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "espn_rows": int(len(espn)),
        "nhle_rows": int(len(nhle)),
        "espn_date_min": str(espn["game_date"].min()) if len(espn) else None,
        "espn_date_max": str(espn["game_date"].max()) if len(espn) else None,
        "nhle_date_min": str(nhle["game_date"].min()) if len(nhle) else None,
        "nhle_date_max": str(nhle["game_date"].max()) if len(nhle) else None,
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    REPORTS.mkdir(parents=True, exist_ok=True)

    print("merging…", flush=True)
    df = _merge(espn, nhle)
    print(f"  merged={len(df)}", flush=True)
    blank = (
        df["player"].isna()
        | (df["player"].astype(str).str.strip() == "")
        | (df["player"].astype(str).str.lower().isin({"nan", "none", "null"}))
    )
    n_blank = int(blank.sum())
    df = df.loc[~blank].copy()
    df["phase"] = df["game_date"].map(_nhl_phase)
    df["player_key"] = df["player"].map(norm_player)
    # goalie flag: position G or saves filled with skater counting stats null/0
    pos = df.get("position", pd.Series([""] * len(df))).astype(str).str.upper()
    saves = pd.to_numeric(df.get("saves"), errors="coerce")
    df["is_goalie"] = pos.eq("G") | (saves.fillna(0) > 0)
    print("rest/b2b + L5/L10…", flush=True)
    df = add_rest_b2b(df)
    df = add_card_l5_l10(
        df, pt_col="toi", stat_cols=STAT_COLS, null_pt_is_dnp=True
    )

    before = len(df)
    df = df.drop_duplicates(subset=["event_id", "player_key", "team_key"], keep="last")
    meta = {
        **stamp,
        "n_rows": int(len(df)),
        "n_before_dedupe": before,
        "n_blank_dropped": n_blank,
        "n_players": int(df["player_key"].nunique()),
        "n_games": int(df["event_id"].nunique()),
        "n_goalie_rows": int(df["is_goalie"].sum()),
        "phase_counts": {str(k): int(v) for k, v in df["phase"].value_counts().items()},
        "toi_non_null_pct": float(pd.to_numeric(df["toi"], errors="coerce").notna().mean()),
        "date_min": str(df["game_date"].min()),
        "date_max": str(df["game_date"].max()),
        "l5_l10_rule": (
            "Card window REGULAR+PLAYOFF played (toi>0); PRESEASON out; "
            "no lookahead; blank until 5/10 played."
        ),
        "output_parquet": str(OUT_PARQUET),
        "notes": "Saves/Longest/Combo stay off tickets; skaters vs goalies flagged.",
    }
    df.to_parquet(OUT_PARQUET, index=False)
    df.to_csv(OUT_CSV, index=False)
    OUT_META.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")

    checks = {
        "lookahead": l5_lookahead_check(df, probe_col="shots_on_goal", pt_col="toi"),
        "meta": meta,
    }
    # thin rows: card-window with l5_n < 5 should not carry filled l5_*
    thin_filled = 0
    for c in ("shots_on_goal", "points", "goals"):
        col = f"l5_{c}"
        if col not in df.columns:
            continue
        mask = pd.to_numeric(df["l5_n"], errors="coerce").fillna(0).lt(5) & pd.to_numeric(
            df[col], errors="coerce"
        ).notna()
        thin_filled += int(mask.sum())
    checks["thin_lt5_with_l5_filled"] = thin_filled
    checks["ok"] = bool(checks["lookahead"].get("ok")) and thin_filled == 0
    CHECKS.write_text(json.dumps(checks, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({"meta": meta, "checks_ok": checks["ok"], "lookahead": checks["lookahead"]}, indent=2))
    return df


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--checks-only", action="store_true")
    args = ap.parse_args()
    if args.checks_only:
        if not OUT_PARQUET.exists():
            raise SystemExit(f"missing {OUT_PARQUET}")
        df = pd.read_parquet(OUT_PARQUET)
        print(json.dumps(l5_lookahead_check(df, probe_col="shots_on_goal", pt_col="toi"), indent=2))
        return 0
    build()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
