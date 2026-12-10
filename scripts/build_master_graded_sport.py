#!/usr/bin/env python3
"""Build a master graded-props file for one non-NBA sport.

Same row identity and leakage rule as scripts/build_master_graded_nba.py:
  one row per (player, prop, line, pick_type, side, game_date)
  Goblin/Demon OVER only; Standard OVER and UNDER
  L5/L10/L20/season/minutes use only games strictly before the prop date

Output:
  data/training/master_graded_<SPORT>_<asof>.parquet
  data/training/master_graded_<SPORT>_<asof>_README.md
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import unicodedata
from collections import Counter
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from utils.pp_board_prop_map import categories_for_sport, lookup_category

ET = ZoneInfo("America/New_York")

# Props treated as the scoring group in the README (the rest are listed apart).
SCORING_KEYS = {
    "points",
    "goals",
    "assists",
    "ppp",
    "pra",
    "pts+reb",
    "pts+ast",
    "reb+ast",
    "fantasy",
    "pass_td",
    "rush_td",
    "rec_td",
    "anytime_td",
    "player_td",
    "pass_rush_td",
    "pass_rush_rec_td",
    "kick_pts",
    "ga",
    "hrr",
    "runs",
    "rbi",
    "home_runs",
}


def fold_name(s: object) -> str:
    t = unicodedata.normalize("NFKD", str(s or ""))
    t = "".join(c for c in t if not unicodedata.combining(c))
    return "".join(ch for ch in t.lower() if ch.isalnum())


def norm_team(s: object) -> str:
    t = str(s or "").strip().upper()
    aliases = {
        "NYK": "NY",
        "NOP": "NO",
        "SAS": "SA",
        "GSW": "GS",
        "PHX": "PHO",
        "WSH": "WAS",
        "BRK": "BKN",
        "UTAH": "UTA",
        "LA": "LAR",
        "JAC": "JAX",
    }
    return aliases.get(t, t)


def parse_minutes(v: object) -> float:
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return np.nan
    if isinstance(v, str):
        s = v.strip()
        if not s or s.lower() in {"nan", "none"}:
            return np.nan
        if ":" in s:
            parts = s.split(":")
            try:
                return float(parts[0]) + float(parts[1]) / 60.0
            except ValueError:
                return np.nan
    try:
        return float(v)
    except (TypeError, ValueError):
        return np.nan


def season_open(sport: str, ymd: str) -> str:
    y = int(str(ymd)[:4])
    m = str(ymd)[5:7]
    if sport in {"NHL"}:
        return f"{y}-10-01" if m >= "10" else f"{y - 1}-10-01"
    if sport in {"CBB", "WCBB"}:
        return f"{y}-11-01" if m >= "11" else f"{y - 1}-11-01"
    if sport == "NFL":
        return f"{y}-09-01" if m >= "09" else f"{y - 1}-09-01"
    if sport == "CFB":
        return f"{y}-08-01" if m >= "08" else f"{y - 1}-08-01"
    if sport == "WNBA":
        return f"{y}-05-01" if m >= "05" else f"{y - 1}-05-01"
    if sport == "MLB":
        return f"{y}-03-01" if m >= "03" else f"{y - 1}-03-01"
    if sport == "SOCCER":
        return f"{y}-08-01" if m >= "08" else f"{y - 1}-08-01"
    return f"{y}-01-01"


def canon_prop(sport: str, prop: object) -> str:
    """One label per prop. Export short codes (pts, pra) and board names (Points) are the same market."""
    cat = cat_for(sport, prop)
    if cat is None:
        return str(prop)
    return str(cat.card_label)


def cat_for(sport: str, prop: object):
    parent = {"CBB": "NBA", "WCBB": "WNBA", "CFB": "NFL", "CFB1H": "NFL"}.get(sport, sport)
    cat = lookup_category(sport, prop)
    if cat is None and parent != sport:
        cat = lookup_category(parent, prop)
    if cat is not None:
        return cat
    extra_all = {
        "NFL": {
            "passtd": ("pass_td", ("pass_td",), "single"),
            "passtds": ("pass_td", ("pass_td",), "single"),
            "passingtds": ("pass_td", ("pass_td",), "single"),
            "passingtouchdowns": ("pass_td", ("pass_td",), "single"),
            "rushtd": ("rush_td", ("rush_td",), "single"),
            "rushtds": ("rush_td", ("rush_td",), "single"),
            "rushingtouchdowns": ("rush_td", ("rush_td",), "single"),
            "rectd": ("rec_td", ("rec_td",), "single"),
            "receivingtds": ("rec_td", ("rec_td",), "single"),
            "receivingtouchdowns": ("rec_td", ("rec_td",), "single"),
            "kickingpoints": ("kick_pts", ("kick_pts",), "single"),
            "fieldgoals": ("kick_pts", ("kick_pts",), "single"),
            "tackles": ("tack_tot", ("tack_tot",), "single"),
            "tacklesassists": ("tack_tot", ("tack_tot",), "single"),
            "sacks": ("sack", ("sack",), "single"),
            "interceptions": ("pass_int", ("pass_int",), "single"),
            "passinterceptions": ("pass_int", ("pass_int",), "single"),
            "passints": ("pass_int", ("pass_int",), "single"),
            "int": ("pass_int", ("pass_int",), "single"),
            "rectds": ("rec_td", ("rec_td",), "single"),
            "anytimetd": ("anytime_td", ("player_td",), "single"),
            "anytimetds": ("anytime_td", ("player_td",), "single"),
            "playertouchdown": ("player_td", ("player_td",), "single"),
            "playertouchdowns": ("player_td", ("player_td",), "single"),
            "passrushtds": ("pass_rush_td", ("pass_rush_td",), "single"),
            "passrushrectds": ("pass_rush_rec_td", ("pass_rush_rec_td",), "single"),
            "longestreception": ("rec_long", ("rec_long",), "single"),
            "longestrush": ("rush_long", ("rush_long",), "single"),
            "tacklesast": ("tack_tot", ("tack_tot",), "single"),
            "fgmade": ("kick_fg", ("kick_fg",), "single"),
            "fieldgoalsmade": ("kick_fg", ("kick_fg",), "single"),
            "rectargets": ("targets", ("rec_tgt",), "single"),
            "patmade": ("kick_xp", ("kick_xp",), "single"),
            "sackstaken": ("pass_sacks", ("pass_sacks",), "single"),
        },
        "MLB": {
            "hitterstrikeouts": ("hitter_ks", ("hitter_strikeouts",), "single"),
            "stolenbases": ("stolen_bases", ("stolen_bases",), "single"),
            "homeruns": ("home_runs", ("home_runs",), "single"),
            "walks": ("walks", ("walks",), "single"),
            "pitchesthrown": ("pitches_thrown", ("pitches_thrown",), "single"),
            "rbis": ("rbi", ("rbi",), "single"),
            "rbi": ("rbi", ("rbi",), "single"),
            "runs": ("runs", ("runs",), "single"),
            "singles": ("singles", ("singles",), "single"),
            "doubles": ("doubles", ("doubles",), "single"),
            "triples": ("triples", ("triples",), "single"),
            "plateappearances": ("plate_appearances", ("plate_appearances",), "single"),
            "earnedrunsallowed": ("er", ("er",), "single"),
            "earnedruns": ("er", ("er",), "single"),
        },
        "SOCCER": {
            "goalassist": ("ga", ("ga",), "single"),
            "goalsallowed": ("goals_allowed", ("goals_allowed",), "single"),
        },
    }
    extra = extra_all.get(sport) or extra_all.get(parent) or {}
    hit = extra.get(fold_name(prop))
    if not hit:
        return None
    key, cols, kind = hit
    from types import SimpleNamespace
    return SimpleNamespace(key=key, card_label=str(prop), box_cols=cols, kind=kind, aliases=())


_COUNT_STATS = ("pts", "reb", "ast", "stl", "blk")
_SPECIAL_NEED = {"double_double": 2, "triple_double": 3}


def counting_special(row: pd.Series, key: str) -> float:
    """1 when enough of pts/reb/ast/stl/blk reach 10. Double-double needs 2, triple-double needs 3."""
    need = _SPECIAL_NEED.get(key)
    if not need:
        return np.nan
    n = 0
    for c in _COUNT_STATS:
        if c not in row.index:
            return np.nan
        v = pd.to_numeric(row[c], errors="coerce")
        if pd.isna(v):
            return np.nan
        n += int(float(v) >= 10)
    return 1.0 if n >= need else 0.0


def counting_special_frame(frame: pd.DataFrame, key: str) -> pd.Series | None:
    need = _SPECIAL_NEED.get(key)
    if not need or any(c not in frame.columns for c in _COUNT_STATS):
        return None
    parts = [pd.to_numeric(frame[c], errors="coerce") for c in _COUNT_STATS]
    wide = pd.concat(parts, axis=1)
    out = (wide.ge(10).sum(axis=1) >= need).astype(float)
    out[wide.isna().any(axis=1)] = np.nan
    return out


def stat_from_row(row: pd.Series, cols: tuple[str, ...], kind: str) -> float:
    if not cols or kind == "special":
        return np.nan
    total = 0.0
    any_ok = False
    for c in cols:
        if c not in row.index:
            return np.nan
        v = pd.to_numeric(row[c], errors="coerce")
        if pd.isna(v):
            return np.nan
        total += float(v)
        any_ok = True
    return total if any_ok else np.nan


# ---------------------------------------------------------------------------
# Boxes
# ---------------------------------------------------------------------------

def _finalize_boxes(df: pd.DataFrame, minutes_col: str | None) -> pd.DataFrame:
    df = df.copy()
    df["game_date"] = df["game_date"].astype(str).str[:10]
    df["k"] = df["player"].map(fold_name)
    df["team_n"] = df["team"].map(norm_team) if "team" in df.columns else ""
    if "opp" in df.columns:
        df["opp_n"] = df["opp"].map(norm_team)
    elif "home_team" in df.columns and "away_team" in df.columns:
        home = df["home_team"].map(norm_team)
        away = df["away_team"].map(norm_team)
        df["opp_n"] = np.where(df["team_n"] == home, away, np.where(df["team_n"] == away, home, ""))
    else:
        df["opp_n"] = ""
    # Home/away labels often don't match the team abbreviation. The other
    # team in the same event is the opponent.
    blank_opp = df["opp_n"].astype(str).str.strip().eq("")
    if blank_opp.any() and "event_id" in df.columns:
        pairs = df.loc[df["team_n"].astype(str).str.len() > 0, ["event_id", "team_n"]].drop_duplicates()
        mates = pairs.merge(pairs, on="event_id", suffixes=("", "_opp"))
        mates = mates[mates["team_n"] != mates["team_n_opp"]].drop_duplicates(["event_id", "team_n"])
        mate_map = mates.set_index(["event_id", "team_n"])["team_n_opp"].to_dict()
        filled = [mate_map.get((e, t), "") for e, t in zip(df["event_id"], df["team_n"])]
        filled_s = pd.Series(filled, index=df.index)
        df.loc[blank_opp, "opp_n"] = filled_s.loc[blank_opp]
    if minutes_col and minutes_col in df.columns:
        df["minutes"] = df[minutes_col].map(parse_minutes)
    elif "minutes" in df.columns:
        df["minutes"] = df["minutes"].map(parse_minutes)
    else:
        df["minutes"] = np.nan
    df = df[df["k"].astype(str).str.len() > 0]
    df = df.sort_values(["k", "game_date"]).reset_index(drop=True)
    return df


def load_ref_boxes(table: str, rename: dict[str, str], minutes_col: str | None) -> pd.DataFrame:
    db = REPO / "data" / "cache" / "proporacle_ref.db"
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    df = pd.read_sql(f"SELECT * FROM [{table}]", con)
    con.close()
    df = df.rename(columns=rename)
    return _finalize_boxes(df, minutes_col)


def _apply_nfl_team_abbr(df: pd.DataFrame) -> pd.DataFrame:
    """NFL player log stores ESPN team_id in `team`. Map it to the board abbreviation."""
    ref = REPO / "data" / "reference" / "nfl_team_defense.csv"
    if df.empty or not ref.exists() or "team" not in df.columns:
        return df
    raw = pd.read_csv(ref, usecols=["team_id", "team_abbr"])
    mapping = {
        str(i).split(".")[0]: str(a)
        for i, a in zip(raw["team_id"], raw["team_abbr"])
    }
    df = df.copy()
    key = df["team"].astype(str).str.replace(r"\.0$", "", regex=True)
    df["team"] = key.map(lambda x: mapping.get(x, x))
    df["team_n"] = df["team"].map(norm_team)
    return df


def load_parquet_boxes(path: Path, minutes_col: str | None) -> pd.DataFrame:
    df = pd.read_parquet(path)
    # Prefer lowercase stat names when both cases exist.
    lower = {c.lower(): c for c in df.columns}
    for want in (
        "pass_yds", "pass_td", "pass_cmp", "pass_att", "pass_int", "pass_sacks",
        "rush_yds", "rush_td", "rush_att", "rush_long", "rec_yds", "rec", "rec_td",
        "rec_tgt", "rec_long", "kick_pts", "kick_fg", "kick_xp", "sack", "tack_tot",
    ):
        if want not in df.columns and want.upper() in df.columns:
            df[want] = df[want.upper()]
        elif want not in df.columns and want in lower:
            df[want] = df[lower[want]]
    if "player" not in df.columns and "PLAYER" in df.columns:
        df["player"] = df["PLAYER"]
    if "team" not in df.columns and "TEAM" in df.columns:
        df["team"] = df["TEAM"]
    if "opp" not in df.columns:
        for c in ("opp_team_abbr", "opp", "opponent"):
            if c in df.columns:
                df["opp"] = df[c]
                break
    if "receptions" not in df.columns and "rec" in df.columns:
        df["receptions"] = df["rec"]
    if "pass_comp" not in df.columns and "pass_cmp" in df.columns:
        df["pass_comp"] = df["pass_cmp"]
    if "targets" not in df.columns and "rec_tgt" in df.columns:
        df["targets"] = df["rec_tgt"]
    # Anytime / player TDs are rush + receiving. Passing TDs stay on pass_td
    # so a QB's throw is not also an anytime score.
    rush_td = pd.to_numeric(df["rush_td"], errors="coerce").fillna(0) if "rush_td" in df.columns else 0
    rec_td = pd.to_numeric(df["rec_td"], errors="coerce").fillna(0) if "rec_td" in df.columns else 0
    pass_td = pd.to_numeric(df["pass_td"], errors="coerce").fillna(0) if "pass_td" in df.columns else 0
    if "rush_td" in df.columns or "rec_td" in df.columns or "pass_td" in df.columns:
        df["player_td"] = rush_td + rec_td
        df["pass_rush_td"] = pass_td + rush_td
        df["pass_rush_rec_td"] = pass_td + rush_td + rec_td
        kick = pd.to_numeric(df["kick_pts"], errors="coerce").fillna(0) if "kick_pts" in df.columns else 0
        # Team points proxy: 6 per passing TD (QB row) + 6 per rushing TD + kicker points.
        # Receiving TDs are the same scores as passing TDs, so they are not added again.
        df["team_score_part"] = 6.0 * (pass_td + rush_td) + kick
    return _finalize_boxes(df, minutes_col)


def mlb_name_to_id() -> dict[str, str]:
    """PrizePicks names are not MLB Stats API ids. The cache maps a folded name to that id."""
    path = REPO / "Sports" / "MLB" / "mlb_id_cache.csv"
    if not path.exists():
        return {}
    cache = pd.read_csv(path)
    out: dict[str, str] = {}
    for norm, mid in zip(cache["player_norm"], cache["mlb_player_id"]):
        key = fold_name(norm)
        if key and key not in out:
            out[key] = str(mid).split(".")[0]
    return out


def load_mlb_boxes() -> pd.DataFrame:
    db = REPO / "data" / "cache" / "proporacle_ref.db"
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    df = pd.read_sql(
        "SELECT game_date, player_type, prop_norm, stat_value, team_id, opp_team_id, mlb_player_id "
        "FROM mlb_gamelog",
        con,
    )
    con.close()
    # Player name is not on this table — ids only. Graded export has names.
    # Keep id as player key so features join on id when the board has it.
    # Most boards use names, so this box is used when we can map. See notes.
    df["player"] = df["mlb_player_id"].astype(str).str.replace(r"\.0$", "", regex=True)
    df["game_date"] = df["game_date"].astype(str).str[:10]
    df["prop_norm"] = df["prop_norm"].astype(str)
    id_abbr = {
        "109": "ARI", "144": "ATL", "110": "BAL", "111": "BOS", "112": "CHC",
        "113": "CIN", "114": "CLE", "115": "COL", "145": "CWS", "116": "DET",
        "117": "HOU", "118": "KC", "108": "LAA", "119": "LAD", "146": "MIA",
        "158": "MIL", "142": "MIN", "121": "NYM", "147": "NYY", "133": "ATH",
        "143": "PHI", "134": "PIT", "135": "SD", "137": "SF", "136": "SEA",
        "138": "STL", "139": "TB", "140": "TEX", "141": "TOR", "120": "WSH",
    }
    df["team"] = df["team_id"].astype(str).str.replace(r"\.0$", "", regex=True).map(lambda x: id_abbr.get(x, ""))
    df["opp"] = df["opp_team_id"].astype(str).str.replace(r"\.0$", "", regex=True).map(lambda x: id_abbr.get(x, ""))
    wide = (
        df.pivot_table(
            index=["player", "game_date", "player_type", "team", "opp"],
            columns="prop_norm",
            values="stat_value",
            aggfunc="first",
        )
        .reset_index()
    )
    wide.columns = [str(c) for c in wide.columns]
    if "total_bases" in wide.columns:
        wide["tb"] = wide["total_bases"]
    if "strikeouts" in wide.columns:
        wide["pitcher_ks"] = wide["strikeouts"]
    if "earned_runs" in wide.columns:
        wide["er"] = wide["earned_runs"]
    wide["pitcher_flag"] = wide["player_type"].astype(str).str.contains("pitch", case=False).astype(float)
    return _finalize_boxes(wide, None)


def annotate_starter_from_top5_minutes(boxes: pd.DataFrame) -> pd.DataFrame:
    """When the box has no starter flag, mark top-5 minutes on that team-game as starters.

    Same idea as NBA role from logs: minutes drive the starter proxy. Only fills
    rows where starter is null/blank — never overwrites a real flag.
    """
    if boxes is None or boxes.empty or "minutes" not in boxes.columns:
        return boxes
    out = boxes.copy()
    if "starter" not in out.columns:
        out["starter"] = np.nan
    mins = pd.to_numeric(out["minutes"], errors="coerce")
    team_col = "team_n" if "team_n" in out.columns else ("team" if "team" in out.columns else "")
    if not team_col or "game_date" not in out.columns:
        return out
    existing = pd.to_numeric(out["starter"], errors="coerce")
    need = existing.isna()
    if not bool(need.any()):
        return out
    # Rank minutes within team-game; top 5 → starter 1.
    rank = (
        mins.groupby([out["game_date"].astype(str).str[:10], out[team_col].astype(str)])
        .rank(method="first", ascending=False)
    )
    proxy = (rank <= 5) & mins.notna()
    out.loc[need & proxy, "starter"] = 1.0
    out.loc[need & ~proxy & mins.notna(), "starter"] = 0.0
    return out


def load_boxes(sport: str) -> tuple[pd.DataFrame, list[str]]:
    notes: list[str] = []
    if sport == "NHL":
        df = load_ref_boxes(
            "nhl",
            {
                "shots_on_goal": "sog",
                "blocked_shots": "blocks",
                "faceoffs_won": "fow",
                "pp_points": "ppp",
            },
            "toi",
        )
        df = annotate_starter_from_top5_minutes(df)
        notes.append("NHL box is proporacle_ref.db nhl. TOI parsed to minutes. No official starter flag.")
        notes.append("starter_l5_rate uses a top-5 TOI/minutes proxy when the box starter flag is null.")
        notes.append("Power-play time is not on the box. vol_pp_points_l5 is power-play points, not PP TOI.")
        return df, notes
    if sport == "CBB":
        df = load_ref_boxes("cbb", {}, "minutes")
        df = annotate_starter_from_top5_minutes(df)
        notes.append("CBB box is proporacle_ref.db cbb (minutes, starter, shooting). Pace is own points L10 plus points allowed L10.")
        notes.append("starter_l5_rate uses a top-5 minutes proxy because the cbb starter column is null.")
        notes.append("The box starts 2026-11-02. Earlier rows use prior graded actuals of the same prop, still strictly before the prop date.")
        return df, notes
    if sport == "WCBB":
        path = REPO / "Sports" / "CBB" / "data" / "cache" / "wcbb_boxscore_cache.csv"
        raw = pd.read_csv(path, low_memory=False)
        raw = raw.rename(columns={
            "player_norm": "player",
            "PTS": "pts",
            "REB": "reb",
            "AST": "ast",
            "STL": "stl",
            "BLK": "blk",
            "TO": "tov",
            "3PM": "fg3m",
            "opp_team_abbr": "opp",
            "MIN": "minutes",
        })

        def _iso_day(v: object) -> str:
            s = str(v or "").strip()
            if len(s) == 8 and s.isdigit():
                return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
            return s[:10]

        raw["game_date"] = raw["game_date"].map(_iso_day)
        raw["pts"] = pd.to_numeric(raw["pts"], errors="coerce")
        raw["reb"] = pd.to_numeric(raw["reb"], errors="coerce")
        raw["ast"] = pd.to_numeric(raw["ast"], errors="coerce")
        raw["pra"] = raw["pts"] + raw["reb"] + raw["ast"]
        raw["pr"] = raw["pts"] + raw["reb"]
        raw["pa"] = raw["pts"] + raw["ast"]
        raw["ra"] = raw["reb"] + raw["ast"]
        raw["team"] = raw["team_id"].astype(str) if "team_id" in raw.columns else ""
        df = _finalize_boxes(raw, "minutes")
        df = annotate_starter_from_top5_minutes(df)
        notes.append("WCBB is its own file. Box is the women's college-basketball cache, not the men's cbb table.")
        notes.append("Team is the ESPN team id. Opponent is the abbreviation. starter_l5_rate uses top-5 minutes proxy.")
        return df, notes
    if sport == "WNBA":
        df = load_ref_boxes("wnba", {}, "minutes")
        df = annotate_starter_from_top5_minutes(df)
        notes.append("WNBA box is proporacle_ref.db wnba. starter_l5_rate uses top-5 minutes when starter is null.")
        return df, notes
    if sport == "SOCCER":
        df = load_ref_boxes(
            "soccer",
            {
                "sh": "shots",
                "sog": "sot",
                "g": "goals",
                "a": "assists",
                "sv": "saves",
                "fc": "fouls",
                "minutes_played": "minutes",
            },
            "minutes",
        )
        if "goals" in df.columns and "assists" in df.columns:
            df["ga"] = pd.to_numeric(df["goals"], errors="coerce") + pd.to_numeric(df["assists"], errors="coerce")
        df = annotate_starter_from_top5_minutes(df)
        notes.append("Soccer box is proporacle_ref.db soccer. Shots=sh, SOT=sog, fouls=fc.")
        notes.append("starter_l5_rate uses top-5 minutes proxy (no official lineup starter flag).")
        return df, notes
    if sport == "NFL":
        df = load_parquet_boxes(REPO / "data" / "game_logs" / "nfl_player_games.parquet", None)
        df = _apply_nfl_team_abbr(df)
        notes.append("NFL box is data/game_logs/nfl_player_games.parquet (2025-09-04 through the file max).")
        notes.append("Snap share is not on that log, so vol_snap_share_l5 is empty. Targets=REC_TGT, carries=rush_att.")
        notes.append("Team abbreviations are mapped from ESPN team_id via data/reference/nfl_team_defense.csv.")
        notes.append("team_power uses an offensive-points proxy: 6*(pass TD + rush TD) + kick points. Return TDs and safeties are not in the log.")
        notes.append("Anytime TD / Player TD actual is rush TD + rec TD. Passing TDs stay on Pass TDs.")
        notes.append("No fantasy formula on the log, and no longest-completion column. Those props are left out.")
        return df, notes
    if sport == "CFB":
        df = load_parquet_boxes(REPO / "data" / "game_logs" / "cfb_player_games_v2.parquet", None)
        notes.append("CFB box is data/game_logs/cfb_player_games_v2.parquet.")
        notes.append("No targets, snap share, longest play, INT, or field-goal-made column on that log. Those props are left out.")
        notes.append("team_power uses an offensive-points proxy: 6*(pass TD + rush TD) + kick points. Return TDs and safeties are not in the log.")
        notes.append("Anytime TD / Player TD actual is rush TD + rec TD.")
        return df, notes
    if sport == "MLB":
        df = load_mlb_boxes()
        notes.append(
            "MLB box is mlb_gamelog, keyed by MLB Stats API id. Board and export names join through Sports/MLB/mlb_id_cache.csv. "
            "Lineup spot is not on the log. Team abbreviations come from the Stats API team ids."
        )
        return df, notes
    notes.append("No player-game box for this sport. L-windows use prior graded actuals of the same prop only.")
    return pd.DataFrame(), notes


# ---------------------------------------------------------------------------
# Rows
# ---------------------------------------------------------------------------

def _clean_pick(s: pd.Series) -> pd.Series:
    out = s.astype(str).str.strip()
    out = out.str.replace(r"(?i)^goblin$", "Goblin", regex=True)
    out = out.str.replace(r"(?i)^standard$", "Standard", regex=True)
    out = out.str.replace(r"(?i)^demon$", "Demon", regex=True)
    return out


def _sides_for(pick: str) -> list[str]:
    return ["OVER", "UNDER"] if pick == "Standard" else ["OVER"]


def _grade_actual(actual: float, line: float, side: str) -> tuple[float, int, str]:
    if actual == line:
        return (np.nan, 1, "PUSH")
    hit = (side == "OVER" and actual > line) or (side == "UNDER" and actual < line)
    return (1.0 if hit else 0.0, 0, "HIT" if hit else "MISS")


def load_export(sport: str) -> pd.DataFrame:
    path = REPO / "data" / "training" / "graded_export_20260516.csv"
    if not path.exists():
        return pd.DataFrame()
    d = pd.read_csv(path, low_memory=False)
    d = d[d["sport"].astype(str).str.upper() == sport.upper()].copy()
    if d.empty:
        return d
    d["pick_type"] = _clean_pick(d["pick_type"])
    d = d[d["pick_type"].isin(["Goblin", "Standard", "Demon"])]
    d["side"] = d["direction"].astype(str).str.upper().str.strip()
    d = d[d["side"].isin(["OVER", "UNDER"])]
    d = d[~((d["pick_type"].isin(["Goblin", "Demon"])) & (d["side"] == "UNDER"))]
    proj = d["pp_projection_id"] if "pp_projection_id" in d.columns else ""
    proj = (
        pd.Series(proj, index=d.index).astype(str).str.replace(r"\.0$", "", regex=True)
        .replace({"nan": "", "None": "", "NaN": ""})
    )
    out = pd.DataFrame(
        {
            "game_date": d["file_date"].astype(str).str[:10],
            "player": d["player"].astype(str),
            "team": d["team"].astype(str),
            "opp_team": d["opp_team"].astype(str),
            "prop": d["prop"].astype(str),
            "pick_type": d["pick_type"].astype(str),
            "side": d["side"].astype(str),
            "line": pd.to_numeric(d["line"], errors="coerce"),
            "projection_id": proj.to_numpy(),
            "actual": pd.to_numeric(d["actual_value"], errors="coerce"),
            "result": d["result"].astype(str).str.upper(),
            "void_reason": d.get("void_reason", pd.Series([""] * len(d))).astype(str),
            "source": "graded_export_20260516",
            "season_tag": "export",
        }
    )
    out["hit"] = np.where(out["result"] == "HIT", 1, np.where(out["result"] == "MISS", 0, np.nan))
    out["push"] = (out["result"] == "PUSH").astype(int)
    out["void"] = out["result"].isin(["VOID", "DNP"]).astype(int)
    return out.dropna(subset=["line"])


def _first_col(df: pd.DataFrame, names: tuple[str, ...]) -> str | None:
    for n in names:
        if n in df.columns:
            return n
    return None


def load_step1(sport: str, boxes: pd.DataFrame) -> pd.DataFrame:
    glob = {
        "NHL": "*/nhl/step1*.csv",
        "CBB": "*/cbb/step1*.csv",
        "WCBB": "*/wcbb/step1*.csv",
        "NFL": "*/nfl/step1*.csv",
        "CFB": "*/cfb/step1*.csv",
        "SOCCER": "*/soccer/step1*.csv",
        "MLB": "*/mlb/step1*.csv",
        "WNBA": "*/wnba/step1*.csv",
        "TENNIS": "*/tennis/step1*.csv",
        "GOLF": "*/golf/step1*.csv",
    }[sport]
    day_index: dict[tuple[str, str], pd.Series] = {}
    if not boxes.empty:
        for rec in boxes.itertuples(index=False):
            day_index[(rec.k, rec.game_date)] = rec
    # itertuples field access needs the row as Series for stat_from_row.
    # Rebuild a slim frame lookup.
    lookup: dict[tuple[str, str], pd.Series] = {}
    if not boxes.empty:
        for (k, gd), g in boxes.groupby(["k", "game_date"], sort=False):
            lookup[(str(k), str(gd))] = g.iloc[-1]

    rows: list[dict] = []
    skipped = Counter()
    mlb_ids = mlb_name_to_id() if sport == "MLB" else {}
    files = sorted((REPO / "outputs").glob(glob))
    for f in files:
        day = f.parent.parent.name
        if len(day) != 10:
            continue
        try:
            d = pd.read_csv(f, encoding="utf-8-sig", low_memory=False)
        except Exception:
            continue
        pcol = _first_col(d, ("player_name", "player", "name"))
        propcol = _first_col(d, ("stat_type", "prop_type", "prop"))
        linecol = _first_col(d, ("line_score", "line", "standard_line"))
        pickcol = _first_col(d, ("pick_type", "odds_type"))
        if not pcol or not propcol or not linecol or not pickcol:
            continue
        d = d.copy()
        d["pick_type"] = _clean_pick(d[pickcol])
        d = d[d["pick_type"].isin(["Standard", "Goblin", "Demon"])]
        if "game_date" in d.columns:
            gd = d["game_date"].astype(str).str[:10]
            d = d[gd.isin([day, "nan", "None", ""]) | gd.eq(day)]
        d = d.drop_duplicates([pcol, propcol, "pick_type", linecol], keep="first")
        for r in d.itertuples(index=False):
            prop = getattr(r, propcol)
            player = getattr(r, pcol)
            line = pd.to_numeric(getattr(r, linecol), errors="coerce")
            if pd.isna(line):
                continue
            pick = r.pick_type
            team = getattr(r, "team", "") if hasattr(r, "team") else ""
            opp = ""
            if hasattr(r, "opp_team") and str(getattr(r, "opp_team") or "").strip() not in {"", "nan", "None"}:
                opp = getattr(r, "opp_team")
            elif hasattr(r, "pp_opp_team") and str(getattr(r, "pp_opp_team") or "").strip() not in {"", "nan", "None"}:
                opp = getattr(r, "pp_opp_team")
            elif hasattr(r, "home_team") and hasattr(r, "away_team"):
                home, away = str(getattr(r, "home_team") or ""), str(getattr(r, "away_team") or "")
                tn = norm_team(team)
                if tn and tn == norm_team(home):
                    opp = away
                elif tn and tn == norm_team(away):
                    opp = home
            proj = ""
            for attr in ("projection_id", "proj_id", "pp_projection_id"):
                if hasattr(r, attr) and pd.notna(getattr(r, attr)):
                    proj = str(getattr(r, attr)).split(".")[0]
                    if proj and proj.lower() not in {"nan", "none"}:
                        break
            feature_key = str(player)
            if sport == "MLB":
                mapped = mlb_ids.get(fold_name(player), "")
                if mapped:
                    feature_key = mapped
            cat = cat_for(sport, prop)
            box = lookup.get((fold_name(feature_key), day))
            if box is None or cat is None:
                if box is not None and cat is None:
                    skipped[str(prop)] += 1
                continue
            if getattr(cat, "kind", "") == "combo_player" or (
                cat.kind == "special" and cat.key not in _SPECIAL_NEED
            ):
                skipped[str(prop)] += 1
                continue
            if cat.kind == "special":
                if any(c not in box.index for c in _COUNT_STATS):
                    skipped[str(prop)] += 1
                    continue
            elif any(c not in box.index for c in cat.box_cols):
                skipped[str(prop)] += 1
                continue
            if not str(opp).strip() or str(opp).strip() in {"nan", "None", "—", "-", "–"}:
                opp = box.get("opp_n", "") if hasattr(box, "get") else ""
            pp_board = ""
            if hasattr(r, "league") and str(getattr(r, "league") or "").strip() not in {"", "nan", "None"}:
                pp_board = str(getattr(r, "league")).strip()
            elif hasattr(r, "league_id") and str(getattr(r, "league_id") or "").strip() not in {"", "nan", "None"}:
                pp_board = str(getattr(r, "league_id")).strip()
            base = {
                "game_date": day,
                "player": player,
                "team": team,
                "opp_team": opp,
                "prop": prop,
                "pick_type": pick,
                "projection_id": proj,
                "feature_key": feature_key,
                "pp_board": pp_board,
                "source": "step1+box",
                "season_tag": "board",
            }
            act = counting_special(box, cat.key) if cat.kind == "special" else stat_from_row(box, cat.box_cols, cat.kind)
            mins = parse_minutes(box.get("minutes")) if "minutes" in box.index else np.nan
            played = True
            if pd.notna(mins):
                played = mins > 0
            if not played or pd.isna(act):
                for side in _sides_for(pick):
                    rows.append({
                        **base,
                        "side": side,
                        "line": float(line),
                        "actual": np.nan,
                        "result": "VOID",
                        "void_reason": "DNP_or_missing_actual",
                        "hit": np.nan,
                        "push": 0,
                        "void": 1,
                    })
                continue
            for side in _sides_for(pick):
                hit, push, result = _grade_actual(float(act), float(line), side)
                rows.append({
                    **base,
                    "side": side,
                    "line": float(line),
                    "actual": float(act),
                    "result": result,
                    "void_reason": "",
                    "hit": hit,
                    "push": push,
                    "void": 0,
                })
    if skipped:
        top = ", ".join(f"{name} ({n:,})" for name, n in skipped.most_common(12))
        load_step1.skip_notes = [
            "Board props with no box column, or yes/no and multi-player faces, were left out. Largest: " + top + "."
        ]
    else:
        load_step1.skip_notes = []
    return pd.DataFrame(rows)


def load_graded_workbooks(sport: str) -> pd.DataFrame:
    """Fallback rows when there is no box (tennis) or to fill golf-like gaps."""
    files = sorted((REPO / "outputs").glob(f"*/graded_{sport.lower()}_*.xlsx"))
    frames = []
    for f in files:
        try:
            d = pd.read_excel(f, engine="openpyxl")
        except Exception:
            continue
        if d.empty:
            continue
        d["__file_day"] = f.parent.name
        frames.append(d)
    if not frames:
        return pd.DataFrame()
    d = pd.concat(frames, ignore_index=True)
    pcol = _first_col(d, ("player", "player_name"))
    propcol = _first_col(d, ("prop", "prop_type", "stat_type"))
    linecol = _first_col(d, ("line", "line_score"))
    pickcol = _first_col(d, ("pick_type",))
    sidecol = _first_col(d, ("direction", "side"))
    rescol = _first_col(d, ("result", "grade"))
    actcol = _first_col(d, ("actual_value", "actual"))
    if not all([pcol, propcol, linecol, pickcol, sidecol]):
        return pd.DataFrame()
    d["pick_type"] = _clean_pick(d[pickcol])
    d = d[d["pick_type"].isin(["Goblin", "Standard", "Demon"])]
    d["side"] = d[sidecol].astype(str).str.upper().str.strip()
    d = d[d["side"].isin(["OVER", "UNDER"])]
    d = d[~((d["pick_type"].isin(["Goblin", "Demon"])) & (d["side"] == "UNDER"))]
    datecol = _first_col(d, ("game_date", "slate_date"))
    game_date = d[datecol].astype(str).str[:10] if datecol else d["__file_day"]
    bad = ~game_date.str.match(r"\d{4}-\d{2}-\d{2}")
    game_date = game_date.where(~bad, d["__file_day"])
    actual = pd.to_numeric(d[actcol], errors="coerce") if actcol else pd.Series(np.nan, index=d.index)
    result = d[rescol].astype(str).str.upper() if rescol else pd.Series("", index=d.index)
    out = pd.DataFrame({
        "game_date": game_date.to_numpy(),
        "player": d[pcol].astype(str).to_numpy(),
        "team": d[_first_col(d, ("team",))].astype(str).to_numpy() if _first_col(d, ("team",)) else "",
        "opp_team": d[_first_col(d, ("opp_team", "opponent"))].astype(str).to_numpy() if _first_col(d, ("opp_team", "opponent")) else "",
        "prop": d[propcol].astype(str).to_numpy(),
        "pick_type": d["pick_type"].astype(str).to_numpy(),
        "side": d["side"].astype(str).to_numpy(),
        "line": pd.to_numeric(d[linecol], errors="coerce").to_numpy(),
        "projection_id": "",
        "actual": actual.to_numpy(),
        "result": result.to_numpy(),
        "void_reason": "",
        "source": "graded_workbook",
        "season_tag": "graded",
    })
    out["hit"] = np.where(out["result"] == "HIT", 1, np.where(out["result"] == "MISS", 0, np.nan))
    out["push"] = (out["result"] == "PUSH").astype(int)
    out["void"] = out["result"].isin(["VOID", "DNP"]).astype(int)
    # If the workbook has an actual but no HIT/MISS, grade it.
    need = out["hit"].isna() & out["actual"].notna() & out["void"].eq(0)
    if need.any():
        for i in out.index[need]:
            hit, push, result = _grade_actual(float(out.at[i, "actual"]), float(out.at[i, "line"]), str(out.at[i, "side"]))
            out.at[i, "hit"] = hit
            out.at[i, "push"] = push
            out.at[i, "result"] = result
    out = out.dropna(subset=["line"])
    return pair_standard_sides(out)


def pair_standard_sides(df: pd.DataFrame) -> pd.DataFrame:
    """A Standard line is both Over and Under. Workbooks often store only the posted side.

    The other side is the same actual: a hit on one side is a miss on the other.
    Pushes and voids stay pushes and voids.
    """
    if df.empty or "pick_type" not in df.columns:
        return df
    std = df[df["pick_type"].astype(str).eq("Standard")]
    if std.empty:
        return df
    present = set(zip(
        std["player"].astype(str),
        std["prop"].astype(str),
        pd.to_numeric(std["line"], errors="coerce").round(2),
        std["game_date"].astype(str),
        std["side"].astype(str).str.upper(),
    ))
    rows = []
    for rec in std.to_dict("records"):
        side = str(rec.get("side") or "").upper()
        other = "UNDER" if side == "OVER" else "OVER" if side == "UNDER" else ""
        if not other:
            continue
        line = pd.to_numeric(rec.get("line"), errors="coerce")
        if pd.isna(line):
            continue
        key = (str(rec.get("player")), str(rec.get("prop")), round(float(line), 2), str(rec.get("game_date")), other)
        if key in present:
            continue
        present.add(key)
        neu = dict(rec)
        neu["side"] = other
        void = int(rec.get("void") or 0) == 1
        push = int(rec.get("push") or 0) == 1
        hit = pd.to_numeric(rec.get("hit"), errors="coerce")
        if void or push or pd.isna(hit):
            rows.append(neu)
            continue
        neu["hit"] = 0.0 if float(hit) == 1.0 else 1.0
        neu["result"] = "MISS" if neu["hit"] == 0.0 else "HIT"
        neu["push"] = 0
        neu["void"] = 0
        rows.append(neu)
    if not rows:
        return df
    return pd.concat([df, pd.DataFrame(rows)], ignore_index=True)


def _pid(v: object) -> str:
    s = str(v or "").strip()
    if s.lower() in {"", "nan", "none"}:
        return ""
    if s.endswith(".0"):
        s = s[:-2]
    return s


def attach_step1_projection_ids(df: pd.DataFrame, sport: str) -> pd.DataFrame:
    """Fill blank projection ids from the step1 board so line history can join."""
    if df.empty or "projection_id" not in df.columns:
        return df
    blank = df["projection_id"].map(_pid) == ""
    if not bool(blank.any()):
        return df
    glob = {
        "NHL": "*/nhl/step1*.csv",
        "CBB": "*/cbb/step1*.csv",
        "NFL": "*/nfl/step1*.csv",
        "CFB": "*/cfb/step1*.csv",
        "SOCCER": "*/soccer/step1*.csv",
        "MLB": "*/mlb/step1*.csv",
        "WNBA": "*/wnba/step1*.csv",
        "TENNIS": "*/tennis/step1*.csv",
        "GOLF": "*/golf/step1*.csv",
    }.get(sport)
    if not glob:
        return df
    proj_map: dict[tuple, str] = {}
    folder_map: dict[tuple, str] = {}
    folder_bad: set[tuple] = set()
    for f in sorted((REPO / "outputs").glob(glob)):
        day = f.parent.parent.name
        if len(day) != 10:
            continue
        try:
            d = pd.read_csv(f, encoding="utf-8-sig", low_memory=False)
        except Exception:
            continue
        pcol = _first_col(d, ("player_name", "player", "name"))
        propcol = _first_col(d, ("stat_type", "prop_type", "prop"))
        linecol = _first_col(d, ("line_score", "line", "standard_line"))
        pickcol = _first_col(d, ("pick_type", "odds_type"))
        projcol = _first_col(d, ("projection_id", "proj_id", "pp_projection_id"))
        if not all([pcol, propcol, linecol, pickcol, projcol]):
            continue
        if "start_time" in d.columns:
            dates = d["start_time"].astype(str).str[:10]
            dates = dates.where(dates.str.match(r"\d{4}-\d{2}-\d{2}"), day)
        else:
            dates = pd.Series([day] * len(d), index=d.index)
        picks = _clean_pick(d[pickcol])
        lines = pd.to_numeric(d[linecol], errors="coerce").round(2)
        projs = d[projcol].map(_pid)
        for player, prop, line, pick, gday, proj in zip(
            d[pcol].astype(str), d[propcol].astype(str), lines, picks, dates.astype(str), projs,
        ):
            if not proj or pd.isna(line):
                continue
            ident = (
                fold_name(player),
                fold_name(canon_prop(sport, prop)),
                float(line),
                str(pick),
            )
            proj_map[(*ident, str(gday)[:10])] = proj
            folder_key = (*ident, day)
            prev = folder_map.get(folder_key)
            if prev and prev != proj:
                folder_bad.add(folder_key)
            else:
                folder_map[folder_key] = proj
    if not proj_map and not folder_map:
        return df
    df = df.copy()
    filled = []
    sub = df.loc[blank, ["player", "prop", "line", "pick_type", "game_date"]]
    for rec in sub.itertuples(index=False):
        line = pd.to_numeric(rec.line, errors="coerce")
        key = (
            fold_name(rec.player),
            fold_name(canon_prop(sport, rec.prop)),
            round(float(line), 2) if pd.notna(line) else None,
            str(rec.pick_type),
            str(rec.game_date)[:10],
        )
        got = proj_map.get(key, "")
        if not got and key in folder_map and key not in folder_bad:
            got = folder_map[key]
        filled.append(got)
    df.loc[blank, "projection_id"] = filled
    n = sum(1 for x in filled if x)
    print(f"  projection_id filled from step1 {n:,}/{int(blank.sum()):,}", flush=True)
    return df


def load_tennis_match_grades() -> pd.DataFrame:
    """Grade stored tennis lines from the ESPN match log.

    Total Games uses match total games. Total Games Won uses games won.
    Standard is both sides of that actual. Aces and double faults are not in the log.
    A player with two matches on the same date is left out.
    """
    cache_path = REPO / "Sports" / "Tennis" / "cache" / "tennis_match_games.json"
    db = REPO / "data" / "line_history.db"
    if not cache_path.is_file() or not db.is_file():
        return pd.DataFrame()
    raw = json.loads(cache_path.read_text(encoding="utf-8"))
    matches = []
    for key, rows in raw.items():
        if str(key).startswith("pk:"):
            continue
        matches.extend(rows)
    if not matches:
        return pd.DataFrame()
    m = pd.DataFrame(matches)
    m["game_date"] = m["match_date_utc"].astype(str).str[:10]
    m["k"] = m["player"].map(fold_name)
    m = m[m["k"].astype(str).str.len() > 0]
    multi = m.groupby(["k", "game_date"])["competition_id"].transform("nunique")
    m = m.loc[multi.eq(1)].drop_duplicates(["k", "game_date"])
    m = m[(m["game_date"] >= "2026-09-12") & (m["game_date"] <= "2026-12-06")]
    if m.empty:
        return pd.DataFrame()
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    lines = pd.read_sql(
        """
        SELECT player, prop_type, pick_type, line, game_date, projection_id
        FROM (
            SELECT player, prop_type, pick_type, line, game_date, projection_id,
                   ROW_NUMBER() OVER (
                       PARTITION BY player, prop_type, pick_type, line, game_date
                       ORDER BY fetched_at
                   ) AS rn
            FROM line_history
            WHERE sport='TENNIS'
              AND game_date >= '2026-09-12' AND game_date <= '2026-12-06'
        )
        WHERE rn = 1
        """,
        con,
    )
    con.close()
    if lines.empty:
        return pd.DataFrame()
    lines["prop"] = [canon_prop("TENNIS", p) for p in lines["prop_type"]]
    lines = lines[lines["prop"].isin(["Total Games", "Total Games Won"])].copy()
    lines["k"] = lines["player"].map(fold_name)
    lines["pick_type"] = _clean_pick(lines["pick_type"])
    lines["line"] = pd.to_numeric(lines["line"], errors="coerce")
    lines = lines[lines["line"].notna() & lines["pick_type"].isin(["Standard", "Goblin", "Demon"])]
    joined = lines.merge(
        m[["k", "game_date", "games_won", "match_total_games", "opponent"]],
        on=["k", "game_date"],
        how="inner",
    )
    if joined.empty:
        return pd.DataFrame()
    joined["actual"] = np.where(
        joined["prop"].eq("Total Games"),
        pd.to_numeric(joined["match_total_games"], errors="coerce"),
        pd.to_numeric(joined["games_won"], errors="coerce"),
    )
    joined = joined[joined["actual"].notna()]
    rows = []
    for rec in joined.itertuples(index=False):
        sides = _sides_for(str(rec.pick_type))
        for side in sides:
            hit, push, result = _grade_actual(float(rec.actual), float(rec.line), side)
            rows.append({
                "game_date": rec.game_date,
                "player": rec.player,
                "team": "",
                "opp_team": str(rec.opponent or ""),
                "prop": rec.prop,
                "pick_type": rec.pick_type,
                "side": side,
                "line": float(rec.line),
                "projection_id": _pid(rec.projection_id),
                "actual": float(rec.actual),
                "result": result,
                "hit": hit,
                "push": push,
                "void": 0,
                "source": "tennis_match_log",
                "season_tag": "board",
                "feature_key": rec.player,
            })
    return pd.DataFrame(rows)


def actuals_as_boxes(graded: pd.DataFrame) -> pd.DataFrame:
    """One column per prop key, from graded actuals. Used when no real box exists."""
    if graded.empty:
        return pd.DataFrame()
    g = graded[graded["actual"].notna() & graded["void"].fillna(0).eq(0)].copy()
    if g.empty:
        return pd.DataFrame()
    g["prop_key"] = g["prop"].map(lambda p: (cat_for("TENNIS", p).key if cat_for("TENNIS", p) else fold_name(p)))
    # This helper is sport-agnostic; caller passes sport via prop text already canonical enough.
    wide = (
        g.groupby(["player", "game_date", "prop"], as_index=False)["actual"].mean()
    )
    # Store under a single 'actual_prop' is not enough for multi-prop L5.
    # Pivot prop fold to columns.
    wide["pkey"] = wide["prop"].map(fold_name)
    piv = wide.pivot_table(index=["player", "game_date"], columns="pkey", values="actual", aggfunc="first").reset_index()
    piv.columns = [str(c) for c in piv.columns]
    piv["team"] = ""
    piv["opp"] = ""
    return _finalize_boxes(piv, None)


# ---------------------------------------------------------------------------
# Features
# ---------------------------------------------------------------------------

def index_boxes(boxes: pd.DataFrame) -> dict[str, dict]:
    """Index by folded player name, and also by espn_player_id when present.

    Soccer (and other ESPN-log sports) boxes are name-keyed in `k`, but the
    slate features join prefers a stable ESPN id. Dual keys let either path hit.
    """
    out: dict[str, dict] = {}
    if boxes.empty:
        return out

    def _put(key: object, g: pd.DataFrame) -> None:
        s = str(key or "").strip()
        if not s or s.lower() in {"nan", "none"}:
            return
        g = g.sort_values("game_date").reset_index(drop=True)
        out[s] = {"df": g, "dates": g["game_date"].to_numpy()}

    for k, g in boxes.groupby("k", sort=False):
        _put(k, g)
    id_col = next(
        (
            c
            for c in ("espn_player_id", "espn_athlete_id", "athlete_id", "player_id")
            if c in boxes.columns
        ),
        None,
    )
    if id_col:
        ids = (
            boxes[id_col]
            .astype(str)
            .str.replace(r"\.0$", "", regex=True)
            .str.strip()
        )
        tmp = boxes.copy()
        tmp["_eid"] = ids
        for eid, g in tmp.groupby("_eid", sort=False):
            s = str(eid or "").strip()
            if s.isdigit():
                _put(s, g.drop(columns=["_eid"], errors="ignore"))
    return out


def prior_games(rec: dict, before: str) -> pd.DataFrame:
    i = int(np.searchsorted(rec["dates"], before, side="left"))
    return rec["df"].iloc[:i]


def _usable_stat_mask(frame: pd.DataFrame, col: str) -> pd.Series:
    """Non-null stat, excluding known DNP-zero (minutes present and <= 0)."""
    vals = pd.to_numeric(frame[col], errors="coerce")
    ok = vals.notna()
    if "minutes" in frame.columns:
        mins = pd.to_numeric(frame["minutes"], errors="coerce")
        ok = ok & ~(mins.notna() & (mins <= 0))
    return ok


def window_hits(prior: pd.DataFrame, col: str, line: float, side: str, n: int):
    """Last n usable stat values (step4 `_query_vals` shape), not last n games.

    Null-stat rows are skipped and the window walks further back — matching
    soccer/NBA step4 attach — so L5 games stay at 5 when older boxes exist.
    """
    if prior.empty or col not in prior.columns:
        return (np.nan, 0.0, np.nan, np.nan, np.nan)
    ok = _usable_stat_mask(prior, col)
    vals = pd.to_numeric(prior.loc[ok, col], errors="coerce").tail(n)
    if vals.empty:
        return (np.nan, 0.0, np.nan, np.nan, np.nan)
    hits = (vals < line).sum() if side == "UNDER" else (vals > line).sum()
    decided = int((vals != line).sum())
    hit_count = float(hits) if decided else np.nan
    avg = float(vals.mean())
    gap = avg - float(line)
    l5_sd = float((vals - line).std(ddof=0)) if len(vals) > 1 else 0.0
    # Second return is played games in the window (incl. pushes), matching
    # step5 line_games_played_* / over+under+push — not decided-only.
    return (hit_count, float(len(vals)), avg, gap, l5_sd)


def season_stats(prior: pd.DataFrame, col: str, line: float, side: str, open_d: str):
    sub = prior[prior["game_date"] >= open_d] if not prior.empty else prior
    if sub.empty or col not in sub.columns:
        return (np.nan, 0.0, np.nan, np.nan)
    ok = _usable_stat_mask(sub, col)
    vals_all = pd.to_numeric(sub.loc[ok, col], errors="coerce")
    if vals_all.empty:
        return (np.nan, 0.0, np.nan, np.nan)
    decided = vals_all[vals_all != line]
    if decided.empty:
        return (np.nan, 0.0, float(vals_all.mean()), np.nan)
    hits = (decided < line).sum() if side == "UNDER" else (decided > line).sum()
    return (float(hits), float(len(decided)), float(vals_all.mean()), float(hits) / float(len(decided)))


VOLUME = {
    "NHL": [("vol_sog_l5", "sog"), ("vol_toi_l5", "toi"), ("vol_pp_points_l5", "ppp")],
    "NFL": [("vol_targets_l5", "rec_tgt"), ("vol_carries_l5", "rush_att")],
    "CFB": [("vol_carries_l5", "rush_att")],
    "SOCCER": [("vol_shots_l5", "shots"), ("vol_sot_l5", "sot")],
    "CBB": [],
    "WNBA": [],
    "MLB": [],
    "TENNIS": [],
    "GOLF": [],
}


def _prop_key(sport: str, prop: object) -> str:
    cat = cat_for(sport, prop)
    return cat.key if cat else ""


def _actual_history(df: pd.DataFrame, sport: str) -> dict[tuple[str, str], pd.DataFrame]:
    """Same player and prop, one actual per date. Used when the box has no earlier game."""
    if df.empty or "actual" not in df.columns:
        return {}
    tmp = df[["player", "prop", "game_date", "actual"]].copy()
    tmp["actual"] = pd.to_numeric(tmp["actual"], errors="coerce")
    tmp = tmp[tmp["actual"].notna()]
    if tmp.empty:
        return {}
    tmp["pk"] = tmp["prop"].map(lambda p: _prop_key(sport, p))
    tmp = tmp[tmp["pk"].astype(str).str.len() > 0]
    tmp["k"] = tmp["player"].map(fold_name)
    tmp["game_date"] = tmp["game_date"].astype(str).str[:10]
    out: dict[tuple[str, str], pd.DataFrame] = {}
    for (k, pk), g in tmp.groupby(["k", "pk"], sort=False):
        g = g.groupby("game_date", as_index=False)["actual"].mean().sort_values("game_date")
        g = g.rename(columns={"actual": "_stat"})
        out[(str(k), str(pk))] = g.reset_index(drop=True)
    return out


def attach_features(df: pd.DataFrame, sport: str, boxes_idx: dict[str, dict]) -> pd.DataFrame:
    n = len(df)
    vol_names = [name for name, _ in VOLUME.get(sport, [])]
    cols_out = {name: np.full(n, np.nan) for name in [
        "l5_hits", "l5_n", "l10_hits", "l10_n", "l20_hits", "l20_n",
        "l5_avg", "l10_avg", "gap", "l5_sd", "gap_sd",
        "season_hits", "season_n", "season_avg", "season_hit_rate",
        "minutes_l5_avg", "starter_l5_rate",
        *vol_names,
    ]}
    stat_col = np.empty(n, dtype=object)
    unmapped = 0
    history = _actual_history(df, sport)
    players = df["feature_key"].to_numpy() if "feature_key" in df.columns else df["player"].to_numpy()
    props = df["prop"].to_numpy()
    lines = pd.to_numeric(df["line"], errors="coerce").to_numpy()
    sides = df["side"].to_numpy()
    dates = df["game_date"].astype(str).to_numpy()
    for i in range(n):
        if i and i % 25000 == 0:
            print(f"  features {i:,}/{n:,}", flush=True)
        cat = cat_for(sport, props[i])
        # Graded-actual boxes store folded prop labels, not canonical box cols.
        use_cols: tuple[str, ...] = ()
        kind = "single"
        if cat is not None and cat.kind == "special" and cat.key in _SPECIAL_NEED:
            use_cols = _COUNT_STATS
            kind = "special"
        elif cat is not None and cat.kind != "special":
            use_cols = cat.box_cols
            kind = cat.kind
        stat_col[i] = cat.key if kind == "special" and cat is not None else ("+".join(use_cols) if use_cols else "")
        if not use_cols or np.isnan(lines[i]):
            unmapped += int(cat is None)
            continue
        def _prior_depth(frame: pd.DataFrame) -> int:
            """Prefer histories with real appearances over wrong-id DNP stubs."""
            if frame is None or frame.empty:
                return 0
            if "minutes" in frame.columns:
                mins = pd.to_numeric(frame["minutes"], errors="coerce")
                return int((~(mins.notna() & (mins <= 0))).sum())
            return int(len(frame))

        def _id_matches_slate(rec_obj: dict | None, slate_folded: str) -> bool:
            if rec_obj is None or not slate_folded or "player" not in rec_obj.get("df", pd.DataFrame()).columns:
                return True
            names = {fold_name(p) for p in rec_obj["df"]["player"].tolist()}
            return slate_folded in names

        def _name_prior_single_id(slate_folded: str, before: str) -> pd.DataFrame:
            """Name fallback without merging two different ESPN ids who share a name.

            Step4 queries one espn_player_id (or one name that still returns one
            person's rows via that id). A folded-name index can glue twins
            (two Abdoulaye Secks) and break L10 parity — pick the matching
            single-id history with the deepest usable sample.
            """
            name_rec = boxes_idx.get(slate_folded)
            if name_rec is None:
                return pd.DataFrame()
            frame = prior_games(name_rec, before)
            if frame.empty or "espn_player_id" not in frame.columns:
                return frame
            eids = (
                frame["espn_player_id"]
                .astype(str)
                .str.replace(r"\.0$", "", regex=True)
                .str.strip()
            )
            best = pd.DataFrame()
            best_n = -1
            for eid, g in frame.assign(_eid=eids).groupby("_eid", sort=False):
                if not str(eid).isdigit():
                    continue
                # Prefer the id bucket whose box player name matches the slate.
                if "player" in g.columns:
                    names = {fold_name(p) for p in g["player"].tolist()}
                    if slate_folded not in names:
                        continue
                g2 = g.drop(columns=["_eid"], errors="ignore")
                n = _prior_depth(g2)
                if n > best_n:
                    best_n = n
                    best = g2
            return best if best_n >= 0 else frame

        prior = pd.DataFrame()
        key_raw = str(players[i] or "").strip().replace(".0", "")
        slate_folded = fold_name(df["player"].iloc[i]) if "player" in df.columns else ""
        key_is_espn_id = key_raw.isdigit()
        rec = boxes_idx.get(key_raw) or boxes_idx.get(fold_name(key_raw))
        # Numeric feature_key is the mapped ESPN id — trust it even when the box
        # display name differs (Mateo vs Nicolás). Name-match gating here rejected
        # good ids and name-fallback pulled the wrong twin / thin sample.
        if rec is not None and key_is_espn_id:
            prior = prior_games(rec, dates[i])
        else:
            id_ok = _id_matches_slate(rec, slate_folded)
            if rec is not None and id_ok:
                prior = prior_games(rec, dates[i])
            # Name-only keys or empty id history → single-id name fallback
            # (do not merge twins who share a folded name).
            if (not id_ok or _prior_depth(prior) == 0) and slate_folded:
                name_prior = _name_prior_single_id(slate_folded, dates[i])
                if _prior_depth(name_prior) > _prior_depth(prior):
                    prior = name_prior
        if not prior.empty:
            # Materialize the stat on the prior frame.
            if kind == "special":
                series = counting_special_frame(prior, cat.key if cat is not None else "")
                if series is None:
                    prior = pd.DataFrame()
                else:
                    prior = prior.copy()
                    prior["_stat"] = series.to_numpy()
            elif kind == "combo":
                missing = [c for c in use_cols if c not in prior.columns]
                if missing:
                    folded = fold_name(props[i])
                    if folded in prior.columns:
                        prior = prior.copy()
                        prior["_stat"] = pd.to_numeric(prior[folded], errors="coerce")
                    else:
                        prior = pd.DataFrame()
                else:
                    prior = prior.copy()
                    prior["_stat"] = sum(pd.to_numeric(prior[c], errors="coerce") for c in use_cols)
            else:
                col = use_cols[0]
                if col not in prior.columns:
                    folded = fold_name(props[i])
                    if folded in prior.columns:
                        col = folded
                    else:
                        prior = pd.DataFrame()
                        col = ""
                if col:
                    prior = prior.copy()
                    prior["_stat"] = pd.to_numeric(prior[col], errors="coerce")
        if prior.empty or "_stat" not in prior.columns:
            hist = history.get((fold_name(players[i]), _prop_key(sport, props[i])))
            if hist is None or hist.empty:
                continue
            cut = int(np.searchsorted(hist["game_date"].to_numpy(), dates[i], side="left"))
            prior = hist.iloc[:cut]
            if prior.empty:
                continue
        h5, n5, a5, g5, sd5 = window_hits(prior, "_stat", float(lines[i]), str(sides[i]), 5)
        h10, n10, a10, _, _ = window_hits(prior, "_stat", float(lines[i]), str(sides[i]), 10)
        h20, n20, _, _, _ = window_hits(prior, "_stat", float(lines[i]), str(sides[i]), 20)
        sh, sn, savg, shr = season_stats(prior, "_stat", float(lines[i]), str(sides[i]), season_open(sport, dates[i]))
        cols_out["l5_hits"][i] = h5
        cols_out["l5_n"][i] = n5
        cols_out["l10_hits"][i] = h10
        cols_out["l10_n"][i] = n10
        cols_out["l20_hits"][i] = h20
        cols_out["l20_n"][i] = n20
        cols_out["l5_avg"][i] = a5
        cols_out["l10_avg"][i] = a10
        cols_out["gap"][i] = g5
        cols_out["l5_sd"][i] = sd5
        if sd5 is not None and not np.isnan(sd5) and sd5 > 1e-9 and g5 is not None and not np.isnan(g5):
            cols_out["gap_sd"][i] = g5 / sd5
        cols_out["season_hits"][i] = sh
        cols_out["season_n"][i] = sn
        cols_out["season_avg"][i] = savg
        cols_out["season_hit_rate"][i] = shr
        if "pitcher_flag" in prior.columns and prior["pitcher_flag"].notna().any():
            cols_out.setdefault("pitcher_flag", np.full(n, np.nan))
            cols_out["pitcher_flag"][i] = float(pd.to_numeric(prior["pitcher_flag"], errors="coerce").dropna().iloc[-1])
        last5 = prior.tail(5)
        if "minutes" in last5.columns and last5["minutes"].notna().any():
            cols_out["minutes_l5_avg"][i] = float(pd.to_numeric(last5["minutes"], errors="coerce").mean())
        if "starter" in last5.columns and last5["starter"].notna().any():
            flag = pd.to_numeric(last5["starter"], errors="coerce")
            if flag.notna().any():
                cols_out["starter_l5_rate"][i] = float((flag.fillna(0) > 0).mean())
        for name, col in VOLUME.get(sport, []):
            if col in last5.columns:
                cols_out[name][i] = float(pd.to_numeric(last5[col], errors="coerce").mean())
    out = df.copy()
    out["stat_col"] = stat_col
    for k, arr in cols_out.items():
        out[k] = arr
    if "vol_snap_share_l5" not in out.columns and sport in {"NFL", "CFB"}:
        out["vol_snap_share_l5"] = np.nan
    if sport == "MLB":
        if "pitcher_flag" not in out.columns:
            out["pitcher_flag"] = np.nan
        out["lineup_spot"] = np.nan
    if sport == "TENNIS":
        out["surface"] = ""
        out["opp_rank"] = np.nan
    out.attrs["unmapped"] = unmapped
    return out


def align_teams_from_box(df: pd.DataFrame, boxes: pd.DataFrame) -> pd.DataFrame:
    """Use the box's team and opponent codes for the same player-date.

    Board labels (full club names, ESPN ids) do not match the box abbreviations.
    The same-day box is the game being graded, so this is identity, not a future feature.
    """
    if df.empty or boxes.empty or "team_n" not in boxes.columns:
        return df
    who = df["feature_key"] if "feature_key" in df.columns else df["player"]
    grouped = (
        boxes.groupby(["k", "game_date"], sort=False)[["team_n", "opp_n"]]
        .first()
    )
    team_map = grouped["team_n"].to_dict()
    opp_map = grouped["opp_n"].to_dict()
    keys = list(zip(who.map(fold_name), df["game_date"].astype(str)))
    team = [str(team_map.get(k) or "") for k in keys]
    opp = [str(opp_map.get(k) or "") for k in keys]
    df = df.copy()
    team_s = pd.Series(team, index=df.index)
    opp_s = pd.Series(opp, index=df.index)
    hit = team_s.str.strip().ne("")
    df.loc[hit, "team"] = team_s.loc[hit]
    hit_o = opp_s.str.strip().ne("")
    df.loc[hit_o, "opp_team"] = opp_s.loc[hit_o]
    return df


def backfill_opp(df: pd.DataFrame, boxes: pd.DataFrame) -> pd.DataFrame:
    """Board opp is often blank. Use the same-day box opponent."""
    if df.empty or boxes.empty or "opp_n" not in boxes.columns:
        return df
    opp_map = (
        boxes.groupby(["k", "game_date"])["opp_n"]
        .agg(lambda s: next((str(x) for x in s if str(x).strip()), ""))
        .to_dict()
    )
    df = df.copy()
    blank = df["opp_team"].astype(str).str.strip().isin({"", "nan", "None", "—", "-", "–"})
    who = df["feature_key"] if "feature_key" in df.columns else df["player"]
    keys = list(zip(who.map(fold_name), df["game_date"].astype(str)))
    filled = pd.Series([opp_map.get(k, "") for k in keys], index=df.index)
    df.loc[blank, "opp_team"] = filled.loc[blank]
    return df


def attach_rest(df: pd.DataFrame, boxes_idx: dict[str, dict]) -> pd.DataFrame:
    n = len(df)
    rest = np.full(n, np.nan)
    b2b = np.zeros(n)
    orest = np.full(n, np.nan)
    ob2b = np.zeros(n)
    dates = df["game_date"].astype(str).to_numpy()
    players = df["feature_key"].to_numpy() if "feature_key" in df.columns else df["player"].to_numpy()
    opps = df["opp_team"].astype(str).to_numpy() if "opp_team" in df.columns else np.array([""] * n)
    # Opponent rest needs a team index, filled later if we have team games.
    for i in range(n):
        rec = boxes_idx.get(fold_name(players[i]))
        if rec is None:
            continue
        prior = prior_games(rec, dates[i])
        if prior.empty:
            continue
        prev = str(prior.iloc[-1]["game_date"])
        try:
            delta = (datetime.strptime(dates[i], "%Y-%m-%d") - datetime.strptime(prev, "%Y-%m-%d")).days - 1
        except ValueError:
            continue
        rest[i] = delta
        b2b[i] = 1 if delta == 0 else 0
    df = df.copy()
    df["days_rest"] = rest
    df["b2b_flag"] = b2b
    df["opp_days_rest"] = orest
    df["opp_b2b_flag"] = np.nan
    return df


def _team_games(boxes: pd.DataFrame) -> pd.DataFrame:
    if boxes.empty or "team_n" not in boxes.columns:
        return pd.DataFrame()
    num = [c for c in boxes.columns if c not in {
        "game_date", "player", "team", "k", "team_n", "opp_n", "position", "event_id",
        "league", "player_type", "season", "player_norm", "player_key",
    } and pd.api.types.is_numeric_dtype(boxes[c])]
    if not num:
        return pd.DataFrame()
    g = boxes.groupby(["game_date", "team_n"], as_index=False)[num].sum(min_count=1)
    opp = (
        boxes.groupby(["game_date", "team_n"])["opp_n"]
        .agg(lambda s: s.value_counts().index[0] if len(s) else "")
        .reset_index()
    )
    g = g.merge(opp, on=["game_date", "team_n"], how="left")
    return g


def attach_team_context(df: pd.DataFrame, sport: str, boxes: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col in (
        "team_off_rank", "opp_stat_def_rank", "opp_def_rank", "team_net_l10",
        "team_power", "opp_power", "matchup_gap", "team_pace_l10",
    ):
        df[col] = np.nan
    tg = _team_games(boxes)
    if tg.empty:
        return df
    if "points" in tg.columns:
        score_col = "points"
    elif "pts" in tg.columns:
        score_col = "pts"
    elif "goals" in tg.columns:
        score_col = "goals"
    elif "runs" in tg.columns:
        score_col = "runs"
    elif "team_score_part" in tg.columns:
        score_col = "team_score_part"
    else:
        score_col = None
    by_team: dict[str, pd.DataFrame] = {}
    game_cell: dict[tuple[str, str], object] = {}
    for team, g in tg.groupby("team_n", sort=False):
        g = g.sort_values("game_date").reset_index(drop=True)
        by_team[str(team)] = g
        for rec in g.itertuples(index=False):
            game_cell[(str(team), str(rec.game_date))] = rec

    def l10(team: str, before: str, col: str) -> float:
        g = by_team.get(team)
        if g is None or col not in g.columns:
            return np.nan
        i = int(np.searchsorted(g["game_date"].to_numpy(), before, side="left"))
        window = g.iloc[max(0, i - 10):i]
        if window.empty:
            return np.nan
        return float(pd.to_numeric(window[col], errors="coerce").mean())

    # Precompute allowed = opponent's for, stored back on each team-game via opp join once per stat used.
    # Simpler path: for each prop row, opp L10 of the stat is the mean of that stat summed by the opp's opponents.
    # Build allowed column per stat lazily below per unique date — too heavy.
    # Instead: for each team-game, allowed_<col> = the opp team's same-day sum, joined once.
    dates = df["game_date"].astype(str).unique().tolist()
    teams = list(by_team)
    # Offense rank cache per date
    off_rank_cache: dict[str, dict[str, float]] = {}
    if score_col:
        for d in dates:
            vals = {t: l10(t, d, score_col) for t in teams}
            s = pd.Series(vals).dropna()
            if s.empty:
                continue
            # 1 = highest scoring
            ranks = s.rank(ascending=False, method="min")
            off_rank_cache[d] = ranks.to_dict()
            nets = {}
            # net uses score for minus score allowed. Allowed = opp's score that game, averaged.
            # Approximate allowed L10 as mean of opponent score_col on those games.
            for t, g in by_team.items():
                i = int(np.searchsorted(g["game_date"].to_numpy(), d, side="left"))
                window = g.iloc[max(0, i - 10):i]
                if window.empty or "opp_n" not in window.columns:
                    continue
                allowed = []
                for r in window.itertuples(index=False):
                    hit = game_cell.get((str(r.opp_n), str(r.game_date)))
                    if hit is None:
                        continue
                    v = getattr(hit, score_col, None)
                    if v is not None and pd.notna(v):
                        allowed.append(float(v))
                if allowed and pd.notna(vals.get(t)):
                    nets[t] = float(vals[t]) - float(np.mean(allowed))
            df.attrs.setdefault("nets", {})[d] = nets

    # Stat defense ranks: cache (date, stat) -> team rank of L10 stat allowed.
    # Allowed L10 = mean of opp's stat on prior games. We compute from by_team sums.
    def_cache: dict[tuple[str, str], dict[str, float]] = {}

    def def_ranks(d: str, col: str) -> dict[str, float]:
        key = (d, col)
        if key in def_cache:
            return def_cache[key]
        allowed_l10 = {}
        for t, g in by_team.items():
            if col not in g.columns:
                continue
            i = int(np.searchsorted(g["game_date"].to_numpy(), d, side="left"))
            window = g.iloc[max(0, i - 10):i]
            vals = []
            for r in window.itertuples(index=False):
                hit = game_cell.get((str(getattr(r, "opp_n", "")), str(r.game_date)))
                if hit is None:
                    continue
                v = getattr(hit, col, None)
                if v is not None and pd.notna(v):
                    vals.append(float(v))
            if vals:
                allowed_l10[t] = float(np.mean(vals))
        s = pd.Series(allowed_l10)
        ranks = s.rank(ascending=True, method="min").to_dict() if not s.empty else {}
        def_cache[key] = ranks
        return ranks

    def _rest_days(team: str, before: str) -> float:
        g = by_team.get(team)
        if g is None or g.empty:
            return np.nan
        i = int(np.searchsorted(g["game_date"].to_numpy(), before, side="left"))
        if i <= 0:
            return np.nan
        prev = str(g.iloc[i - 1]["game_date"])
        try:
            return float((datetime.strptime(before, "%Y-%m-%d") - datetime.strptime(prev, "%Y-%m-%d")).days - 1)
        except ValueError:
            return np.nan

    off = []
    dstat = []
    dpts = []
    net = []
    pace = []
    tpow = []
    opow = []
    gap = []
    orest = []
    ob2b = []
    score_ranks_pts = {}
    for r in df.itertuples(index=False):
        d = str(r.game_date)
        team = norm_team(r.team)
        opp = norm_team(r.opp_team)
        cat = cat_for(sport, r.prop)
        stat = cat.box_cols[0] if cat and cat.kind == "single" else (score_col or "")
        off.append(off_rank_cache.get(d, {}).get(team, np.nan))
        ranks = def_ranks(d, stat) if stat else {}
        dstat.append(ranks.get(opp, np.nan))
        if score_col:
            pr = def_ranks(d, score_col)
            dpts.append(pr.get(opp, np.nan))
        else:
            dpts.append(np.nan)
        nets = df.attrs.get("nets", {}).get(d, {})
        tn = nets.get(team, np.nan)
        on = nets.get(opp, np.nan)
        net.append(tn)
        tpow.append(tn)
        opow.append(on)
        gap.append(tn - on if pd.notna(tn) and pd.notna(on) else np.nan)
        if score_col and team in by_team:
            # pace proxy = own score L10 + allowed L10
            own = l10(team, d, score_col)
            # allowed already inside net = own - allowed => allowed = own - net
            if pd.notna(own) and pd.notna(tn):
                pace.append(own + (own - tn))
            else:
                pace.append(np.nan)
        else:
            pace.append(np.nan)
        od = _rest_days(opp, d) if opp else np.nan
        orest.append(od)
        ob2b.append(1.0 if od == 0 else (0.0 if pd.notna(od) else np.nan))
    df["team_off_rank"] = off
    df["opp_stat_def_rank"] = dstat
    df["opp_def_rank"] = dpts
    df["team_net_l10"] = net
    df["team_power"] = tpow
    df["opp_power"] = opow
    df["matchup_gap"] = gap
    df["team_pace_l10"] = pace
    df["opp_days_rest"] = orest
    df["opp_b2b_flag"] = ob2b
    return df


def attach_spreads(df: pd.DataFrame, sport: str) -> pd.DataFrame:
    df = df.copy()
    for c, v in {
        "spread": np.nan, "total": np.nan, "favorite": "", "home_away": "",
        "team_spread": np.nan, "line_source": "",
    }.items():
        df[c] = v
    db = REPO / "data" / "cache" / "game_lines_history.db"
    if not db.exists():
        return df
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    lines = pd.read_sql(
        "SELECT game_date, home, away, spread_close, spread_open, total_close, total_open "
        "FROM game_history WHERE sport = ?",
        con,
        params=(sport,),
    )
    con.close()
    if lines.empty:
        return df
    lines["game_date"] = lines["game_date"].astype(str).str[:10]
    lines["home_n"] = lines["home"].map(norm_team)
    lines["away_n"] = lines["away"].map(norm_team)
    lines["spread"] = pd.to_numeric(lines["spread_close"], errors="coerce").fillna(
        pd.to_numeric(lines["spread_open"], errors="coerce")
    )
    lines["total"] = pd.to_numeric(lines["total_close"], errors="coerce").fillna(
        pd.to_numeric(lines["total_open"], errors="coerce")
    )
    by_home = {(r.game_date, r.home_n): r for r in lines.itertuples(index=False)}
    by_away = {(r.game_date, r.away_n): r for r in lines.itertuples(index=False)}
    spread, total, fav, ha, tsp, src = [], [], [], [], [], []
    for r in df.itertuples(index=False):
        key = (str(r.game_date), norm_team(r.team))
        row = by_home.get(key)
        side = "HOME" if row is not None else ""
        if row is None:
            row = by_away.get(key)
            side = "AWAY" if row is not None else ""
        if row is None or pd.isna(row.spread):
            spread.append(np.nan); total.append(np.nan); fav.append(""); ha.append(""); tsp.append(np.nan); src.append("")
            continue
        sp = float(row.spread)
        team_sp = sp if side == "HOME" else -sp
        favorite = "HOME" if sp < 0 else ("AWAY" if sp > 0 else "PICK")
        spread.append(sp)
        total.append(float(row.total) if pd.notna(row.total) else np.nan)
        fav.append(favorite)
        ha.append(side)
        tsp.append(team_sp)
        src.append("game_lines_history")
    df["spread"] = spread
    df["total"] = total
    df["favorite"] = fav
    df["home_away"] = ha
    df["team_spread"] = tsp
    df["line_source"] = src
    return df


def attach_line_moves(df: pd.DataFrame, sport: str) -> pd.DataFrame:
    df = df.copy()
    raw_proj = df["projection_id"] if "projection_id" in df.columns else pd.Series([""] * len(df))

    def _proj(v: object) -> str:
        s = str(v or "").strip()
        if s.lower() in {"", "nan", "none"}:
            return ""
        if s.endswith(".0"):
            s = s[:-2]
        return s

    df["projection_id"] = raw_proj.map(_proj)
    df["first_line"] = np.nan
    df["last_line"] = np.nan
    df["n_fetches"] = np.nan
    df["line_move"] = np.nan
    lh = REPO / "data" / "line_history.db"
    if not lh.exists() or df.empty:
        return df
    ids = sorted({x for x in df["projection_id"].tolist() if x})
    if not ids:
        return df
    con = sqlite3.connect(f"file:{lh}?mode=ro", uri=True)
    # Pull this sport only, then filter ids in pandas (NFL history is large).
    dates = sorted(d for d in df["game_date"].astype(str).unique() if len(d) == 10)
    hist = pd.read_sql(
        """
        SELECT projection_id, pick_type, line, fetched_at, start_time, game_date
        FROM line_history
        WHERE sport = ?
          AND projection_id IS NOT NULL AND TRIM(projection_id) != ''
        """,
        con,
        params=(sport,),
    )
    con.close()
    if hist.empty:
        return df
    hist["projection_id"] = hist["projection_id"].astype(str).str.replace(r"\.0$", "", regex=True)
    hist = hist[hist["projection_id"].isin(ids)]
    if hist.empty:
        return df
    # Mixed naive and offset timestamps. A single inferred format turns the offset rows into NaT.
    fetched = pd.to_datetime(hist["fetched_at"], errors="coerce", utc=True, format="mixed")
    tip = pd.to_datetime(hist["start_time"], errors="coerce", utc=True, format="mixed")
    pre = fetched.notna() & (tip.isna() | (fetched < tip))
    hist = hist.loc[pre].copy()
    hist["_fetched"] = fetched.loc[hist.index]
    hist = hist.sort_values("_fetched")
    # Opening rung is the first pre-tip pick type, not whichever row sqlite returned first.
    first_type = hist.groupby("projection_id")["pick_type"].transform("first")
    hist = hist[hist["pick_type"].astype(str) == first_type.astype(str)].copy()
    if hist.empty:
        return df
    agg = hist.groupby("projection_id", sort=False).agg(
        first_line=("line", "first"),
        last_line=("line", "last"),
        n_fetches=("line", "size"),
    ).reset_index()
    df = df.drop(columns=["first_line", "last_line", "n_fetches", "line_move"], errors="ignore")
    df = df.merge(agg, how="left", on="projection_id")
    matched = df["n_fetches"].notna()
    df["line_move"] = np.where(matched, pd.to_numeric(df["last_line"], errors="coerce") - pd.to_numeric(df["first_line"], errors="coerce"), np.nan)
    print(f"  line_move matched {int(matched.sum()):,}/{len(df):,}", flush=True)
    return df


def write_readme(path: Path, sport: str, df: pd.DataFrame, notes: list[str]) -> None:
    parent = {"CBB": "NBA", "WCBB": "WNBA", "CFB": "NFL"}.get(sport, sport)
    cats = categories_for_sport(sport) or categories_for_sport(parent)
    counts = df["prop"].astype(str).value_counts()
    used = {}
    for prop, n in counts.items():
        cat = cat_for(sport, prop)
        key = cat.key if cat else f"unmapped:{prop}"
        used.setdefault(key, {"n": 0, "label": cat.card_label if cat else prop, "kind": cat.kind if cat else ""})
        used[key]["n"] += int(n)
    scoring, other = [], []
    for key, info in sorted(used.items(), key=lambda kv: -kv[1]["n"]):
        bucket = scoring if key in SCORING_KEYS or "point" in key or key in {"goals", "assists"} else other
        bucket.append(f"- {info['label']} (`{key}`): {info['n']:,} rows")
    feature_cols = [
        c for c in df.columns
        if c not in {"player", "team", "opp_team", "prop", "pick_type", "side", "result", "void_reason", "source", "season_tag", "stat_col", "favorite", "home_away", "line_source"}
    ]
    lines = [
        f"# {sport} master graded props",
        "",
        f"Built: {datetime.now(ET).isoformat(timespec='seconds')}",
        f"File: `{path.name.replace('_README.md', '.parquet')}`",
        "",
        "## Row identity",
        "One row per `(player, prop, line, pick_type, side, game_date)`.",
        "Goblin/Demon: OVER only. Standard: OVER and UNDER.",
        "",
        "## Leakage rule",
        "L5/L10/L20, season average, season hit rate, minutes/TOI, volume, rest, and opponent ranks use only games with `game_date` **strictly before** the prop date.",
        "",
        "## Column coverage",
        "| column | filled | share |",
        "|---|---:|---:|",
    ]
    n = max(len(df), 1)
    for c in feature_cols:
        kind = str(df[c].dtype)
        if kind == "object" or kind == "str" or kind.startswith("string"):
            filled = df[c].astype(str).str.strip().replace({"": np.nan, "nan": np.nan, "None": np.nan, "<NA>": np.nan}).notna().sum()
        else:
            filled = df[c].notna().sum()
        lines.append(f"| {c} | {int(filled):,} | {filled / n:.1%} |")
    lines += ["", "## Prop categories", "", "### Scoring (points-type)", ""]
    lines += scoring or ["- none"]
    lines += ["", "### Other props", ""]
    lines += other or ["- none"]
    lines += ["", "## Counts", f"- total rows: **{len(df):,}**", ""]
    if not df.empty:
        ct = df.groupby(["season_tag", "pick_type"], dropna=False).size().reset_index(name="n")
        lines.append("### by season_tag × pick_type")
        for r in ct.itertuples(index=False):
            lines.append(f"- {r.season_tag} / {r.pick_type}: {r.n:,}")
    lines += ["", "## Notes"]
    for note in notes:
        lines.append(f"- {note}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def regrade_export_from_box(df: pd.DataFrame, sport: str, boxes: pd.DataFrame) -> tuple[pd.DataFrame, int, int]:
    """Replace graded-export actuals with the same-day box stat.

    The 2026-03 NHL export stored mostly zeros, so Unders hit about 80% and
    Shots On Goal Over hit 0%. Rows with no box line are dropped.
    """
    if df.empty or boxes.empty or "source" not in df.columns:
        return df, 0, 0
    mask = df["source"].astype(str).eq("graded_export_20260516")
    if not mask.any():
        return df, 0, 0
    mlb_ids = mlb_name_to_id() if sport == "MLB" else {}
    lookup: dict[tuple[str, str], pd.Series] = {}
    for (k, gd), g in boxes.groupby(["k", "game_date"], sort=False):
        lookup[(str(k), str(gd)[:10])] = g.iloc[-1]
    df = df.copy()
    if "void_reason" not in df.columns:
        df["void_reason"] = ""
    drop: list = []
    fixed = 0
    for i in df.index[mask]:
        cat = cat_for(sport, df.at[i, "prop"])
        if cat is None or cat.kind == "special":
            drop.append(i)
            continue
        who = fold_name(df.at[i, "player"])
        if sport == "MLB":
            who = mlb_ids.get(who, "")
        rec = lookup.get((who, str(df.at[i, "game_date"])[:10])) if who else None
        if rec is None:
            drop.append(i)
            continue
        if cat.box_cols == ("toi",) and "minutes" in rec.index:
            act = parse_minutes(rec.get("minutes"))
        else:
            act = stat_from_row(rec, cat.box_cols, cat.kind)
        mins = parse_minutes(rec.get("minutes")) if "minutes" in rec.index else np.nan
        if pd.notna(mins) and float(mins) <= 0:
            df.at[i, "actual"] = np.nan
            df.at[i, "hit"] = np.nan
            df.at[i, "push"] = 0
            df.at[i, "void"] = 1
            df.at[i, "result"] = "VOID"
            df.at[i, "void_reason"] = "DNP"
            df.at[i, "source"] = "export_box"
            fixed += 1
            continue
        if pd.isna(act):
            drop.append(i)
            continue
        hit, push, result = _grade_actual(float(act), float(df.at[i, "line"]), str(df.at[i, "side"]))
        df.at[i, "actual"] = round(float(act), 2)
        df.at[i, "hit"] = hit
        df.at[i, "push"] = push
        df.at[i, "void"] = 0
        df.at[i, "result"] = result
        df.at[i, "void_reason"] = ""
        df.at[i, "source"] = "export_box"
        fixed += 1
    if drop:
        df = df.drop(index=drop)
    return df, fixed, len(drop)


def _soccer_shots_half_line(prop: object, line: object, pick_type: object = "Standard") -> bool:
    """Full-board history can still hold half Shots lines after prop cleanup.

    Standard Shots 0.5 / 1.5 are typical half-game faces. Goblin/Demon soft
    Shots often post 0.5 / 1.5 on the full board, so leave those alone.
    Do not use this on Shots On Target or Goals.
    """
    if str(pick_type or "").strip().lower() not in {"standard", "std", ""}:
        return False
    p = re.sub(r"[^a-z0-9]+", "", str(prop or "").lower())
    if p not in {"shots", "shot"}:
        return False
    try:
        return float(line) in {0.5, 1.5}
    except (TypeError, ValueError):
        return False


def attach_soccer_period_league(df: pd.DataFrame, boxes: pd.DataFrame) -> pd.DataFrame:
    """Add period (Full/1H/2H) and league. Half-game boards stay separate.

    period comes from the PrizePicks board id/name (SOCCER1H → 1H).
    league is the board family (EPL, MLS, UCL, …). When the board is the club
    aggregate SOCCER, league is the ESPN competition label from the box so
    full-game by-league tests still split MLS from Bundesliga.

    period_hint flags Full-board Shots at 0.5 / 1.5 as HalfLikely so Dec 22
    Full tests can drop them until real half boards are fetched.
    """
    from utils.pp_leagues import _SOCCER_NAMED, board_for_name, period_and_family, sport_for
    from utils.soccer_league_normalize import SLUG_TO_NAME, normalize_soccer_league

    out = df.copy()
    n = len(out)
    period = ["Full"] * n
    period_hint = ["Full"] * n
    league = ["SOCCER"] * n
    boards = out["pp_board"].astype(str) if "pp_board" in out.columns else pd.Series([""] * n, index=out.index)
    props = out["prop"].astype(str) if "prop" in out.columns else pd.Series([""] * n, index=out.index)
    lines = out["line"] if "line" in out.columns else pd.Series([None] * n, index=out.index)
    picks = out["pick_type"] if "pick_type" in out.columns else pd.Series(["Standard"] * n, index=out.index)
    # Competition from the same-day box (player + date).
    comp_map: dict[tuple[str, str], str] = {}
    if not boxes.empty and "league" in boxes.columns:
        tmp = boxes[["k", "game_date", "league"]].copy()
        tmp["game_date"] = tmp["game_date"].astype(str).str[:10]
        for (k, gd), g in tmp.groupby(["k", "game_date"], sort=False):
            raw = next((str(x) for x in g["league"] if str(x).strip()), "")
            slug = normalize_soccer_league(raw)
            label = SLUG_TO_NAME.get(slug, "") or (raw if raw and "." not in raw else slug or raw)
            if label:
                comp_map[(str(k), str(gd)[:10])] = str(label)
    keys = list(zip(out["player"].map(fold_name), out["game_date"].astype(str).str[:10]))
    for i, idx in enumerate(out.index):
        board = str(boards.loc[idx] or "").strip()
        prop = str(props.loc[idx] or "")
        line = lines.loc[idx] if idx in lines.index else None
        pick = picks.loc[idx] if idx in picks.index else "Standard"
        if not board or board.lower() in {"nan", "none"}:
            # Prop text can still carry a half prefix on an old export.
            if re.match(r"^(?:1H|2H)\b", prop, re.IGNORECASE):
                period[i] = prop[:2].upper()
            else:
                period[i] = "Full"
            league[i] = comp_map.get(keys[i], "SOCCER") or "SOCCER"
        else:
            if board.isdigit():
                named = sport_for(board) or board
            else:
                row = board_for_name(board)
                named = row.sport if row else board
            per, family = period_and_family(named)
            m = re.match(r"^(1H|2H)\b", prop, re.IGNORECASE)
            if m:
                per = m.group(1).upper()
            period[i] = per
            fam = family or "SOCCER"
            if fam in _SOCCER_NAMED:
                league[i] = fam
            else:
                # Club aggregate SOCCER / SOCCERSZN / unknown: competition from the box.
                league[i] = comp_map.get(keys[i], "SOCCER") or "SOCCER"
        if period[i] in {"1H", "2H"}:
            period_hint[i] = period[i]
        elif _soccer_shots_half_line(prop, line, pick):
            period_hint[i] = "HalfLikely"
        else:
            period_hint[i] = period[i]
    out["period"] = period
    out["period_hint"] = period_hint
    out["league"] = league
    return out


def build(sport: str, asof: str) -> None:
    sport = sport.upper()
    print(f"[{sport}] boxes", flush=True)
    boxes, notes = load_boxes(sport)
    print(f"  boxes={len(boxes):,}", flush=True)
    boxes_idx = index_boxes(boxes)
    print(f"[{sport}] export", flush=True)
    exp = load_export(sport)
    print(f"  export={len(exp):,}", flush=True)
    print(f"[{sport}] step1 grade", flush=True)
    season = load_step1(sport, boxes) if not boxes.empty else pd.DataFrame()
    print(f"  step1={len(season):,}", flush=True)
    notes.extend(getattr(load_step1, "skip_notes", []) or [])
    if season.empty and sport == "TENNIS":
        print(f"[{sport}] match-log grade", flush=True)
        season = load_tennis_match_grades()
        print(f"  match_log={len(season):,}", flush=True)
        if not season.empty:
            notes.append(
                "Graded from line_history joined to Sports/Tennis/cache/tennis_match_games.json on player and match date. "
                "Total Games uses match total games. Total Games Won uses games won. "
                "Standard is both sides from that actual. "
                "Aces and double faults are empty in the log, so those props are left out. "
                "The log covers 2026-09-12 through 2026-12-06. A player with two matches on the same date is left out."
            )
            boxes = actuals_as_boxes(season)
            boxes_idx = index_boxes(boxes)
            notes.append("No season box. L-windows are prior graded actuals of the same prop, still strictly before the prop date.")
    if season.empty:
        print(f"[{sport}] graded workbooks", flush=True)
        season = load_graded_workbooks(sport)
        print(f"  workbooks={len(season):,}", flush=True)
        if sport == "TENNIS" and not season.empty:
            notes.append(
                "Standard rows are paired. The workbook stores one side; the other side is the same actual with the hit flipped."
            )
            notes.append(
                "projection_id is joined from step1 on player, prop, line, and pick type. The match date is the start date, then the scrape date when that board row is unique."
            )
        if boxes.empty and not season.empty:
            boxes = actuals_as_boxes(season)
            # actuals_as_boxes folds tennis via cat_for TENNIS inside — rebuild with this sport
            boxes_idx = index_boxes(boxes)
            notes.append("No season box. L-windows are prior graded actuals of the same prop, still strictly before the prop date.")
    frames = [x for x in (exp, season) if x is not None and not x.empty]
    if not frames:
        notes.append("No graded rows and no step1 rows could be built.")
        base = pd.DataFrame(columns=[
            "game_date", "player", "team", "opp_team", "prop", "pick_type", "side", "line",
            "projection_id", "actual", "result", "hit", "push", "void", "source", "season_tag",
        ])
    else:
        base = pd.concat(frames, ignore_index=True)
        base["prop"] = [canon_prop(sport, p) for p in base["prop"]]
        base = base.drop_duplicates(
            ["player", "prop", "line", "pick_type", "side", "game_date"], keep="last"
        )
        mapped = base["prop"].map(lambda p: cat_for(sport, p) is not None)
        dropped = int((~mapped).sum())
        if dropped:
            notes.append(f"Dropped {dropped:,} rows with no prop category (blank or unmapped labels).")
            base = base.loc[mapped].copy()
    print(f"  unique={len(base):,}", flush=True)
    if len(base):
        if "feature_key" not in base.columns:
            base["feature_key"] = base["player"]
        else:
            missing_key = base["feature_key"].isna() | base["feature_key"].astype(str).str.strip().isin({"", "nan", "None"})
            base.loc[missing_key, "feature_key"] = base.loc[missing_key, "player"]
        base = attach_step1_projection_ids(base, sport)
        if sport == "MLB":
            ids = mlb_name_to_id()
            mapped = base["player"].map(lambda p: ids.get(fold_name(p), ""))
            hit = mapped.astype(str).str.len().gt(0)
            base.loc[hit, "feature_key"] = mapped.loc[hit]
        base = align_teams_from_box(base, boxes)
        base = backfill_opp(base, boxes)
        base, n_fixed, n_drop = regrade_export_from_box(base, sport, boxes)
        if n_fixed or n_drop:
            print(f"  export regraded from box {n_fixed:,}, dropped {n_drop:,}", flush=True)
            note = (
                "Graded-export actuals are replaced with the same-day box stat. "
                f"Regraded {n_fixed:,}. Dropped {n_drop:,} with no box line."
            )
            if sport == "NHL":
                note += " The 2026-03 NHL export had mostly zero actuals (Shots On Goal Over hit 0.00%)."
            notes.append(note)
    print(f"[{sport}] features", flush=True)
    feat = attach_features(base, sport, boxes_idx) if len(base) else base
    if len(feat):
        feat = attach_rest(feat, boxes_idx)
        print(f"[{sport}] team context + lines", flush=True)
        feat = attach_team_context(feat, sport, boxes)
        feat = attach_spreads(feat, sport)
        feat = attach_line_moves(feat, sport)
        feat["line_moved"] = (pd.to_numeric(feat["line_move"], errors="coerce").abs() > 0).fillna(False).astype(int)
        if sport == "SOCCER":
            feat = attach_soccer_period_league(feat, boxes)
            notes.append(
                "period is Full / 1H / 2H from the PrizePicks board id (SOCCER1H → 1H). "
                "league is the board family (EPL, MLS, UCL, …). When the board is the club "
                "aggregate SOCCER, league is the ESPN competition label from the box. "
                "Half-game rows stay separate from full-game rows in every test."
            )
    notes.append("line_move is first-to-last pre-tip line on one projection_id. Unmatched ids stay null.")
    notes.append("opp_stat_def_rank is day-as-of L10 of this stat allowed (1 = stingiest). opp_def_rank is the scoring stat.")
    notes.append("team_power is L10 score for minus L10 score allowed. It is not a market power rating.")
    notes.append("Spread/total come from game_lines_history when that sport is in the file. Home-relative spread.")
    out_pq = REPO / "data" / "training" / f"master_graded_{sport}_{asof}.parquet"
    out_md = REPO / "data" / "training" / f"master_graded_{sport}_{asof}_README.md"
    out_pq.parent.mkdir(parents=True, exist_ok=True)
    feat.to_parquet(out_pq, index=False)
    write_readme(out_md, sport, feat, notes)
    print(f"WROTE {out_pq} rows={len(feat):,}", flush=True)
    print(f"WROTE {out_md}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sport", required=True)
    ap.add_argument("--asof", default=date.today().isoformat())
    args = ap.parse_args()
    build(args.sport, str(args.asof)[:10])


if __name__ == "__main__":
    main()
