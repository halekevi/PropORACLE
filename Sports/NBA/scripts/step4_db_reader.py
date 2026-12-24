#!/usr/bin/env python3
"""
step4_db_reader.py — PropOracle shared DB stat lookup module

Used by all 4 sport step4 scripts. Replaces all live ESPN/NHL API calls
with indexed SQLite reads from data/cache/proporacle_ref.db.

Key functions:
    open_db(db_path)                     → sqlite3.Connection
    get_vals_nba(con, espn_id, prop, n)  → List[float]
    get_vals_cbb(con, espn_id, prop, n)  → List[float]
    get_vals_nhl(con, player, prop, n)   → List[float]
    get_vals_soccer(con, espn_id, prop, n) → List[float]
    attach_stats(slate_df, sport, con, id_col, prop_col, line_col, n)
        → slate_df with stat columns filled in

Output columns added by attach_stats() — identical schema across all sports:
    stat_g1 .. stat_gN
    stat_last5_avg, stat_last10_avg, stat_season_avg
    last5_over, last5_under, last5_push, last5_hit_rate
    line_hit_rate_over_ou_5,  line_hit_rate_under_ou_5
    line_hit_rate_over_ou_10, line_hit_rate_under_ou_10
    stat_status   (OK | NO_ID | NO_DATA | INSUFFICIENT_GAMES)

NBA/CBB also adds:
    min_last5_avg

Soccer also adds:
    avg_minutes, avg_passes
"""

from __future__ import annotations

import os
import sqlite3
import sys
from datetime import datetime
from pathlib import Path
from typing import List, Optional

import numpy as np
import pandas as pd

_REPO_ROOT = Path(__file__).resolve().parents[3]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
from utils.dnp_zero_void import is_dnp_zero_actual
from utils.player_name_utils import normalize_player_name
from utils.proporacle_ref_db import connect_ref_db, log_ref_db, resolve_ref_db
from utils.stat_attach_guard import decide_attach


def _period_player_key(name: str) -> str:
    """ASCII-fold slate names so accented PP labels hit ASCII period-DB players."""
    return normalize_player_name(str(name or "")).strip().lower()

# ── Default DB path ────────────────────────────────────────────────────────────
_HERE = Path(__file__).resolve().parent
DB_PATH = resolve_ref_db(allow_missing=True)
MIN_SAMPLE_FOR_TICKET = 4
PERIOD_OVERRIDES_PATH = _HERE.parent / "data" / "reference" / "period_actual_overrides.csv"
_PERIOD_OVERRIDES_CACHE: dict[tuple[str, str, str], List[float]] | None = None
PERIOD_OVERRIDE_MAX_AGE_DAYS = 14


# Sports/NBA cache holds nba1q only; ATTACH it so period tables still resolve.
NBA1Q_DB_PATH = _HERE.parent / "data" / "cache" / "proporacle_ref_nba1q.db"
REPO_DB_PATH = DB_PATH


def open_db(db_path: Optional[Path] = None) -> sqlite3.Connection:
    """Open the canonical ref DB (busy-timeout + retry). ATTACH nba1q sibling."""
    path = Path(db_path) if db_path else resolve_ref_db()
    candidates = [p for p in (path, DB_PATH, NBA1Q_DB_PATH) if p.exists()]
    if not candidates:
        raise FileNotFoundError(
            f"PropOracle reference DB not found at {path}\n"
            f"Run: py scripts/build_boxscore_ref.py --backfill --days 30 --db {path}"
        )
    primary = candidates[0]
    log_ref_db(primary, extra="source=step4")
    con = connect_ref_db(primary)
    con.row_factory = sqlite3.Row
    seen = {primary.resolve()}
    for i, extra in enumerate(candidates[1:]):
        try:
            rp = extra.resolve()
        except OSError:
            continue
        if rp in seen:
            continue
        seen.add(rp)
        try:
            con.execute(f"ATTACH DATABASE ? AS ref{i}", (str(extra),))
        except sqlite3.Error:
            pass
    return con


def _norm_key_text(s: str) -> str:
    return str(s or "").strip().lower()


def _load_period_overrides() -> dict[tuple[str, str, str], List[float]]:
    """
    Optional manual correction file for period-history values.
    CSV schema:
      sport,player,prop_norm,vals,as_of[,notes]
    where vals is newest-first pipe list (e.g. "20|16|17|27|9").
    Rows without as_of, or older than PERIOD_OVERRIDE_MAX_AGE_DAYS, are ignored:
    an override is a card snapshot and goes stale as soon as the player plays again.
    """
    global _PERIOD_OVERRIDES_CACHE
    if _PERIOD_OVERRIDES_CACHE is not None:
        return _PERIOD_OVERRIDES_CACHE

    out: dict[tuple[str, str, str], List[float]] = {}
    if not PERIOD_OVERRIDES_PATH.exists():
        _PERIOD_OVERRIDES_CACHE = out
        return out

    try:
        df = pd.read_csv(PERIOD_OVERRIDES_PATH, dtype=str, encoding="utf-8-sig").fillna("")
    except Exception:
        _PERIOD_OVERRIDES_CACHE = out
        return out

    required = {"sport", "player", "prop_norm", "vals"}
    if not required.issubset(set(df.columns)):
        _PERIOD_OVERRIDES_CACHE = out
        return out

    today = datetime.now().date()
    for _, r in df.iterrows():
        sport = _norm_key_text(r.get("sport", ""))
        player = _norm_key_text(r.get("player", ""))
        prop = _norm_key_text(r.get("prop_norm", ""))
        vals_raw = str(r.get("vals", "")).strip()
        if not (sport and player and prop and vals_raw):
            continue
        try:
            as_of = datetime.strptime(str(r.get("as_of", "")).strip()[:10], "%Y-%m-%d").date()
        except ValueError:
            continue
        if (today - as_of).days > PERIOD_OVERRIDE_MAX_AGE_DAYS:
            continue
        vals: List[float] = []
        for tok in vals_raw.split("|"):
            tok = tok.strip()
            if not tok:
                continue
            try:
                vals.append(float(tok))
            except Exception:
                continue
        if vals:
            out[(sport, player, prop)] = vals

    _PERIOD_OVERRIDES_CACHE = out
    return out


def _period_override_vals(sport: str, player_name: str, prop_norm: str, n: int) -> List[float]:
    key = (_norm_key_text(sport), _norm_key_text(player_name), _norm_key_text(prop_norm))
    vals = _load_period_overrides().get(key) or []
    return vals[: int(n)] if vals else []


# ── NBA / CBB prop → DB column mapping ────────────────────────────────────────
# Maps prop_norm strings (lowercase) to one or more DB column expressions.
# Combos use SQL arithmetic directly.
_NBA_PROP_MAP = {
    # Simple stats
    "points":                  "pts",
    "pts":                     "pts",
    "rebounds":                "reb",
    "reb":                     "reb",
    "assists":                 "ast",
    "ast":                     "ast",
    "steals":                  "stl",
    "stl":                     "stl",
    "blocks":                  "blk",
    "blk":                     "blk",
    "turnovers":               "tov",
    "tov":                     "tov",
    "to":                      "tov",
    "fg made":                 "fgm",
    "fgm":                     "fgm",
    "fg attempted":            "fga",
    "fga":                     "fga",
    "3-pt made":               "fg3m",
    "3ptmade":                 "fg3m",
    "3pt made":                "fg3m",
    "fg3m":                    "fg3m",
    "3pm":                     "fg3m",
    "3-pt attempted":          "fg3a",
    "3ptattempted":            "fg3a",
    "3pt attempted":           "fg3a",
    "fg3a":                    "fg3a",
    "3pa":                     "fg3a",
    "two pointers made":       "fg2m",
    "twopointersmade":         "fg2m",
    "fg2m":                    "fg2m",
    "2pm":                     "fg2m",
    "two pointers attempted":  "fg2a",
    "twopointersattempted":    "fg2a",
    "fg2a":                    "fg2a",
    "2pa":                     "fg2a",
    "free throws made":        "ftm",
    "freethrowsmade":          "ftm",
    "ftm":                     "ftm",
    "free throws attempted":   "fta",
    "freethrowsattempted":     "fta",
    "fta":                     "fta",
    "offensive rebounds":      "oreb",
    "offensiverebounds":       "oreb",
    "oreb":                    "oreb",
    "defensive rebounds":      "dreb",
    "defensiverebounds":       "dreb",
    "dreb":                    "dreb",
    "personal fouls":          "pf",
    "personalfouls":           "pf",
    "pf":                      "pf",
    "fantasy score":           "fantasy_score",
    "fantasy_score":           "fantasy_score",
    "fantasy":                 "fantasy_score",   # norm_prop maps "Fantasy Score" → "fantasy"
    # Combos
    "pts+rebs+asts":           "pts + reb + ast",
    "pra":                     "pts + reb + ast",
    "pts+rebs":                "pts + reb",
    "pr":                      "pts + reb",
    "pts+asts":                "pts + ast",
    "pa":                      "pts + ast",
    "rebs+asts":               "reb + ast",
    "ra":                      "reb + ast",
    "blks+stls":               "blk + stl",
    "stocks":                  "blk + stl",
    "bs":                      "blk + stl",
    "minutes":                 "minutes",
    "min":                     "minutes",
}

# ── NHL prop → DB column ───────────────────────────────────────────────────────
_NHL_PROP_MAP = {
    "shots on goal":           "shots_on_goal",
    "shots_on_goal":           "shots_on_goal",
    "sog":                     "shots_on_goal",
    "shots on goal (combo)":   "shots_on_goal",
    "goals":                   "goals",
    "assists":                 "assists",
    "points":                  "points",
    "hits":                    "hits",
    "blocked shots":           "blocked_shots",
    "blocked_shots":           "blocked_shots",
    "pim":                     "pim",
    "plus/minus":              "plus_minus",
    "plus_minus":              "plus_minus",
    "power play points":       "pp_points",
    "pp_points":               "pp_points",
    "faceoffs won":            "faceoffs_won",
    "faceoffs_won":            "faceoffs_won",
    "time on ice":             "toi",
    "toi":                     "toi",
    "goalie saves":            "shots_on_goal",   # GK: shots_on_goal = saves in NHL context
    "saves":                   "shots_on_goal",
    "goals allowed":           "goals",           # for opposing team context — rare
    "goals_allowed":           "goals",
    "fantasy score":           "goals * 8 + assists * 5 + shots_on_goal * 1.5 + hits * 1.3 + blocked_shots * 1.3",
    "fantasy_score":           "goals * 8 + assists * 5 + shots_on_goal * 1.5 + hits * 1.3 + blocked_shots * 1.3",
}

# ── Soccer prop → DB column ────────────────────────────────────────────────────
# ESPN soccer boxscores provide: sh, sog, g, a, fc, yc reliably (100% fill).
# sv (saves) is 10% — goalkeepers only.
# pa (passes), kp (key passes), tk (tackles) are 0% — ESPN does not provide them.
# Props that ESPN does not supply are intentionally excluded so they get
# UNSUPPORTED_PROP status rather than NO_DATA, making the void reason accurate.
_SOCCER_PROP_MAP = {
    # Reliably available from ESPN (100% fill)
    "shots on target":         "sog",
    "shots_on_target":         "sog",
    "sog":                     "sog",
    "sot":                     "sog",
    "shots on target (combo)": "sog",
    "shots":                   "sh",
    "sh":                      "sh",
    "shots (combo)":           "sh",
    "goals":                   "g",
    "g":                       "g",
    "assists":                 "a",
    "a":                       "a",
    "fouls":                   "fc",
    "fc":                      "fc",
    "yellow cards":            "yc",
    "yc":                      "yc",
    "goal+assist":             "g + a",
    "goal_assist":             "g + a",
    "goals allowed":           "g",    # used for GK — goals scored against their team
    "goals allowed (combo)":   "g",
    "goals allowed in first 30 minutes": "g",
    # Goalkeeper only (10% fill — only valid for sv > 0 rows)
    "goalkeeper saves":        "sv",
    "goalie saves":            "sv",
    "goalie saves (combo)":    "sv",
    "saves":                   "sv",
    "sv":                      "sv",
    # Minutes
    "minutes":                 "minutes_played",
    "minutes played":          "minutes_played",
    # NOT SUPPORTED — ESPN does not provide these stats in boxscores.
    # Intentionally omitted so they receive UNSUPPORTED_PROP status:
    # "passes", "passes attempted", "pa", "kp", "key passes",
    # "tackles", "tk", "shots assisted", "attempted dribbles", "clearances",
    # "crosses", "passes attempted (combo)"
}


# Canon key (from prop_key) → SQL box column. Spellings live in utils.prop_norm.
_CANON_TO_NBA_BOX = {
    "points": "pts",
    "rebounds": "reb",
    "assists": "ast",
    "steals": "stl",
    "blocks": "blk",
    "turnovers": "tov",
    "fgm": "fgm",
    "fga": "fga",
    "threes": "fg3m",
    "threes_att": "fg3a",
    "fg2m": "fg2m",
    "fg2a": "fg2a",
    "ftm": "ftm",
    "fta": "fta",
    "oreb": "oreb",
    "dreb": "dreb",
    "pf": "pf",
    "dunks": "dunks",
    "fantasy": "fantasy_score",
    "pra": "pts + reb + ast",
    "pts+reb": "pts + reb",
    "pts+ast": "pts + ast",
    "reb+ast": "reb + ast",
    "stocks": "blk + stl",
    "minutes": "minutes",
}


def _resolve_prop(prop_norm: str, sport: str) -> Optional[str]:
    """Return the SQL column expression for a prop_norm, or None if unknown."""
    p = str(prop_norm or "").lower().strip()
    # Strip trailing (combo) marker
    p = p.replace("(combo)", "").strip()
    sport_u = str(sport or "").strip().lower()
    try:
        from utils.prop_norm import prop_key

        key = prop_key(p, sport_u.upper())
    except Exception:
        key = None
    if sport_u in ("nba", "cbb"):
        if key and key in _CANON_TO_NBA_BOX:
            return _CANON_TO_NBA_BOX[key]
        return _NBA_PROP_MAP.get(p)
    if sport_u == "nhl":
        return _NHL_PROP_MAP.get(p)
    if sport_u == "soccer":
        return _SOCCER_PROP_MAP.get(p)
    return None


# ── Core DB query ──────────────────────────────────────────────────────────────
_PT_COL = {
    "soccer": "minutes_played",
    "nba": "minutes",
    "cbb": "minutes",
    "nhl": "toi",
}


def _query_vals(con: sqlite3.Connection, table: str, where_clause: str,
                stat_expr: str, params: tuple, n: int,
                max_game_date: str = "",
                *, card_window: bool = False,
                regular_season_only: bool = False) -> List[float]:
    """Most-recent non-null values. DNP-zero (minutes/TOI==0) is voided, not an Under hit.

    card_window: keep regular + playoffs, drop preseason (PP card L5).
    regular_season_only: legacy — prefer card_window (playoffs stay).
    """
    from datetime import date as _date

    from utils.step4_asof import game_date_before_slate_sql

    ceil_sql, ceil_params = game_date_before_slate_sql(max_game_date)
    pt = _PT_COL.get(table)
    filter_windows = card_window or regular_season_only
    extra = max(n * 8, n) if filter_windows else max(n * 3, n)
    pt_sel = pt if pt else "NULL"
    sql = f"""
        SELECT game_date, {stat_expr} AS val, {pt_sel} AS pt
        FROM {table}
        WHERE {where_clause}
          AND {stat_expr} IS NOT NULL
          {ceil_sql}
        ORDER BY game_date DESC
        LIMIT {extra}
    """
    try:
        rows = con.execute(sql, tuple(params) + tuple(ceil_params)).fetchall()
    except Exception:
        return []

    if card_window:
        allow = {"regular", "playoffs"}
    elif regular_season_only:
        allow = {"regular"}
    else:
        allow = None

    classify_game = None
    if allow is not None:
        try:
            from utils.nba_minutes_role import classify_game as _cg

            classify_game = _cg
        except Exception:
            allow = None

    out: List[float] = []
    for r in rows:
        gd, raw_val, pt_v = r[0], r[1], r[2] if len(r) > 2 else None
        if raw_val is None:
            continue
        try:
            val = float(raw_val)
        except (TypeError, ValueError):
            continue
        if allow is not None and classify_game is not None:
            try:
                d = _date.fromisoformat(str(gd)[:10])
            except ValueError:
                continue
            if classify_game(d) not in allow:
                continue
        if is_dnp_zero_actual(val, {"minutes": pt_v, "toi": pt_v}):
            continue
        out.append(val)
        if len(out) >= n:
            break
    return out


def get_vals_nba(con: sqlite3.Connection, espn_id: str,
                  prop_norm: str, n: int = 10, player_name: str = "",
                  max_game_date: str = "",
                  *, card_window: bool = False,
                  regular_season_only: bool = False) -> List[float]:
    expr = _resolve_prop(prop_norm, "nba")
    if not expr:
        return []
    vals = _query_vals(
        con, "nba",
        "ESPN_ATHLETE_ID = ?", expr, (str(espn_id),), n,
        max_game_date=max_game_date,
        card_window=card_window,
        regular_season_only=regular_season_only,
    )
    if not vals and player_name:
        norm = player_name.strip().lower()
        vals = _query_vals(
            con, "nba",
            "lower(player) = ?", expr, (norm,), n,
            max_game_date=max_game_date,
            card_window=card_window,
            regular_season_only=regular_season_only,
        )
    return vals


def _norm_nba1q_prop(prop_norm: str) -> str:
    """
    Normalize slate prop labels to nba1q table prop_type values.
    """
    p = str(prop_norm or "").lower().strip().replace("(combo)", "").strip()
    mapping = {
        "points": "points",
        "pts": "points",
        "rebounds": "rebounds",
        "reb": "rebounds",
        "assists": "assists",
        "ast": "assists",
        "steals": "steals",
        "stl": "steals",
        "blocks": "blocked shots",
        "blk": "blocked shots",
        "turnovers": "turnovers",
        "tov": "turnovers",
        "to": "turnovers",
        "fgm": "fg made",
        "fg made": "fg made",
        "fga": "fg attempted",
        "fg attempted": "fg attempted",
        "fg3m": "3-pt made",
        "3pm": "3-pt made",
        "3-pt made": "3-pt made",
        "3pt made": "3-pt made",
        "fg3a": "3-pt attempted",
        "3pa": "3-pt attempted",
        "3-pt attempted": "3-pt attempted",
        "3pt attempted": "3-pt attempted",
        "fg2m": "two pointers made",
        "twopointersmade": "two pointers made",
        "two pointers made": "two pointers made",
        "fg2a": "two pointers attempted",
        "twopointersattempted": "two pointers attempted",
        "two pointers attempted": "two pointers attempted",
        "ftm": "free throws made",
        "free throws made": "free throws made",
        "fta": "free throws attempted",
        "free throws attempted": "free throws attempted",
        "pra": "pts+rebs+asts",
        "pts+reb+ast": "pts+rebs+asts",
        "pts+rebs+asts": "pts+rebs+asts",
        "pr": "pts+rebs",
        "pts+reb": "pts+rebs",
        "pts+rebs": "pts+rebs",
        "pa": "pts+asts",
        "pts+ast": "pts+asts",
        "pts+asts": "pts+asts",
        "ra": "rebs+asts",
        "reb+ast": "rebs+asts",
        "rebs+asts": "rebs+asts",
        "blks+stls": "blks+stls",
        "bs": "blks+stls",
        "fantasy": "fantasy score",
        "fantasy score": "fantasy score",
    }
    return mapping.get(p, p)


_NBA1Q_TABLE_CACHE: dict[int, str] = {}
# Period history does not depend on the posted line. Goblin / Standard / Demon
# rows for the same player and prop reuse one lookup for the step4 process.
_PERIOD_VALS_CACHE: dict[tuple, List[float]] = {}


def _period_cache_get(key: tuple) -> Optional[List[float]]:
    hit = _PERIOD_VALS_CACHE.get(key)
    if hit is None:
        return None
    return list(hit)


def _period_cache_put(key: tuple, vals: List[float]) -> List[float]:
    _PERIOD_VALS_CACHE[key] = list(vals)
    return list(vals)


def _espn_id_is_numeric(espn_id: str) -> bool:
    text = str(espn_id or "").strip()
    return bool(text) and text.isdigit()


def _nba1q_table(con: sqlite3.Connection) -> str:
    """Qualified name of the freshest nba1q table among main + ATTACHed DBs.

    The repo ref DB carries a frozen nba1q copy; the nightly period sync writes
    proporacle_ref_nba1q.db. An unqualified `nba1q` resolves to main (stale).
    """
    key = id(con)
    if key in _NBA1Q_TABLE_CACHE:
        return _NBA1Q_TABLE_CACHE[key]
    best, best_max = "nba1q", ""
    try:
        schemas = [r[1] for r in con.execute("PRAGMA database_list").fetchall()]
    except sqlite3.Error:
        schemas = ["main"]
    for schema in schemas:
        try:
            has = con.execute(
                f"SELECT 1 FROM {schema}.sqlite_master WHERE type='table' AND name='nba1q'"
            ).fetchone()
            if not has:
                continue
            mx = con.execute(f"SELECT MAX(game_date) FROM {schema}.nba1q").fetchone()[0] or ""
        except sqlite3.Error:
            continue
        if str(mx) > best_max:
            best, best_max = f"{schema}.nba1q", str(mx)
    _NBA1Q_TABLE_CACHE[key] = best
    return best


PERIOD_MAX_LAG_DAYS = int(os.environ.get("PROPORACLE_NBA_PERIOD_MAX_LAG_DAYS", "3"))


class StalePeriodHistory(RuntimeError):
    pass


def assert_period_history_fresh(con: sqlite3.Connection, sport: str) -> str:
    """Fail NBA1Q/NBA1H step4 when period history lags the full-game box DB.

    A stale period table silently turns L5 into last season's games, so a
    missing board is the safer outcome. Off-days do not trip this because the
    full-game box stalls on the same days.
    """
    table = _nba1q_table(con)
    try:
        period_max = str(con.execute(f"SELECT MAX(game_date) FROM {table}").fetchone()[0] or "")
    except sqlite3.Error:
        period_max = ""
    try:
        box_max = str(con.execute("SELECT MAX(game_date) FROM nba").fetchone()[0] or "")
    except sqlite3.Error:
        box_max = ""
    print(f"  [{sport.upper()} period] table={table} max={period_max or '-'} nba_box_max={box_max or '-'}")
    if not box_max:
        return table
    if not period_max:
        raise StalePeriodHistory(f"{sport.upper()}: no period history in {table}")
    lag = (datetime.strptime(box_max[:10], "%Y-%m-%d") - datetime.strptime(period_max[:10], "%Y-%m-%d")).days
    if lag > PERIOD_MAX_LAG_DAYS:
        raise StalePeriodHistory(
            f"{sport.upper()}: period history {table} ends {period_max}, {lag}d behind full-game box "
            f"({box_max}); run scripts/fetch_nba_period_actuals.py + build_nba1q_history_db.py "
            f"(limit PROPORACLE_NBA_PERIOD_MAX_LAG_DAYS={PERIOD_MAX_LAG_DAYS})"
        )
    return table


def get_vals_nba_period(
    con: sqlite3.Connection,
    espn_id: str,
    prop_norm: str,
    n: int = 10,
    player_name: str = "",
    segment: str = "1Q",
    max_game_date: str = "",
) -> List[float]:
    """
    Period-scoped history lookup from nba1q table by segment (1Q/1H).
    Requires at least MIN_SAMPLE_FOR_TICKET rows to be considered usable.
    """
    from utils.step4_asof import game_date_before_slate_sql
    ceil_sql, ceil_params = game_date_before_slate_sql(max_game_date)
    prop_key = _norm_nba1q_prop(prop_norm)
    if not prop_key:
        return []
    table = _nba1q_table(con)
    seg = str(segment).strip().upper()
    name_key = _period_player_key(player_name) if player_name else ""
    id_key = str(espn_id or "").strip()
    # The period table stores a lowercase player name in espn_player_id.
    # A numeric ESPN id never matches, and the old query scanned the table to learn that.
    lookup_key = name_key or ("" if _espn_id_is_numeric(id_key) else id_key.lower())
    cache_key = (table, lookup_key, prop_key, seg, int(n), str(max_game_date or ""))
    cached = _period_cache_get(cache_key)
    if cached is not None:
        return cached
    if not lookup_key:
        return _period_cache_put(cache_key, [])
    try:
        rows = con.execute(
            f"""
            SELECT actual
            FROM {table}
            WHERE espn_player_id = ?
              AND prop_type = ?
              AND segment = ?
              AND actual IS NOT NULL
              {ceil_sql}
            ORDER BY game_date DESC
            LIMIT ?
            """,
            (lookup_key, prop_key, seg) + ceil_params + (int(n),),
        ).fetchall()
        vals = [float(r[0]) for r in rows if r[0] is not None]
        return _period_cache_put(cache_key, vals)
    except Exception:
        return []


def get_vals_nba1q(
    con: sqlite3.Connection,
    espn_id: str,
    prop_norm: str,
    n: int = 10,
    player_name: str = "",
    max_game_date: str = "",
) -> List[float]:
    return get_vals_nba_period(
        con,
        espn_id,
        prop_norm,
        n=n,
        player_name=player_name,
        segment="1Q",
        max_game_date=max_game_date,
    )


def get_vals_nba1h(
    con: sqlite3.Connection,
    espn_id: str,
    prop_norm: str,
    n: int = 10,
    player_name: str = "",
    max_game_date: str = "",
) -> List[float]:
    """
    Build 1H history with period-safe precedence:
      1) Explicit segment='1H' rows (authoritative when present)
      2) segment='2Q' rows (many feeds store cumulative through halftime here)
      3) Sum of segment='1Q' + segment='2Q' only when BOTH exist for a game_date

    This avoids double counting when 2Q is already cumulative and prevents
    one-quarter partials from being treated as full first-half history.
    """
    prop_key = _norm_nba1q_prop(prop_norm)
    if not prop_key:
        return []
    try:
        vals: List[float] = []

        # 1) Explicit 1H rows (if available in the DB).
        vals = get_vals_nba_period(
            con,
            espn_id,
            prop_norm,
            n=n,
            player_name=player_name,
            segment="1H",
            max_game_date=max_game_date,
        )

        # 2) Use 2Q rows as first-half cumulative fallback.
        if not vals:
            vals = get_vals_nba_period(
                con,
                espn_id,
                prop_norm,
                n=n,
                player_name=player_name,
                segment="2Q",
                max_game_date=max_game_date,
            )

        # 3) Final fallback: sum 1Q + 2Q, but only when both are present.
        # Same name key as the segment lookup. A numeric ESPN id is not stored.
        if not vals:
            name_key = _period_player_key(player_name) if player_name else ""
            id_key = str(espn_id or "").strip()
            lookup_key = name_key or ("" if _espn_id_is_numeric(id_key) else id_key.lower())
            if lookup_key:
                table = _nba1q_table(con)
                cache_key = (
                    table,
                    lookup_key,
                    prop_key,
                    "1H_SUM",
                    int(n),
                    str(max_game_date or ""),
                )
                cached = _period_cache_get(cache_key)
                if cached is not None:
                    vals = cached
                else:
                    rows = con.execute(
                        f"""
                        SELECT game_date, SUM(actual) AS first_half_actual
                        FROM {table}
                        WHERE espn_player_id = ?
                          AND prop_type = ?
                          AND segment IN ('1Q', '2Q')
                          AND actual IS NOT NULL
                          AND (? = '' OR game_date < ?)
                        GROUP BY game_date
                        HAVING COUNT(DISTINCT segment) >= 2
                        ORDER BY game_date DESC
                        LIMIT ?
                        """,
                        (
                            lookup_key,
                            prop_key,
                            str(max_game_date or ""),
                            str(max_game_date or ""),
                            int(n),
                        ),
                    ).fetchall()
                    vals = _period_cache_put(
                        cache_key,
                        [float(r[1]) for r in rows if r[1] is not None],
                    )

        return vals
    except Exception:
        return []


def get_vals_cbb(con: sqlite3.Connection, espn_id: str,
                  prop_norm: str, n: int = 10,
                  max_game_date: str = "") -> List[float]:
    expr = _resolve_prop(prop_norm, "cbb")
    if not expr:
        return []
    return _query_vals(con, "cbb",
                       "ESPN_ATHLETE_ID = ?", expr, (str(espn_id),), n,
                       max_game_date=max_game_date)


def get_vals_nhl(con: sqlite3.Connection, player: str,
                  prop_norm: str, n: int = 10,
                  max_game_date: str = "") -> List[float]:
    """
    NHL lookup by player name (no ESPN ID in NHL pipeline).
    Exact match first, then case-insensitive fallback.
    """
    expr = _resolve_prop(prop_norm, "nhl")
    if not expr:
        return []
    vals = _query_vals(con, "nhl",
                       "player = ?", expr, (str(player),), n,
                       max_game_date=max_game_date)
    if not vals:
        vals = _query_vals(con, "nhl",
                           "lower(player) = lower(?)", expr, (str(player),), n,
                           max_game_date=max_game_date)
    return vals


def get_vals_soccer(con: sqlite3.Connection, espn_player_id: str,
                     prop_norm: str, n: int = 10,
                     player_name: str = "",
                     max_game_date: str = "") -> List[float]:
    expr = _resolve_prop(prop_norm, "soccer")
    if not expr:
        return []
    # Primary: lookup by ESPN player ID
    vals = _query_vals(con, "soccer",
                       "espn_player_id = ?", expr, (str(espn_player_id),), n,
                       max_game_date=max_game_date)
    # Fallback: name-based lookup for FBref-sourced rows
    if not vals and player_name:
        norm = player_name.strip().lower()
        vals = _query_vals(con, "soccer",
                           "lower(player) = ? AND espn_player_id LIKE 'fbref_%'",
                           expr, (norm,), n,
                           max_game_date=max_game_date)
    return vals


# ── Minutes / passes lookups (soccer context columns) ─────────────────────────
def get_avg_minutes_soccer(con: sqlite3.Connection, espn_player_id: str,
                            n: int = 5, player_name: str = "") -> Optional[float]:
    vals = get_vals_soccer(con, espn_player_id, "minutes", n, player_name=player_name)
    return float(np.mean(vals)) if vals else None


def get_avg_passes_soccer(con: sqlite3.Connection, espn_player_id: str,
                           n: int = 5, player_name: str = "") -> Optional[float]:
    vals = get_vals_soccer(con, espn_player_id, "passes", n, player_name=player_name)
    return float(np.mean(vals)) if vals else None


def get_avg_minutes_nba(con: sqlite3.Connection, espn_id: str,
                         n: int = 5, table: str = "nba",
                         max_game_date: str = "") -> Optional[float]:
    vals = _query_vals(con, table, "ESPN_ATHLETE_ID = ?",
                       "minutes", (str(espn_id),), n,
                       max_game_date=max_game_date)
    return float(np.mean(vals)) if vals else None


# ── Combo player support ───────────────────────────────────────────────────────
def get_vals_combo(get_fn, con, ids: List[str], prop_norm: str, n: int,
                   max_game_date: str = "") -> List[float]:
    """
    Sum stats across multiple players (combo props).
    Aligns by game index (most recent game 1, etc.).
    Returns summed values for games where ALL players have data.
    """
    per_player = []
    for pid in ids:
        vals = get_fn(con, pid, prop_norm, n, max_game_date=max_game_date)
        if not vals:
            return []
        per_player.append(vals)
    min_games = min(len(v) for v in per_player)
    if min_games == 0:
        return []
    return [sum(v[i] for v in per_player) for i in range(min_games)]


# ── Hit rate math ──────────────────────────────────────────────────────────────
def calc_hit_context(vals: List[float], line: float, k: int = 5):
    """
    Returns (over, under, push, hit_rate_all, hit_rate_ou, under_rate_ou)
    for the first k values (most-recent first).
    """
    over = under = push = 0
    for v in vals[:k]:
        if v is None or (isinstance(v, float) and np.isnan(v)):
            continue
        if v > line:
            over += 1
        elif v < line:
            under += 1
        else:
            push += 1
    total_all = over + under + push
    total_ou  = over + under
    hr_all  = (over / total_all) if total_all > 0 else np.nan
    hr_ou   = (over / total_ou)  if total_ou  > 0 else np.nan
    ur_ou   = (under / total_ou) if total_ou  > 0 else np.nan
    return over, under, push, hr_all, hr_ou, ur_ou


def fmt_num(x) -> str:
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return ""
    return f"{float(x):.3f}".rstrip("0").rstrip(".")


# ── Main attach function ───────────────────────────────────────────────────────
def attach_stats(
    slate: pd.DataFrame,
    sport: str,                   # "nba" | "nba1q" | "nba1h" | "cbb" | "nhl" | "soccer"
    con: sqlite3.Connection,
    id_col: str,                  # column with player ID (espn_id or player name for NHL)
    prop_col: str = "prop_norm",
    line_col: str = "line",
    n: int = 10,
    combo_sep: str = "|",
) -> pd.DataFrame:
    """
    Attach stat columns to slate DataFrame from the SQLite reference DB.

    id_col:   for NBA/CBB/Soccer: ESPN athlete ID column
              for NHL: player name column (no ESPN ID in NHL pipeline)
    """
    sport = sport.lower()

    # Determine which get_fn to use
    _get_fns = {
        "nba":    get_vals_nba,
        "nba1q":  get_vals_nba1q,
        "nba1h":  get_vals_nba1h,
        "cbb":    get_vals_cbb,
        "nhl":    get_vals_nhl,
        "soccer": get_vals_soccer,
    }
    get_fn = _get_fns.get(sport)
    if get_fn is None:
        raise ValueError(f"Unknown sport: {sport}. Must be one of: nba, nba1q, nba1h, cbb, nhl, soccer")
    if sport in ("nba1q", "nba1h"):
        assert_period_history_fresh(con, sport)

    # Ensure output columns exist
    stat_cols = [f"stat_g{i}" for i in range(1, n + 1)]
    out_cols = stat_cols + [
        "stat_last5_avg", "stat_last10_avg", "stat_season_avg",
        "last5_over", "last5_under", "last5_push", "last5_hit_rate",
        "line_hit_rate_over_ou_5",  "line_hit_rate_under_ou_5",
        "line_hit_rate_over_ou_10", "line_hit_rate_under_ou_10",
        "stat_status",
    ]
    if sport in ("nba", "nba1q", "nba1h", "cbb"):
        out_cols.append("min_last5_avg")
    if sport == "soccer":
        out_cols += ["avg_minutes", "avg_passes"]
    # L20 hit windows when the lookback is deep enough (full-game NBA/CBB).
    if n >= 20:
        out_cols += [
            "line_hit_rate_over_ou_20",
            "line_hit_rate_under_ou_20",
            "l20_over",
            "l20_under",
            "l20_games_played",
        ]

    for c in out_cols:
        if c not in slate.columns:
            slate[c] = ""

    slate["_line_num"] = pd.to_numeric(slate.get(line_col, ""), errors="coerce")

    status_counts = {"OK": 0, "NO_ID": 0, "NO_DATA": 0,
                     "UNSUPPORTED_PROP": 0, "INSUFFICIENT_GAMES": 0,
                     "MAPPING_FAILURE": 0, "IMPLAUSIBLE_L5": 0}

    for idx, row in slate.iterrows():
        prop     = str(row.get(prop_col, "")).lower().strip()
        raw_id   = str(row.get(id_col,   "")).strip()
        line     = row.get("_line_num", np.nan)
        try:
            line = float(line)
        except Exception:
            line = np.nan

        # Check prop is supported. Period slates (NBA1Q/NBA1H) share NBA prop taxonomy.
        support_sport = "nba" if sport in ("nba1q", "nba1h") else sport
        if not _resolve_prop(prop, support_sport):
            slate.at[idx, "stat_status"] = "UNSUPPORTED_PROP"
            status_counts["UNSUPPORTED_PROP"] += 1
            continue

        # Parse IDs — support combo players (pipe-separated)
        if not raw_id or raw_id in ("nan", ""):
            slate.at[idx, "stat_status"] = "NO_ID"
            status_counts["NO_ID"] += 1
            continue

        is_combo = (combo_sep in raw_id) or (
            str(row.get("is_combo_player", "")).strip().lower() in ("1", "true", "yes")
        )

        from utils.step4_asof import row_l5_cutoff
        cutoff = row_l5_cutoff(row)
        if is_combo:
            ids = [p.strip() for p in raw_id.split(combo_sep) if p.strip()]
            vals = get_vals_combo(get_fn, con, ids, prop, n, max_game_date=cutoff)
        else:
            player_name = str(row.get("player", "")).strip()
            if sport == "nba" and player_name:
                # PP card L5 = RS + playoffs, never preseason.
                vals = get_fn(
                    con, raw_id, prop, n,
                    player_name=player_name,
                    max_game_date=cutoff,
                    card_window=True,
                )
            elif sport in ("nba", "nba1q", "nba1h", "cbb") and player_name:
                vals = get_fn(con, raw_id, prop, n, player_name=player_name, max_game_date=cutoff)
            else:
                vals = get_fn(con, raw_id, prop, n, max_game_date=cutoff)

        # Optional manual correction layer for known period feed mismatches.
        if sport in ("nba1q", "nba1h") and player_name:
            override_vals = _period_override_vals(sport, player_name, prop, n)
            if override_vals:
                vals = override_vals

        if not vals:
            slate.at[idx, "stat_status"] = "NO_DATA"
            status_counts["NO_DATA"] += 1
            continue

        role = str(row.get("pos") or row.get("position_group") or row.get("role") or "")
        kept, attach_status = decide_attach(vals, prop, line, role=role, min_games=2)
        if kept is None or attach_status != "OK":
            slate.at[idx, "stat_status"] = attach_status
            status_counts[attach_status] = status_counts.get(attach_status, 0) + 1
            continue
        vals = kept

        # ── Fill per-game columns ──────────────────────────────────────────
        for i in range(1, n + 1):
            v = vals[i - 1] if (i - 1) < len(vals) else np.nan
            slate.at[idx, f"stat_g{i}"] = fmt_num(v)
        if sport == "nba":
            if "l5_window" not in slate.columns:
                slate["l5_window"] = ""
            slate.at[idx, "l5_window"] = "card_rs_playoffs"

        def avg_k(k):
            s = vals[:k] if len(vals) >= k else vals
            return float(np.mean(s)) if s else np.nan

        slate.at[idx, "stat_last5_avg"]  = fmt_num(avg_k(5))
        slate.at[idx, "stat_last10_avg"] = fmt_num(avg_k(10))
        slate.at[idx, "stat_season_avg"] = fmt_num(float(np.mean(vals)))

        # ── Hit rates ──────────────────────────────────────────────────────
        if not np.isnan(line):
            o5, u5, p5, hr5, hr5_ou, ur5_ou = calc_hit_context(vals, line, k=5)
            slate.at[idx, "last5_over"]               = str(o5)
            slate.at[idx, "last5_under"]              = str(u5)
            slate.at[idx, "last5_push"]               = str(p5)
            slate.at[idx, "last5_hit_rate"]           = fmt_num(hr5)
            slate.at[idx, "line_hit_rate_over_ou_5"]  = fmt_num(hr5_ou)
            slate.at[idx, "line_hit_rate_under_ou_5"] = fmt_num(ur5_ou)
            _, _, _, _, hr10_ou, ur10_ou = calc_hit_context(vals, line, k=10)
            slate.at[idx, "line_hit_rate_over_ou_10"]  = fmt_num(hr10_ou)
            slate.at[idx, "line_hit_rate_under_ou_10"] = fmt_num(ur10_ou)
            if n >= 20:
                o20, u20, _, _, hr20_ou, ur20_ou = calc_hit_context(vals, line, k=20)
                slate.at[idx, "line_hit_rate_over_ou_20"] = fmt_num(hr20_ou)
                slate.at[idx, "line_hit_rate_under_ou_20"] = fmt_num(ur20_ou)
                window_n = min(20, len(vals))
                # Slate is dtype=str (CSV); match last5_over string writes.
                slate.at[idx, "l20_over"] = str(o20)
                slate.at[idx, "l20_under"] = str(u20)
                slate.at[idx, "l20_games_played"] = str(window_n)

        # ── Sport-specific context columns ─────────────────────────────────
        if sport in ("nba", "cbb") and not is_combo:
            min_avg = get_avg_minutes_nba(con, raw_id, n=5, table=sport, max_game_date=cutoff)
            if min_avg is not None:
                slate.at[idx, "min_last5_avg"] = fmt_num(min_avg)

        if sport == "soccer" and not is_combo:
            min_avg  = get_avg_minutes_soccer(con, raw_id, n=5)
            pass_avg = get_avg_passes_soccer(con, raw_id, n=5)
            if min_avg  is not None: slate.at[idx, "avg_minutes"] = fmt_num(min_avg)
            if pass_avg is not None: slate.at[idx, "avg_passes"]  = fmt_num(pass_avg)

        if len(vals) >= 2:
            slate.at[idx, "stat_status"] = "OK"
            status_counts["OK"] += 1

    slate = slate.drop(columns=["_line_num"], errors="ignore")
    return slate, status_counts


# ── DB health check ────────────────────────────────────────────────────────────
def db_summary(con: sqlite3.Connection) -> None:
    print("\n── PropOracle Ref DB Summary ──────────────────────")
    for table in ("nba", "cbb", "nhl", "soccer"):
        try:
            total   = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            dates   = con.execute(f"SELECT MIN(game_date), MAX(game_date) FROM {table}").fetchone()
            players = con.execute(f"SELECT COUNT(DISTINCT player) FROM {table}").fetchone()[0]
            print(f"  {table:8s}  {total:>7,} rows  {players:>5,} players  "
                  f"{dates[0] or '—'} → {dates[1] or '—'}")
        except Exception:
            print(f"  {table:8s}  (not found)")
    print()


