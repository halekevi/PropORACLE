"""As-of builders for the preregistered Standard matchup test (protocol 1.1).

Defense and player averages use boxes with game_date < D only.
No pace adjustments. Rank cutoffs are fixed across sports.
"""
from __future__ import annotations

import math
import random
import re
import sqlite3
import unicodedata
from collections import defaultdict
from functools import lru_cache
from pathlib import Path
from typing import Any

import pandas as pd

from utils.comparison_tracks import wilson_band
from utils.nba_minutes_role import _norm_team as _nba_norm_team

REPO = Path(__file__).resolve().parents[1]

PROTOCOL_VERSION = "1.2"
WILSON_Z_975 = 2.241402727604948  # two-sided 97.5% normal quantile
NIGHT_BOOT_DRAWS = 5000
NIGHT_BOOT_SEED = 20261030
MIN_PLAYER_GAMES = 4
MIN_DEF_GAMES = {"NBA": 10, "NFL": 4, "CFB": 4}
# Early-season if ranked n_teams < 80% of these full-league sizes
FULL_LEAGUE_TEAMS = {"NBA": 30, "NFL": 32, "CFB": 130}
TOP_N_PLAYERS = 5
TOP_N_DEF = 5
BOTTOM_N_DEF = 5
MIDDLE_N_DEF = 10
BREAK_EVEN = 0.55
TICKET_MIN_N = 100
TICKET_MIN_NIGHTS = 5
OOS_LATEST_FRAC = 0.30

NFL_CACHE = REPO / "Sports" / "NFL" / "data" / "cache" / "nfl_boxscore_cache.csv"
CFB_CACHE = REPO / "Sports" / "CFB" / "data" / "cache" / "cfb_boxscore_cache.csv"

# sport -> prop_key -> (player_stat_col, defense_allowed_key)
# Canonical prop key -> (player_stat_col, defense_allowed_key)
_PASS = ("PASS_YDS", "opp_pass_yds")
_RUSH = ("RUSH_YDS", "opp_rush_yds")

PROP_AXES: dict[str, dict[str, tuple[str, str]]] = {
    "NBA": {"points": ("pts", "opp_pts")},
    "NFL": {
        "passing yards": _PASS,
        "pass yards": _PASS,
        "rushing yards": _RUSH,
        "rush yards": _RUSH,
    },
    "CFB": {
        "passing yards": _PASS,
        "pass yards": _PASS,
        "rushing yards": _RUSH,
        "rush yards": _RUSH,
    },
}

# Collapse aliases to a single report key per sport
PROP_CANON: dict[str, dict[str, str]] = {
    "NBA": {"points": "points"},
    "NFL": {
        "passing yards": "passing yards",
        "pass yards": "passing yards",
        "rushing yards": "rushing yards",
        "rush yards": "rushing yards",
    },
    "CFB": {
        "passing yards": "pass yards",
        "pass yards": "pass yards",
        "rushing yards": "rush yards",
        "rush yards": "rush yards",
    },
}


def _db_path() -> Path | None:
    for p in (
        REPO / "data" / "cache" / "proporacle_ref.db",
        REPO / "Sports" / "NBA" / "data" / "cache" / "proporacle_ref.db",
    ):
        if p.is_file():
            return p
    return None


def norm_player(s: object) -> str:
    t = unicodedata.normalize("NFKD", str(s or "").strip().lower())
    t = "".join(c for c in t if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]", "", t)


def norm_prop(s: object) -> str:
    return str(s or "").strip().lower().replace("_", " ")


def parse_date(raw: object) -> str | None:
    s = str(raw or "").strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    digits = re.sub(r"\D", "", s)
    if len(digits) == 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return None


def season_start_year(sport: str, game_date: str) -> int | None:
    gd = parse_date(game_date)
    if not gd:
        return None
    y, m = int(gd[:4]), int(gd[5:7])
    sport_u = sport.upper()
    if sport_u == "NBA":
        return y if m >= 10 else y - 1
    # NFL / CFB: season labeled by fall year
    return y if m >= 8 else y - 1


def season_open_date(sport: str, start_year: int) -> str:
    if sport.upper() == "NBA":
        return f"{start_year}-10-01"
    return f"{start_year}-08-01"


def wilson_975(hits: int, n: int) -> tuple[float | None, float | None]:
    band = wilson_band(hits, n, z=WILSON_Z_975)
    if not band:
        return None, None
    return float(band[0]), float(band[1])


def night_cluster_band(
    night_rates: list[float],
    *,
    draws: int = NIGHT_BOOT_DRAWS,
    seed: int = NIGHT_BOOT_SEED,
) -> tuple[float | None, float | None]:
    """97.5% bootstrap CI on the mean of per-night hit rates."""
    if not night_rates:
        return None, None
    rng = random.Random(seed)
    n = len(night_rates)
    stats: list[float] = []
    for _ in range(draws):
        sample = [night_rates[rng.randrange(n)] for _ in range(n)]
        stats.append(sum(sample) / n)
    stats.sort()
    lo_i = int(0.0125 * (draws - 1))
    hi_i = int(0.9875 * (draws - 1))
    return stats[lo_i], stats[hi_i]


def middle_rank_window(n_teams: int) -> tuple[int, int] | None:
    """1-indexed inclusive rank window for middle-10; None if n < 20."""
    if n_teams < 20:
        return None
    start = (n_teams - MIDDLE_N_DEF) // 2 + 1
    return start, start + MIDDLE_N_DEF - 1


def band_for_rank(rank: int, n_teams: int) -> str | None:
    """Return 'top5' | 'bottom5' | 'middle10' | None."""
    if rank < 1 or n_teams < 1:
        return None
    if rank <= TOP_N_DEF:
        return "top5"
    if rank > n_teams - BOTTOM_N_DEF:
        return "bottom5"
    mid = middle_rank_window(n_teams)
    if mid and mid[0] <= rank <= mid[1]:
        return "middle10"
    return None


# ---------------------------------------------------------------------------
# Team id maps
# ---------------------------------------------------------------------------


@lru_cache(maxsize=1)
def _nfl_id_to_abbr() -> dict[str, str]:
    from utils.nfl_stat_leaders import team_id_to_abbr

    return {str(k): str(v).upper() for k, v in team_id_to_abbr(REPO).items()}


@lru_cache(maxsize=1)
def _cfb_id_to_abbr() -> dict[str, str]:
    out: dict[str, str] = {}
    path = REPO / "Sports" / "CFB" / "data" / "reference" / "cfb_team_unit_rankings.csv"
    if not path.is_file():
        return out
    df = pd.read_csv(path, usecols=["team_id", "team_abbr"])
    for tid, abbr in zip(df["team_id"], df["team_abbr"]):
        key = str(tid).strip().replace(".0", "")
        ab = str(abbr or "").strip().upper()
        if key and ab:
            out[key] = ab
    return out


def canon_team(sport: str, raw: object) -> str:
    t = str(raw or "").strip().upper()
    if not t or t in {"NAN", "NONE", "NULL"}:
        return ""
    if sport.upper() == "NBA":
        return _nba_norm_team(t)
    if sport.upper() == "NFL":
        from utils.nfl_espn_context import canon_nfl_abbr

        return canon_nfl_abbr(t) or t
    return t


# ---------------------------------------------------------------------------
# Box loaders (player games + team-game allowed)
# ---------------------------------------------------------------------------


@lru_cache(maxsize=1)
def _nba_player_games() -> dict[str, list[tuple[str, float, str]]]:
    """player_norm -> [(game_date, pts, team), ...] sorted."""
    path = _db_path()
    out: dict[str, list[tuple[str, float, str]]] = defaultdict(list)
    if not path:
        return out
    con = sqlite3.connect(str(path))
    try:
        have = {r[1] for r in con.execute("PRAGMA table_info(nba)")}
        sw = "season_window" in have
        q = (
            "SELECT game_date, player, pts, team"
            + (", season_window" if sw else "")
            + " FROM nba WHERE pts IS NOT NULL"
        )
        for row in con.execute(q):
            gd = parse_date(row[0])
            if not gd:
                continue
            if sw and str(row[4] or "").lower() == "preseason":
                continue
            pn = norm_player(row[1])
            if not pn:
                continue
            try:
                pts = float(row[2])
            except (TypeError, ValueError):
                continue
            team = canon_team("NBA", row[3])
            out[pn].append((gd, pts, team))
    finally:
        con.close()
    for pn in out:
        out[pn].sort(key=lambda x: x[0])
    return out


@lru_cache(maxsize=1)
def _nba_team_game_allowed() -> list[tuple[str, str, float]]:
    """[(game_date, team, opp_pts), ...] one row per team-game."""
    path = _db_path()
    if not path:
        return []
    con = sqlite3.connect(str(path))
    try:
        have = {r[1] for r in con.execute("PRAGMA table_info(nba)")}
        sw = "season_window" in have
        q = (
            "SELECT event_id, game_date, team, pts"
            + (", season_window" if sw else "")
            + " FROM nba WHERE team IS NOT NULL AND event_id IS NOT NULL"
        )
        rows = list(con.execute(q))
    finally:
        con.close()
    # sum pts by event/team
    by_ev: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    ev_date: dict[str, str] = {}
    for row in rows:
        eid = str(row[0])
        gd = parse_date(row[1])
        if not gd:
            continue
        if sw and str(row[4] or "").lower() == "preseason":
            continue
        team = canon_team("NBA", row[2])
        if not team:
            continue
        try:
            by_ev[eid][team] += float(row[3] or 0)
        except (TypeError, ValueError):
            continue
        ev_date[eid] = gd
    out: list[tuple[str, str, float]] = []
    for eid, teams in by_ev.items():
        if len(teams) != 2:
            continue
        a, b = list(teams.keys())
        gd = ev_date[eid]
        out.append((gd, a, float(teams[b])))
        out.append((gd, b, float(teams[a])))
    return out


def _football_player_games(
    cache: Path, sport: str, stat_col: str
) -> dict[str, list[tuple[str, float, str]]]:
    out: dict[str, list[tuple[str, float, str]]] = defaultdict(list)
    if not cache.is_file():
        return out
    df = pd.read_csv(cache, encoding="utf-8-sig", low_memory=False)
    id_map = _nfl_id_to_abbr() if sport == "NFL" else _cfb_id_to_abbr()
    for _, row in df.iterrows():
        gd = parse_date(row.get("game_date"))
        if not gd:
            continue
        pn = norm_player(row.get("player_norm") or row.get("player"))
        if not pn:
            continue
        try:
            val = float(row.get(stat_col))
        except (TypeError, ValueError):
            continue
        if val != val:
            continue
        tid = str(row.get("team_id") or "").strip().replace(".0", "")
        team = id_map.get(tid, "")
        if not team and sport == "CFB":
            # some rows already store abbr-like opp; leave blank if unknown
            team = ""
        out[pn].append((gd, val, team))
    for pn in out:
        out[pn].sort(key=lambda x: x[0])
    return out


@lru_cache(maxsize=1)
def _nfl_pass_games() -> dict[str, list[tuple[str, float, str]]]:
    return _football_player_games(NFL_CACHE, "NFL", "PASS_YDS")


@lru_cache(maxsize=1)
def _nfl_rush_games() -> dict[str, list[tuple[str, float, str]]]:
    return _football_player_games(NFL_CACHE, "NFL", "RUSH_YDS")


@lru_cache(maxsize=1)
def _cfb_pass_games() -> dict[str, list[tuple[str, float, str]]]:
    return _football_player_games(CFB_CACHE, "CFB", "PASS_YDS")


@lru_cache(maxsize=1)
def _cfb_rush_games() -> dict[str, list[tuple[str, float, str]]]:
    return _football_player_games(CFB_CACHE, "CFB", "RUSH_YDS")


def _football_team_allowed(
    cache: Path, sport: str, stat_col: str
) -> list[tuple[str, str, float]]:
    """[(game_date, team_abbr, opp_stat_allowed), ...]."""
    if not cache.is_file():
        return []
    df = pd.read_csv(cache, encoding="utf-8-sig", low_memory=False)
    id_map = _nfl_id_to_abbr() if sport == "NFL" else _cfb_id_to_abbr()
    df = df.copy()
    df["_gd"] = df["game_date"].map(parse_date)
    df["_tid"] = df["team_id"].astype(str).str.replace(r"\.0$", "", regex=True)
    df["_team"] = df["_tid"].map(id_map)
    df["_stat"] = pd.to_numeric(df[stat_col], errors="coerce").fillna(0.0)
    df = df[df["_gd"].notna() & df["_team"].notna() & (df["_team"].astype(str).str.len() > 0)]
    team_game = (
        df.groupby(["event_id", "_gd", "_team"], as_index=False)["_stat"]
        .sum()
        .rename(columns={"_gd": "game_date", "_team": "team", "_stat": "stat"})
    )
    out: list[tuple[str, str, float]] = []
    for _eid, grp in team_game.groupby("event_id"):
        if len(grp) != 2:
            continue
        a = grp.iloc[0]
        b = grp.iloc[1]
        out.append((str(a["game_date"]), str(a["team"]), float(b["stat"])))
        out.append((str(b["game_date"]), str(b["team"]), float(a["stat"])))
    return out


@lru_cache(maxsize=1)
def _nfl_pass_allowed() -> list[tuple[str, str, float]]:
    return _football_team_allowed(NFL_CACHE, "NFL", "PASS_YDS")


@lru_cache(maxsize=1)
def _nfl_rush_allowed() -> list[tuple[str, str, float]]:
    return _football_team_allowed(NFL_CACHE, "NFL", "RUSH_YDS")


@lru_cache(maxsize=1)
def _cfb_pass_allowed() -> list[tuple[str, str, float]]:
    return _football_team_allowed(CFB_CACHE, "CFB", "PASS_YDS")


@lru_cache(maxsize=1)
def _cfb_rush_allowed() -> list[tuple[str, str, float]]:
    return _football_team_allowed(CFB_CACHE, "CFB", "RUSH_YDS")


def player_games(
    sport: str, prop: str
) -> dict[str, list[tuple[str, float, str]]]:
    sport_u = sport.upper()
    prop_k = norm_prop(prop)
    axis = PROP_AXES.get(sport_u, {}).get(prop_k)
    if not axis:
        return {}
    if sport_u == "NBA":
        return _nba_player_games()
    if sport_u == "NFL":
        return _nfl_pass_games() if axis[0] == "PASS_YDS" else _nfl_rush_games()
    if sport_u == "CFB":
        return _cfb_pass_games() if axis[0] == "PASS_YDS" else _cfb_rush_games()
    return {}


def team_allowed_rows(sport: str, prop: str) -> list[tuple[str, str, float]]:
    sport_u = sport.upper()
    prop_k = norm_prop(prop)
    axis = PROP_AXES.get(sport_u, {}).get(prop_k)
    if not axis:
        return []
    if sport_u == "NBA":
        return _nba_team_game_allowed()
    if sport_u == "NFL":
        return _nfl_pass_allowed() if "pass" in axis[1] else _nfl_rush_allowed()
    if sport_u == "CFB":
        return _cfb_pass_allowed() if "pass" in axis[1] else _cfb_rush_allowed()
    return []


def asof_player_avg(
    sport: str,
    prop: str,
    player: str,
    game_date: str,
) -> tuple[float | None, int, int, bool]:
    """Return (avg, n_used, season_n, padded) before game_date.

    Prefer current-season boxes. If fewer than MIN_PLAYER_GAMES, pad with older
    boxes still before D. None avg if total prior < MIN_PLAYER_GAMES.
    """
    gd = parse_date(game_date)
    if not gd:
        return None, 0, 0, False
    sy = season_start_year(sport, gd)
    if sy is None:
        return None, 0, 0, False
    open_d = season_open_date(sport, sy)
    pn = norm_player(player)
    prior = [(d, v) for d, v, _t in player_games(sport, prop).get(pn, []) if d < gd]
    season_vals = [v for d, v in prior if d >= open_d]
    season_n = len(season_vals)
    if season_n >= MIN_PLAYER_GAMES:
        vals = season_vals
        padded = False
    else:
        vals = [v for _d, v in prior]
        padded = True
    n = len(vals)
    if n < MIN_PLAYER_GAMES:
        return None, n, season_n, padded
    return sum(vals) / n, n, season_n, padded


def asof_ln_hits(
    sport: str,
    prop: str,
    player: str,
    game_date: str,
    line: float,
    side: str,
    *,
    n: int,
) -> int | None:
    """Directional clears in last n boxes before game_date; None if <n games."""
    if n <= 0:
        return None
    gd = parse_date(game_date)
    if not gd:
        return None
    pn = norm_player(player)
    prior = [(d, v) for d, v, _t in player_games(sport, prop).get(pn, []) if d < gd]
    if len(prior) < n:
        return None
    window = prior[-n:]
    side_u = side.upper()
    hits = 0
    for _d, v in window:
        if side_u == "OVER" and v > line:
            hits += 1
        elif side_u == "UNDER" and v < line:
            hits += 1
    return hits


def asof_l5_hits(
    sport: str,
    prop: str,
    player: str,
    game_date: str,
    line: float,
    side: str,
) -> int | None:
    return asof_ln_hits(sport, prop, player, game_date, line, side, n=5)


def asof_l10_hits(
    sport: str,
    prop: str,
    player: str,
    game_date: str,
    line: float,
    side: str,
) -> int | None:
    return asof_ln_hits(sport, prop, player, game_date, line, side, n=10)


def min_def_games(sport: str) -> int:
    return int(MIN_DEF_GAMES.get(sport.upper(), 4))


def is_early_def_night(sport: str, n_teams_ranked: int) -> bool:
    full = FULL_LEAGUE_TEAMS.get(sport.upper(), 30)
    return n_teams_ranked < int(0.8 * full)


def asof_defense_ranks(
    sport: str, prop: str, game_date: str
) -> dict[str, Any]:
    """Team abbr -> {allowed_pg, rank, n_teams, band} as-of game_date < D."""
    gd = parse_date(game_date)
    empty: dict[str, Any] = {
        "n_teams": 0,
        "teams": {},
        "min_def_games": min_def_games(sport),
        "early_season": True,
    }
    if not gd:
        return empty
    need = min_def_games(sport)
    buckets: dict[str, list[float]] = defaultdict(list)
    for d, team, allowed in team_allowed_rows(sport, prop):
        if d < gd:
            buckets[canon_team(sport, team)].append(float(allowed))
    rows: list[tuple[str, float, int]] = []
    for team, vals in buckets.items():
        if not team or len(vals) < need:
            continue
        rows.append((team, sum(vals) / len(vals), len(vals)))
    if not rows:
        return empty
    rows.sort(key=lambda x: (x[1], x[0]))
    n_teams = len(rows)
    teams: dict[str, dict[str, Any]] = {}
    for i, (team, avg, ng) in enumerate(rows, start=1):
        teams[team] = {
            "allowed_pg": round(avg, 4),
            "rank": i,
            "games": ng,
            "band": band_for_rank(i, n_teams),
        }
    return {
        "n_teams": n_teams,
        "teams": teams,
        "middle_window": middle_rank_window(n_teams),
        "min_def_games": need,
        "early_season": is_early_def_night(sport, n_teams),
    }


def coverage_block(legs: list[dict[str, Any]]) -> dict[str, Any]:
    nights = {str(r.get("game_date") or "")[:10] for r in legs if r.get("game_date")}
    player_nights = {
        (
            str(r.get("game_date") or "")[:10],
            str(r.get("sport") or ""),
            str(r.get("prop") or ""),
            str(r.get("player_norm") or ""),
        )
        for r in legs
    }
    return {
        "nights": len(nights),
        "player_nights": len(player_nights),
        "legs": len(legs),
    }


def summarize_cell(legs: list[dict[str, Any]]) -> dict[str, Any]:
    hits = sum(1 for r in legs if r.get("hit") == 1)
    n = len(legs)
    lo, hi = wilson_975(hits, n)
    by_night: dict[str, list[int]] = defaultdict(list)
    for r in legs:
        by_night[str(r.get("game_date") or "")[:10]].append(int(r.get("hit") or 0))
    night_rates = [
        sum(v) / len(v) for d, v in sorted(by_night.items()) if d and v
    ]
    nlo, nhi = night_cluster_band(night_rates)
    nights = len(night_rates)
    rate = (hits / n) if n else None
    cov = coverage_block(legs)
    return {
        **cov,
        "hits": hits,
        "misses": n - hits,
        "hit_rate": None if rate is None else round(rate, 4),
        "wilson_975_lo": None if lo is None else round(lo, 4),
        "wilson_975_hi": None if hi is None else round(hi, 4),
        "night_cluster_975_lo": None if nlo is None else round(nlo, 4),
        "night_cluster_975_hi": None if nhi is None else round(nhi, 4),
        "n": n,
    }


def night_paired_delta(
    test_legs: list[dict[str, Any]],
    ctrl_legs: list[dict[str, Any]],
) -> dict[str, Any]:
    """Night-paired (test − control) rates with 97.5% night bootstrap.

    Lift only if delta_lo > 0.
    """
    t_by: dict[str, list[int]] = defaultdict(list)
    c_by: dict[str, list[int]] = defaultdict(list)
    for r in test_legs:
        d = str(r.get("game_date") or "")[:10]
        if d:
            t_by[d].append(int(r.get("hit") or 0))
    for r in ctrl_legs:
        d = str(r.get("game_date") or "")[:10]
        if d:
            c_by[d].append(int(r.get("hit") or 0))
    paired = sorted(set(t_by) & set(c_by))
    night_deltas = [
        (sum(t_by[d]) / len(t_by[d])) - (sum(c_by[d]) / len(c_by[d])) for d in paired
    ]
    t_hits = sum(1 for r in test_legs if r.get("hit") == 1)
    c_hits = sum(1 for r in ctrl_legs if r.get("hit") == 1)
    t_n = len(test_legs)
    c_n = len(ctrl_legs)
    pooled = None
    if t_n and c_n:
        pooled = (t_hits / t_n) - (c_hits / c_n)
    dlo, dhi = night_cluster_band(night_deltas) if night_deltas else (None, None)
    lift = bool(dlo is not None and dlo > 0)
    return {
        "test_n": t_n,
        "control_n": c_n,
        "test_rate": None if not t_n else round(t_hits / t_n, 4),
        "control_rate": None if not c_n else round(c_hits / c_n, 4),
        "delta_pooled": None if pooled is None else round(pooled, 4),
        "paired_nights": len(paired),
        "delta_night_mean": (
            None
            if not night_deltas
            else round(sum(night_deltas) / len(night_deltas), 4)
        ),
        "delta_975_lo": None if dlo is None else round(dlo, 4),
        "delta_975_hi": None if dhi is None else round(dhi, 4),
        "lift": lift,
    }


def interesting_cell(cell: dict[str, Any], delta: dict[str, Any] | None) -> bool:
    n = int(cell.get("n") or 0)
    nights = int(cell.get("nights") or 0)
    lo = cell.get("wilson_975_lo")
    nlo = cell.get("night_cluster_975_lo")
    rate_ok = (lo is not None and lo > BREAK_EVEN) or (
        nlo is not None and nlo > BREAK_EVEN
    )
    delta_ok = bool(delta and delta.get("lift"))
    return bool(n >= TICKET_MIN_N and nights >= TICKET_MIN_NIGHTS and rate_ok and delta_ok)


def protocol_header() -> dict[str, Any]:
    return {
        "protocol_version": PROTOCOL_VERSION,
        "wilson_z": WILSON_Z_975,
        "wilson_confidence": 0.975,
        "night_bootstrap_draws": NIGHT_BOOT_DRAWS,
        "night_bootstrap_seed": NIGHT_BOOT_SEED,
        "min_player_games": MIN_PLAYER_GAMES,
        "min_def_games": dict(MIN_DEF_GAMES),
        "full_league_teams": dict(FULL_LEAGUE_TEAMS),
        "top_n_players": TOP_N_PLAYERS,
        "top_n_def": TOP_N_DEF,
        "bottom_n_def": BOTTOM_N_DEF,
        "middle_n_def": MIDDLE_N_DEF,
        "break_even": BREAK_EVEN,
        "ticket_min_n": TICKET_MIN_N,
        "ticket_min_nights": TICKET_MIN_NIGHTS,
        "oos_latest_frac": OOS_LATEST_FRAC,
        "sports_props": {
            sport: sorted(set(PROP_CANON[sport].values())) for sport in PROP_AXES
        },
        "primary": "pooled_all_props_per_gate_side",
        "secondary": "per_sport_per_prop",
        "co_primary_gates": ["ungated", "l5ge4", "l10ge8"],
        "descriptive_gates": ["l5eq5"],
        "ticket_wiring": False,
        "lift_requires_delta_lo_gt_0": True,
        "v1_1_verdict": "inconclusive_not_clean_zero",
    }
