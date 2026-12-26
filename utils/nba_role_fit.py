"""Frozen NBA role-fit membership from the 2026-10-29 spec.

Rank is the player's place on that stat among the team's 10+ mpg rotation,
using games strictly before the game date. Stamped role_fit columns are ignored.
"""
from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd

import utils.nba_minutes_role as minutes_role
from utils.nba_minutes_role import _norm_name, _norm_team
from utils.prop_norm import canon_prop
from utils.role_context import is_listed_point_guard

ROLE_RULE_UNDER = "rotation_rank_gt_3"
ROLE_RANK_MIN = 4
PROP_STAT = {"assists": "ast", "rebounds": "reb", "points": "pts"}
STAT_LABEL = {"ast": "Assists", "reb": "Rebounds", "pts": "Points"}

_RANK_CACHE: dict[tuple[str, str], tuple[dict, dict]] = {}


def _game_day(game_date: str) -> date | None:
    try:
        return date.fromisoformat(str(game_date)[:10])
    except ValueError:
        return None


def warm_ranks(teams: list[str], game_date: str) -> tuple[dict, dict]:
    """Rank every team on the slate in one pass. Cached per game date."""
    game_day = _game_day(game_date)
    day_key = "" if game_day is None else game_day.isoformat()
    cached = _RANK_CACHE.get(("*", day_key))
    if cached is not None:
        return cached
    if game_day is None:
        return {}, {}
    want = sorted({_norm_team(t) for t in teams if _norm_team(t)})
    ranks, team_ns = _ranks_before_many(want, game_day)
    _RANK_CACHE[("*", day_key)] = (ranks, team_ns)
    return ranks, team_ns


def _ranks_before_many(teams: list[str], game_day: date) -> tuple[dict, dict]:
    """Rank with boxes strictly before the game date.

    The frozen ranker reads the live box frame. A past slate against today's
    frame would let later games set team identity. Hide those later rows.
    """
    orig = minutes_role.load_nba_box_frame

    def _prior(require_fresh: bool = True):
        df = orig(require_fresh=False)
        if df.empty:
            return df
        gd = pd.to_datetime(df["game_date"], errors="coerce").dt.date
        return df[gd < game_day].copy()

    minutes_role.load_nba_box_frame = _prior  # type: ignore[assignment]
    try:
        return minutes_role.full_rotation_stat_ranks(teams, as_of=game_day)
    finally:
        minutes_role.load_nba_box_frame = orig


def rotation_ranks(team: str, game_date: str) -> tuple[dict, dict]:
    game_day = _game_day(game_date)
    day_key = "" if game_day is None else game_day.isoformat()
    cached = _RANK_CACHE.get(("*", day_key))
    if cached is not None:
        return cached
    return warm_ranks([team], game_date)


def role_fit_under(row: dict[str, Any], *, game_date: str | None = None) -> dict[str, Any]:
    """UNDER membership: rank >= 4. Listed PG is out on Assists."""
    prop = canon_prop("NBA", row.get("prop") or row.get("prop_type"))
    stat = PROP_STAT.get(prop, "")
    gd = str(game_date or row.get("game_date") or "")[:10]
    team = _norm_team(row.get("team"))
    player = _norm_name(row.get("player"))
    tags = {
        "role_rule": ROLE_RULE_UNDER,
        "role_stat": stat,
        "role_rank": None,
        "role_team_n": None,
        "role_as_of": gd,
        "role_games_before": gd,
        "aligned": False,
        "why": "",
    }
    if not stat:
        tags["why"] = "prop_not_listed"
        return tags
    if prop == "assists" and is_listed_point_guard(row):
        tags["why"] = "listed_pg_primary"
        return tags
    ranks, team_ns = rotation_ranks(team, gd)
    label = STAT_LABEL[stat]
    rank = ranks.get((team, label, player))
    team_n = team_ns.get((team, label))
    tags["role_rank"] = None if rank is None else int(rank)
    tags["role_team_n"] = None if team_n is None else int(team_n)
    if rank is None:
        tags["why"] = "role_rank_unknown"
        return tags
    if int(rank) < ROLE_RANK_MIN:
        tags["why"] = "role_rank_top3"
        return tags
    tags["aligned"] = True
    return tags
