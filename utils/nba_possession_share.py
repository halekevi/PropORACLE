"""Observe-only NBA possession share.

For each player with enough regular-season or playoff boxes before the slate:

- Team last 10 games: possessions, FGA, 2PA, 3PA
- Player share of those team attempts on the games he played in that window
- Tonight's team volume = blended pace × attempt per possession
- Projected attempts, and makes from the player's own FG% on that window

Preseason is excluded. The slate date and anything after it are excluded.
These columns are not a ticket gate. Graded-main, Goblin-70, and keep files
must not read them until a graded cell says otherwise.

Possessions use the Oliver estimate already used for NBA pace:
FGA + 0.44×FTA − OREB + TOV.
"""

from __future__ import annotations

import bisect
from dataclasses import dataclass
from datetime import date

import numpy as np
import pandas as pd

from utils.nba_minutes_role import _norm_name, _norm_team, _parse_date, classify_game

OBSERVE_ONLY = True
WINDOW_N = 10
MIN_GAMES = 5

OBSERVE_COLUMNS: tuple[str, ...] = (
    "poss_n",
    "poss_team_n",
    "poss_team_poss",
    "poss_team_fga",
    "poss_team_fg2a",
    "poss_team_fg3a",
    "poss_fga_per_poss",
    "poss_fga_share",
    "poss_fg2a_share",
    "poss_fg3a_share",
    "poss_pace",
    "poss_proj_fga",
    "poss_proj_fg2a",
    "poss_proj_fg3a",
    "poss_proj_fgm",
    "poss_proj_fg2m",
    "poss_proj_fg3m",
    "poss_observe",
)

_PLAYED = frozenset({"regular", "playoffs", "playoff"})


def _blank() -> dict[str, float | None]:
    return {c: None for c in OBSERVE_COLUMNS}


def _r(val: float | None, places: int) -> float | None:
    if val is None:
        return None
    return round(float(val), places)


def _num_series(df: pd.DataFrame, col: str) -> pd.Series:
    if col not in df.columns:
        return pd.Series(np.nan, index=df.index, dtype=float)
    return pd.to_numeric(df[col], errors="coerce")


def _first_col(df: pd.DataFrame, names: tuple[str, ...]) -> str | None:
    for name in names:
        if name in df.columns:
            return name
    return None


def _pace_value(val: object) -> float | None:
    try:
        x = float(val)
    except (TypeError, ValueError):
        return None
    if x != x or x <= 0:
        return None
    return x


@dataclass(frozen=True)
class _TeamGame:
    d: date
    poss: float
    fga: float
    fg2a: float
    fg3a: float


@dataclass(frozen=True)
class _PlayerGame:
    d: date
    fga: float
    fg2a: float
    fg3a: float
    fgm: float
    fg2m: float
    fg3m: float


class _ShareIndex:
    def __init__(self) -> None:
        self.teams: dict[str, list[_TeamGame]] = {}
        self.team_dates: dict[str, list[date]] = {}
        self.players: dict[tuple[str, str], list[_PlayerGame]] = {}
        self.player_dates: dict[tuple[str, str], list[date]] = {}

    def project(
        self,
        name: str,
        team: str,
        as_of: date | None,
        pace: float | None,
    ) -> dict[str, float | None]:
        out = _blank()
        if not name or not team or as_of is None:
            return out
        tgames = self.teams.get(team) or []
        tdates = self.team_dates.get(team) or []
        end = bisect.bisect_left(tdates, as_of)
        window = tgames[max(0, end - WINDOW_N) : end]
        if len(window) < MIN_GAMES:
            return out
        by_date = {g.d: g for g in window}
        pkey = (name, team)
        pgames = self.players.get(pkey) or []
        pdates = self.player_dates.get(pkey) or []
        pend = bisect.bisect_left(pdates, as_of)
        chosen = [g for g in pgames[:pend] if g.d in by_date]
        if len(chosen) < MIN_GAMES:
            return out

        def _share(player_sum: float, team_sum: float) -> float | None:
            if team_sum <= 0:
                return None
            return player_sum / team_sum

        pfga = sum(g.fga for g in chosen)
        p2 = sum(g.fg2a for g in chosen)
        p3 = sum(g.fg3a for g in chosen)
        pfgm = sum(g.fgm for g in chosen)
        p2m = sum(g.fg2m for g in chosen)
        p3m = sum(g.fg3m for g in chosen)
        tfga = sum(by_date[g.d].fga for g in chosen)
        t2 = sum(by_date[g.d].fg2a for g in chosen)
        t3 = sum(by_date[g.d].fg3a for g in chosen)
        fga_share = _share(pfga, tfga)
        fg2_share = _share(p2, t2)
        fg3_share = _share(p3, t3)

        n_team = len(window)
        team_poss = sum(g.poss for g in window)
        team_fga = sum(g.fga for g in window)
        team_fg2a = sum(g.fg2a for g in window)
        team_fg3a = sum(g.fg3a for g in window)
        fga_per = (team_fga / team_poss) if team_poss > 0 else None
        fg2_per = (team_fg2a / team_poss) if team_poss > 0 else None
        fg3_per = (team_fg3a / team_poss) if team_poss > 0 else None

        proj_fga = proj_fg2a = proj_fg3a = None
        proj_fgm = proj_fg2m = proj_fg3m = None
        used_pace = pace if pace is not None and fga_per is not None else None
        if used_pace is not None:
            if fga_share is not None and fga_per is not None:
                proj_fga = fga_share * used_pace * fga_per
            if fg2_share is not None and fg2_per is not None:
                proj_fg2a = fg2_share * used_pace * fg2_per
            if fg3_share is not None and fg3_per is not None:
                proj_fg3a = fg3_share * used_pace * fg3_per
            if proj_fga is not None and pfga > 0:
                proj_fgm = proj_fga * (pfgm / pfga)
            if proj_fg2a is not None and p2 > 0:
                proj_fg2m = proj_fg2a * (p2m / p2)
            if proj_fg3a is not None and p3 > 0:
                proj_fg3m = proj_fg3a * (p3m / p3)

        out.update(
            {
                "poss_n": float(len(chosen)),
                "poss_team_n": float(n_team),
                "poss_team_poss": _r(team_poss / n_team, 2),
                "poss_team_fga": _r(team_fga / n_team, 2),
                "poss_team_fg2a": _r(team_fg2a / n_team, 2),
                "poss_team_fg3a": _r(team_fg3a / n_team, 2),
                "poss_fga_per_poss": _r(fga_per, 4),
                "poss_fga_share": _r(fga_share, 4),
                "poss_fg2a_share": _r(fg2_share, 4),
                "poss_fg3a_share": _r(fg3_share, 4),
                "poss_pace": _r(used_pace, 2),
                "poss_proj_fga": _r(proj_fga, 2),
                "poss_proj_fg2a": _r(proj_fg2a, 2),
                "poss_proj_fg3a": _r(proj_fg3a, 2),
                "poss_proj_fgm": _r(proj_fgm, 2),
                "poss_proj_fg2m": _r(proj_fg2m, 2),
                "poss_proj_fg3m": _r(proj_fg3m, 2),
                "poss_observe": 1.0 if fga_share is not None else None,
            }
        )
        return out


def _preseason_mask(df: pd.DataFrame) -> pd.Series:
    known = pd.Series(False, index=df.index)
    pre = pd.Series(False, index=df.index)
    for col in ("window", "season_window"):
        if col not in df.columns:
            continue
        raw = df[col].astype(str).str.strip().str.lower()
        raw = raw.mask(raw.isin({"", "nan", "none", "null"}))
        pre = pre | raw.eq("preseason")
        known = known | raw.isin(_PLAYED | {"preseason"})
    dates = df["game_day"] if "game_day" in df.columns else df.get("_date")
    unknown = ~known
    if bool(unknown.any()):
        classified = {
            d: classify_game(d) == "preseason"
            for d in {d for d in dates[unknown] if isinstance(d, date)}
        }
        pre = pre | dates.map(lambda d: bool(classified.get(d, False)))
    return pre.fillna(False)


def _prepare(boxes: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    cols = [
        c
        for c in (
            "game_date",
            "player",
            "team",
            "minutes",
            "fga",
            "fg2a",
            "fg3a",
            "fgm",
            "fg2m",
            "fg3m",
            "fta",
            "oreb",
            "tov",
            "window",
            "season_window",
        )
        if c in boxes.columns
    ]
    work = boxes.loc[:, cols].copy()
    work["game_day"] = work["game_date"].map(_parse_date) if "game_date" in work.columns else None
    work = work[work["game_day"].notna()]
    if work.empty:
        return work, work
    work["name_key"] = work["player"].map(_norm_name) if "player" in work.columns else ""
    work["team_key"] = work["team"].map(_norm_team) if "team" in work.columns else ""
    work = work[(work["name_key"] != "") & (work["team_key"] != "")]
    work = work[~_preseason_mask(work)]
    if "minutes" in work.columns:
        mins = pd.to_numeric(work["minutes"], errors="coerce").fillna(0)
        work = work[mins > 0]
    if work.empty:
        return work, work

    fga = _num_series(work, "fga").fillna(0.0)
    fg3a = _num_series(work, "fg3a").fillna(0.0)
    fgm = _num_series(work, "fgm").fillna(0.0)
    fg3m = _num_series(work, "fg3m").fillna(0.0)
    if "fg2a" in work.columns:
        fg2a = _num_series(work, "fg2a")
        fg2a = fg2a.fillna((fga - fg3a).clip(lower=0))
    else:
        fg2a = (fga - fg3a).clip(lower=0)
    if "fg2m" in work.columns:
        fg2m = _num_series(work, "fg2m")
        fg2m = fg2m.fillna((fgm - fg3m).clip(lower=0))
    else:
        fg2m = (fgm - fg3m).clip(lower=0)
    fta = _num_series(work, "fta").fillna(0.0)
    oreb = _num_series(work, "oreb").fillna(0.0)
    tov = _num_series(work, "tov").fillna(0.0)
    work = work.assign(
        fga=fga,
        fg2a=fg2a.clip(lower=0),
        fg3a=fg3a.clip(lower=0),
        fgm=fgm.clip(lower=0),
        fg2m=fg2m.clip(lower=0),
        fg3m=fg3m.clip(lower=0),
        fta=fta.clip(lower=0),
        oreb=oreb,
        tov=tov,
    )
    grouped = work.groupby(["team_key", "game_day"], as_index=False).agg(
        fga=("fga", "sum"),
        fg2a=("fg2a", "sum"),
        fg3a=("fg3a", "sum"),
        fta=("fta", "sum"),
        oreb=("oreb", "sum"),
        tov=("tov", "sum"),
    )
    grouped["poss"] = grouped["fga"] + 0.44 * grouped["fta"] - grouped["oreb"] + grouped["tov"]
    team = grouped[(grouped["poss"] > 1) & (grouped["fga"] > 0)].copy()

    players = work.groupby(["name_key", "team_key", "game_day"], as_index=False).agg(
        fga=("fga", "sum"),
        fg2a=("fg2a", "sum"),
        fg3a=("fg3a", "sum"),
        fgm=("fgm", "sum"),
        fg2m=("fg2m", "sum"),
        fg3m=("fg3m", "sum"),
    )
    return team, players


def _build_index(boxes: pd.DataFrame) -> _ShareIndex:
    index = _ShareIndex()
    if boxes is None or boxes.empty:
        return index
    team, players = _prepare(boxes)
    if team.empty:
        return index
    team = team.sort_values(["team_key", "game_day"])
    for rec in team.itertuples(index=False):
        game_day = _parse_date(rec.game_day)
        if game_day is None:
            continue
        game = _TeamGame(
            d=game_day,
            poss=float(rec.poss),
            fga=float(rec.fga),
            fg2a=float(rec.fg2a),
            fg3a=float(rec.fg3a),
        )
        index.teams.setdefault(rec.team_key, []).append(game)
        index.team_dates.setdefault(rec.team_key, []).append(game_day)
    if players.empty:
        return index
    players = players.sort_values(["name_key", "team_key", "game_day"])
    for rec in players.itertuples(index=False):
        game_day = _parse_date(rec.game_day)
        if game_day is None:
            continue
        game = _PlayerGame(
            d=game_day,
            fga=float(rec.fga),
            fg2a=float(rec.fg2a),
            fg3a=float(rec.fg3a),
            fgm=float(rec.fgm),
            fg2m=float(rec.fg2m),
            fg3m=float(rec.fg3m),
        )
        key = (rec.name_key, rec.team_key)
        index.players.setdefault(key, []).append(game)
        index.player_dates.setdefault(key, []).append(game_day)
    return index


def _row_pace(frame: pd.DataFrame, idx: object, game_col: str | None, team_col: str | None) -> float | None:
    for col in (game_col, team_col):
        if not col:
            continue
        series = pd.to_numeric(frame.loc[idx, col], errors="coerce").dropna()
        if not series.empty:
            pace = _pace_value(series.iloc[0])
            if pace is not None:
                return pace
    return None


def attach_possession_share(board: pd.DataFrame, boxes: pd.DataFrame) -> pd.DataFrame:
    """Add observe-only possession-share columns. Row count is unchanged."""
    out = board.copy()
    for col in OBSERVE_COLUMNS:
        out[col] = np.nan
    if out.empty or boxes is None or boxes.empty:
        return out
    player_col = _first_col(out, ("player", "Player", "player_name"))
    team_col = _first_col(out, ("team", "Team", "team_abbr"))
    date_col = _first_col(out, ("game_date", "Game Date", "slate_date"))
    if not player_col or not team_col or not date_col:
        return out
    index = _build_index(boxes)
    game_pace = _first_col(out, ("game_pace",))
    team_pace = _first_col(out, ("team_pace",))
    cache: dict[tuple[str, str, date | None], dict[str, float | None]] = {}
    grouped = out.groupby([player_col, team_col, date_col], dropna=False).groups
    for key, idx in grouped.items():
        player, team, raw_date = key
        cache_key = (_norm_name(player), _norm_team(team), _parse_date(raw_date))
        if cache_key not in cache:
            cache[cache_key] = index.project(
                cache_key[0],
                cache_key[1],
                cache_key[2],
                _row_pace(out, idx, game_pace, team_pace),
            )
        vals = cache[cache_key]
        for col, val in vals.items():
            out.loc[idx, col] = val
    return out
