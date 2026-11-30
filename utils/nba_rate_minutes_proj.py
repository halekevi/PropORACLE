"""Observe-only NBA projection: shrunk per-minute rate × projected minutes.

Does not replace step7 ``projection`` (L5/L10/season blend) used for ticket edge.
Adds ``proj_mu`` / ``proj_minutes`` / ``proj_mu_rate`` for board display and
as the preferred base for matchup adjustment.

Minutes preference (first hit wins):
  slate_minutes → minutes_mean_L10 → min_last5_avg → min_per_game →
  projector’s own L5/L10 minute blend
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from utils.nba_player_projection import (
    DEFAULT_DB,
    NbaBoxIndex,
    _stat_col,
    project_from_index,
)

OBSERVE_ONLY = True

RATE_MIN_COLS = (
    "proj_mu",
    "proj_mu_raw",
    "proj_mu_rate",
    "proj_minutes",
    "proj_n",
    "proj_hold",
    "proj_source",
)


def _as_date(raw: object) -> str | None:
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return None
    if isinstance(raw, datetime):
        return raw.date().isoformat()
    if isinstance(raw, date):
        return raw.isoformat()
    s = str(raw).strip()[:10]
    if len(s) == 10 and s[4] == "-" and s[7] == "-":
        return s
    return None


def _row_date(row: pd.Series) -> str | None:
    for key in (
        "game_date",
        "Game Date",
        "step8_game_date",
        "file_date",
        "slate_date",
        "as_of",
    ):
        if key in row.index:
            d = _as_date(row.get(key))
            if d:
                return d
    return None


def _board_minutes(row: pd.Series) -> float | None:
    for key in (
        "slate_minutes",
        "minutes_mean_L10",
        "min_last5_avg",
        "min_per_game",
        "Min Last5 Avg",
    ):
        if key not in row.index:
            continue
        try:
            v = float(row.get(key))
        except (TypeError, ValueError):
            continue
        if v == v and v > 0:
            return v
    return None


def _player_name(row: pd.Series) -> str:
    for key in ("player", "Player", "player_name", "pp_player"):
        v = str(row.get(key) or "").strip()
        if v and v.lower() != "nan":
            return v
    return ""


def _espn_id(row: pd.Series) -> str:
    for key in ("espn_athlete_id", "ESPN_ATHLETE_ID", "espn_id", "athlete_id"):
        v = str(row.get(key) or "").strip()
        if v and v.lower() not in {"nan", "none", "null"}:
            return v
    return ""


def attach_rate_minutes_projection(
    df: pd.DataFrame,
    *,
    slate_date: str | date | None = None,
    db_path: str | Path | None = None,
    index: NbaBoxIndex | None = None,
) -> pd.DataFrame:
    """Add proj_mu = shrunk rate × minutes. Leaves ``projection`` alone."""
    out = df.copy()
    for c in RATE_MIN_COLS:
        if c not in out.columns:
            out[c] = np.nan if c != "proj_source" else ""

    if out.empty:
        return out

    default_date = _as_date(slate_date) or date.today().isoformat()
    box = index
    path = Path(db_path) if db_path else DEFAULT_DB
    try:
        if box is None:
            if not path.is_file():
                out.attrs["rate_min_proj_hit"] = 0
                return out
            box = NbaBoxIndex(path)
        if box is None or box.df is None or box.df.empty:
            out.attrs["rate_min_proj_hit"] = 0
            return out
    except Exception as e:
        out.attrs["rate_min_proj_error"] = f"{type(e).__name__}: {e}"
        out.attrs["rate_min_proj_hit"] = 0
        return out

    cache: dict[tuple[str, str, str], Any] = {}
    hit = 0
    for idx, row in out.iterrows():
        prop = row.get("prop_type") or row.get("prop") or row.get("Prop")
        col = _stat_col(prop)
        if not col:
            continue
        before = _row_date(row) or default_date
        player = _player_name(row)
        espn = _espn_id(row)
        if not player and not espn:
            continue
        try:
            line = float(row.get("line")) if pd.notna(row.get("line")) else 0.0
        except (TypeError, ValueError):
            line = 0.0
        ckey = (espn or player.lower(), col, before)
        rec = cache.get(ckey)
        if ckey not in cache:
            try:
                rec = project_from_index(
                    box,
                    espn_id=espn,
                    player=player,
                    prop=prop,
                    line=line,
                    before_date=before,
                    position_hint=str(row.get("pos") or row.get("position") or ""),
                    base_rate_n=999.0,
                )
            except Exception:
                rec = None
            cache[ckey] = rec
        if rec is None:
            continue

        rate = float(rec.mu_rate) if rec.mu_rate == rec.mu_rate else float("nan")
        mins_own = float(rec.proj_minutes) if rec.proj_minutes == rec.proj_minutes else float("nan")
        mins_board = _board_minutes(row)
        mins = mins_board if mins_board is not None else mins_own
        if rate == rate and mins == mins and mins > 0:
            mu = rate * mins
            source = "rate_x_slate_min" if mins_board is not None else "rate_x_own_min"
        else:
            mu = float(rec.mu_shrunk)
            source = "proj_mu_shrunk"
        if mu != mu:
            continue

        out.at[idx, "proj_mu"] = round(mu, 4)
        out.at[idx, "proj_mu_raw"] = round(float(rec.mu_raw), 4) if rec.mu_raw == rec.mu_raw else np.nan
        out.at[idx, "proj_mu_rate"] = round(rate, 5) if rate == rate else np.nan
        out.at[idx, "proj_minutes"] = round(float(mins), 2) if mins == mins else np.nan
        out.at[idx, "proj_n"] = float(rec.n)
        out.at[idx, "proj_hold"] = 1.0 if rec.hold else 0.0
        out.at[idx, "proj_source"] = source
        hit += 1

    out.attrs["rate_min_proj_hit"] = hit
    return out
