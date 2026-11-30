"""As-of own-team offense tiers by prop category (pts/reb/ast) from boxes.

Used for observe Proj when board lacks ``team_off_tier`` / ``off_rating``.
Ranks: 1 = best offense in that category. Buckets → Weak…Elite.
"""
from __future__ import annotations

from datetime import date, datetime

import numpy as np
import pandas as pd

from utils.nba_minutes_role import _norm_team

CAT_COLS = {
    "pts": "pts",
    "reb": "reb",
    "ast": "ast",
}


def _as_date(raw: object) -> str | None:
    if raw is None or (isinstance(raw, float) and pd.isna(raw)):
        return None
    if isinstance(raw, datetime):
        return raw.date().isoformat()
    if isinstance(raw, date):
        return raw.isoformat()
    s = str(raw).strip()[:10]
    return s if len(s) == 10 and s[4] == "-" else None


def _prop_cat(prop: object) -> str:
    p = str(prop or "").strip().lower()
    compact = p.replace(" ", "").replace("_", "").replace("-", "").replace("+", "")
    if any(k in p for k in ("reb",)) and "ast" not in p and "pts" not in p:
        return "reb"
    if "assist" in p or p == "ast":
        return "ast"
    if compact in {"ra", "rebsasts"}:
        return "reb"
    if compact in {"pa", "ptsasts"}:
        return "ast"
    return "pts"


def rank_to_tier(rank: float, n_teams: int = 30) -> str:
    if rank != rank or rank <= 0:
        return ""
    # Quintiles-ish for 30 teams.
    if rank <= 6:
        return "Elite"
    if rank <= 12:
        return "Above Avg"
    if rank <= 18:
        return "Avg"
    if rank <= 24:
        return "Below Avg"
    return "Weak"


def team_offense_ranks_asof(boxes: pd.DataFrame, before: str) -> pd.DataFrame:
    """Return frame with team + rank_pts/reb/ast (1=best) as-of before."""
    if boxes is None or boxes.empty:
        return pd.DataFrame()
    b = boxes.copy()
    b["game_date"] = b["game_date"].astype(str).str[:10]
    b = b.loc[b["game_date"] < str(before)[:10]]
    if b.empty or "team" not in b.columns:
        return pd.DataFrame()
    if "window" in b.columns:
        b = b[b["window"].astype(str).str.lower().ne("preseason")]
    b["team"] = b["team"].map(_norm_team)
    # Per-game team totals then mean.
    gcols = [c for c in ("pts", "reb", "ast") if c in b.columns]
    if not gcols:
        return pd.DataFrame()
    game = b.groupby(["team", "game_date"], as_index=False)[gcols].sum()
    means = game.groupby("team", as_index=False)[gcols].mean()
    for c in gcols:
        means[f"rank_{c}"] = means[c].rank(ascending=False, method="min")
    return means


def attach_offense_tiers_asof(
    df: pd.DataFrame,
    boxes: pd.DataFrame,
    *,
    default_date: str | None = None,
) -> pd.DataFrame:
    """Fill ``stat_off_tier`` / ``team_off_tier`` / ``own_off_rank`` when missing."""
    out = df.copy()
    for c in ("stat_off_tier", "team_off_tier", "own_off_rank"):
        if c not in out.columns:
            out[c] = np.nan if c == "own_off_rank" else ""

    if out.empty or boxes is None or boxes.empty:
        return out

    cache: dict[str, pd.DataFrame] = {}
    hit = 0
    for idx, row in out.iterrows():
        before = None
        for key in ("game_date", "Game Date", "step8_game_date", "file_date"):
            if key in row.index:
                before = _as_date(row.get(key))
                if before:
                    break
        before = before or _as_date(default_date)
        if not before:
            continue
        team = _norm_team(row.get("team") or row.get("Team") or "")
        if not team:
            continue
        if before not in cache:
            cache[before] = team_offense_ranks_asof(boxes, before)
        ranks = cache[before]
        if ranks is None or ranks.empty:
            continue
        sub = ranks.loc[ranks["team"].eq(team)]
        if sub.empty:
            continue
        cat = _prop_cat(row.get("prop") or row.get("prop_type"))
        rcol = f"rank_{cat}" if f"rank_{cat}" in sub.columns else "rank_pts"
        if rcol not in sub.columns:
            continue
        rank = float(sub.iloc[0][rcol])
        tier = rank_to_tier(rank)
        out.at[idx, "own_off_rank"] = rank
        if not str(out.at[idx, "stat_off_tier"] or "").strip():
            out.at[idx, "stat_off_tier"] = tier
        if not str(out.at[idx, "team_off_tier"] or "").strip():
            out.at[idx, "team_off_tier"] = tier
        hit += 1
    out.attrs["offense_asof_hit"] = hit
    return out
