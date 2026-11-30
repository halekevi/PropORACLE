"""Observe-only matchup adjustment on top of NBA base projection.

Base projection stays untouched for ticket math. This layer multiplies by a
capped factor from:

1. Prop-specific opponent defense tier (``stat_def_tier``), else coarse ``def_tier``
2. Own offense tier / off rating rank (``stat_off_tier`` / ``team_off_tier``)
3. Player proficiency nudge when ``team_top3_rank`` ≤ 3 for that prop category
4. Blended pace (team + opp) vs a 100-poss league anchor
5. Optional tiny own-usage nudge when usage_pct is available

Not a keep gate. Promote only after graded MAE / signed-edge holdout clears.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

OBSERVE_ONLY = True
LEAGUE_PACE = 100.0
# Keep the first pass small — residual study showed Elite ~−2 pts on scoring,
# but opp-def gates failed as-of holdout when used as hard filters.
TIER_MULT = {
    "elite": 0.96,
    "hard": 0.96,
    "above avg": 0.98,
    "above": 0.98,
    "hard_mid": 0.98,
    "avg": 1.00,
    "mid": 1.00,
    "neutral": 1.00,
    "below avg": 1.02,
    "below": 1.02,
    "easy_mid": 1.02,
    "weak": 1.04,
    "easy": 1.04,
}
# Own offense: Elite offense → slightly higher volume/scoring projection.
OFF_TIER_MULT = {
    "elite": 1.03,
    "above avg": 1.015,
    "above": 1.015,
    "avg": 1.00,
    "mid": 1.00,
    "neutral": 1.00,
    "below avg": 0.985,
    "below": 0.985,
    "weak": 0.97,
}
PROFICIENCY_NUDGE = 0.015  # +1.5% when player is top-3 on team for prop category
PACE_PER_POINT = 0.0025  # ±0.25% per pace point vs 100
PACE_CAP = 0.03
USAGE_CAP = 0.02
MULT_LO = 0.90
MULT_HI = 1.10

# Frozen additive offsets from graded NBA retrain holdout (2026-11-29):
# mean(actual − proj) by stat_def_tier, shrunk n/(n+100), capped ±4.
# Applied at half strength on top of the multiplicative tier+pace factor.
FROZEN_TIER_RESID = {
    "elite": -2.29,
    "above avg": -1.005,
    "avg": -0.817,
    "below avg": -0.112,
    "weak": 0.0,
}
RESID_STRENGTH = 0.5

MATCHUP_PROJ_COLS = (
    "proj_matchup_mult",
    "proj_matchup_tier",
    "proj_matchup_off_tier",
    "proj_matchup_pace",
    "projection_with_matchup",
    "proj_matchup_observe",
)

# Full-strength matchup: scoring / volume that tracks opponent allowed rates.
_SCORING = frozenset(
    {
        "points",
        "pts",
        "pts+rebs+asts",
        "pra",
        "pts+rebs",
        "pr",
        "pts+asts",
        "pa",
        "rebs+asts",
        "ra",
        "rebounds",
        "reb",
        "assists",
        "ast",
        "3-pt made",
        "3pt made",
        "threes",
        "fg made",
        "fgm",
        "fg attempted",
        "fga",
        "two pointers made",
        "two pointers attempted",
        "fg2m",
        "fg2a",
        "free throws made",
        "free throws attempted",
        "ftm",
        "fta",
        "fantasy score",
        "fantasy",
    }
)


def _norm_tier(raw: object) -> str:
    s = str(raw or "").strip().lower()
    if not s or s in {"nan", "none", "null", "unknown", ""}:
        return ""
    return s


def _prop_key(raw: object) -> str:
    return str(raw or "").strip().lower()


def prop_takes_full_matchup(prop: object) -> bool:
    p = _prop_key(prop)
    if p in _SCORING:
        return True
    compact = p.replace(" ", "").replace("_", "").replace("-", "").replace("+", "")
    aliases = {
        "ptsrebsasts",
        "pointsreboundsassists",
        "ptsrebs",
        "ptsasts",
        "rebsasts",
        "3ptmade",
        "threepointsmade",
        "fieldgoalsattempted",
        "fieldgoalsmade",
        "fantasyscore",
    }
    return compact in aliases


def _tier_from_row(row: dict[str, Any] | pd.Series) -> str:
    for key in ("stat_def_tier", "positional_matchup_tier", "def_tier", "DEF_TIER", "def_tier_norm"):
        t = _norm_tier(row.get(key) if hasattr(row, "get") else row[key] if key in row else None)
        if t:
            # positional_matchup_tier uses soft/hard/neutral labels sometimes
            if t in {"soft", "favorable"}:
                return "weak"
            if t in {"tough", "unfavorable"}:
                return "elite"
            return t
    return ""


def _off_tier_from_row(row: dict[str, Any] | pd.Series) -> str:
    """Own-team offense tier (prop category when present, else team off)."""
    for key in (
        "stat_off_tier",
        "team_off_tier",
        "own_off_tier",
        "off_tier",
        "OFF_TIER",
    ):
        raw = row.get(key) if hasattr(row, "get") else (row[key] if key in row else None)
        t = _norm_tier(raw)
        if t:
            return t
    # Numeric off_rating → coarse bands around league ~112.
    try:
        ortg = float(row.get("off_rating") if hasattr(row, "get") else row["off_rating"])
    except (TypeError, ValueError, KeyError):
        ortg = float("nan")
    if ortg == ortg:
        if ortg >= 118:
            return "elite"
        if ortg >= 114:
            return "above avg"
        if ortg >= 110:
            return "avg"
        if ortg >= 106:
            return "below avg"
        return "weak"
    # Rank 1 = best offense.
    try:
        rank = float(row.get("own_off_rank") if hasattr(row, "get") else row["own_off_rank"])
    except (TypeError, ValueError, KeyError):
        rank = float("nan")
    if rank == rank and rank > 0:
        if rank <= 6:
            return "elite"
        if rank <= 12:
            return "above avg"
        if rank <= 18:
            return "avg"
        if rank <= 24:
            return "below avg"
        return "weak"
    return ""


def _proficiency_nudge(row: dict[str, Any] | pd.Series) -> float:
    """Small lift when player ranks top-3 on team for this prop category."""
    try:
        r = float(row.get("team_top3_rank") if hasattr(row, "get") else row["team_top3_rank"])
    except (TypeError, ValueError, KeyError):
        return 0.0
    if r != r or r <= 0:
        return 0.0
    return PROFICIENCY_NUDGE if r <= 3 else 0.0


def _blended_pace(row: dict[str, Any] | pd.Series) -> float | None:
    def _f(key: str) -> float | None:
        try:
            v = float(row.get(key)) if hasattr(row, "get") else float(row[key])
        except (TypeError, ValueError, KeyError):
            return None
        if v != v or v <= 0:
            return None
        return v

    game = _f("game_pace")
    if game is not None:
        return game
    team = _f("team_pace")
    opp = _f("opp_pace")
    if team is not None and opp is not None:
        return (team + opp) / 2.0
    return team if team is not None else opp


def _usage_nudge(row: dict[str, Any] | pd.Series) -> float:
    try:
        u = float(row.get("usage_pct") if hasattr(row, "get") else row["usage_pct"])
    except (TypeError, ValueError, KeyError):
        return 0.0
    if u != u:
        return 0.0
    if u > 1.5:  # percent scale
        u = u / 100.0
    # League-ish usage ~18%; star ~28%+. Tiny nudge only.
    if u >= 0.28:
        return min(USAGE_CAP, (u - 0.22) * 0.15)
    if u <= 0.12:
        return max(-USAGE_CAP, (u - 0.18) * 0.10)
    return 0.0


def matchup_multiplier(row: dict[str, Any] | pd.Series) -> tuple[float, str, str, float | None]:
    """Return (mult, def_tier, off_tier, blended_pace). Mult=1.0 when unknown / non-scoring."""
    prop = row.get("prop") if hasattr(row, "get") else row.get("prop_type") if hasattr(row, "get") else None
    if prop is None and hasattr(row, "__contains__"):
        prop = row["prop"] if "prop" in row else row["prop_type"] if "prop_type" in row else ""
    full = prop_takes_full_matchup(prop)
    tier = _tier_from_row(row)
    off_tier = _off_tier_from_row(row)
    pace = _blended_pace(row)
    if not full:
        return 1.0, tier or "", off_tier or "", pace

    mult = TIER_MULT.get(tier, 1.0) if tier else 1.0
    if off_tier:
        mult *= OFF_TIER_MULT.get(off_tier, 1.0)
    mult += _proficiency_nudge(row)
    if pace is not None:
        pace_delta = (float(pace) - LEAGUE_PACE) * PACE_PER_POINT
        mult += float(np.clip(pace_delta, -PACE_CAP, PACE_CAP))
    mult += _usage_nudge(row)
    mult = float(np.clip(mult, MULT_LO, MULT_HI))
    return mult, tier, off_tier, pace


def adjust_projection(base_proj: float | None, row: dict[str, Any] | pd.Series) -> dict[str, Any]:
    try:
        base = float(base_proj) if base_proj is not None else float("nan")
    except (TypeError, ValueError):
        base = float("nan")
    mult, tier, off_tier, pace = matchup_multiplier(row)
    if base != base:
        return {
            "proj_matchup_mult": mult,
            "proj_matchup_tier": tier or None,
            "proj_matchup_off_tier": off_tier or None,
            "proj_matchup_pace": round(pace, 2) if pace is not None else None,
            "projection_with_matchup": None,
            "proj_matchup_observe": 1.0,
        }
    adj = base * mult
    prop = ""
    if hasattr(row, "get"):
        prop = row.get("prop") or row.get("prop_type") or ""
    elif "prop" in row:
        prop = row["prop"]
    elif "prop_type" in row:
        prop = row["prop_type"]
    if prop_takes_full_matchup(prop):
        # Half-strength frozen residual — holdout hybrid beat mult-only.
        resid = float(FROZEN_TIER_RESID.get(tier, 0.0)) if tier else 0.0
        resid = float(np.clip(resid, -4.0, 4.0)) * RESID_STRENGTH
        adj = adj + resid
    return {
        "proj_matchup_mult": round(mult, 4),
        "proj_matchup_tier": tier or None,
        "proj_matchup_off_tier": off_tier or None,
        "proj_matchup_pace": round(pace, 2) if pace is not None else None,
        "projection_with_matchup": round(adj, 4),
        "proj_matchup_observe": 1.0,
    }


def _base_proj_for_row(row: pd.Series) -> float | None:
    """Prefer rate×minutes µ when present; else step7 blend projection."""
    for key in ("proj_mu", "projection"):
        if key not in row.index:
            continue
        try:
            v = float(row.get(key))
        except (TypeError, ValueError):
            continue
        if v == v:
            return v
    return None


def attach_matchup_adjusted_projection(df: pd.DataFrame) -> pd.DataFrame:
    """Add observe matchup-adjusted projection columns. Does not overwrite projection."""
    out = df.copy()
    for c in MATCHUP_PROJ_COLS:
        if c not in out.columns:
            out[c] = np.nan
    if out.empty:
        return out

    mults = []
    tiers = []
    off_tiers = []
    paces = []
    adj = []
    for idx, row in out.iterrows():
        rec = adjust_projection(_base_proj_for_row(row), row)
        mults.append(rec["proj_matchup_mult"])
        tiers.append(rec["proj_matchup_tier"])
        off_tiers.append(rec.get("proj_matchup_off_tier"))
        paces.append(rec["proj_matchup_pace"])
        adj.append(rec["projection_with_matchup"])
    out["proj_matchup_mult"] = mults
    out["proj_matchup_tier"] = tiers
    out["proj_matchup_off_tier"] = off_tiers
    out["proj_matchup_pace"] = paces
    out["projection_with_matchup"] = adj
    out["proj_matchup_observe"] = 1.0
    return out


def fit_tier_residual_offsets(
    frame: pd.DataFrame,
    *,
    proj_col: str = "projection",
    actual_col: str = "actual_value",
    tier_col: str = "stat_def_tier",
    min_n: int = 80,
) -> dict[str, float]:
    """Train-only mean (actual − proj) by defense tier for scoring props."""
    work = frame.copy()
    work["_proj"] = pd.to_numeric(work.get(proj_col), errors="coerce")
    work["_act"] = pd.to_numeric(work.get(actual_col), errors="coerce")
    prop = work["prop"] if "prop" in work.columns else work.get("prop_type")
    work = work[work["_proj"].notna() & work["_act"].notna()]
    if prop is not None:
        work = work[prop.map(prop_takes_full_matchup)]
    if work.empty or tier_col not in work.columns:
        return {}
    work["_tier"] = work[tier_col].map(_norm_tier)
    work = work[work["_tier"] != ""]
    work["_resid"] = work["_act"] - work["_proj"]
    out: dict[str, float] = {}
    for tier, g in work.groupby("_tier"):
        if len(g) < min_n:
            continue
        # Shrink toward 0 so thin/noisy cells do not swing hard.
        mean = float(g["_resid"].mean())
        n = float(len(g))
        out[str(tier)] = mean * (n / (n + 100.0))
    return out


def apply_residual_offsets(
    base_proj: float,
    tier: object,
    offsets: dict[str, float],
) -> float:
    t = _norm_tier(tier)
    adj = float(offsets.get(t, 0.0))
    # Cap additive residual apply at ±4 points so one cell cannot dominate.
    adj = float(np.clip(adj, -4.0, 4.0))
    return float(base_proj) + adj
