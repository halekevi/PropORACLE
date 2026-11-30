"""Blend possession-share attempt/make projs into observe ``proj_mu``.

Does not touch ticket ``projection``. Prefer share-based µ for FGA/FGM/3s;
for Points, soft-blend FG-implied points (2×2PM + 3×3PM, FT-scaled) into rate×min.
"""
from __future__ import annotations

import re
from typing import Any

import numpy as np
import pandas as pd

OBSERVE_ONLY = True

# FG points ≈ 80% of scoring; scale FG-implied up so Points blend is in range.
_FT_SCALE = 0.80
_POINTS_SHARE_W = 0.30  # weight on possession-implied points vs rate×min

FULL_COLS = (
    "proj_mu_pre_poss",
    "proj_poss_raw",
    "proj_source_full",
)


def _prop_key(raw: object) -> str:
    s = str(raw or "").strip().lower()
    s = s.replace("_", " ").replace("-", " ").replace("+", " ")
    return re.sub(r"\s+", " ", s).strip()


def _poss_value_for_prop(prop: object, row: pd.Series) -> float | None:
    """Map prop → possession-share projected attempts/makes when present."""
    p = _prop_key(prop)
    compact = p.replace(" ", "")

    def _f(col: str) -> float | None:
        if col not in row.index:
            return None
        try:
            v = float(row.get(col))
        except (TypeError, ValueError):
            return None
        return v if v == v else None

    # Attempts / makes
    if p in {"fg attempted", "field goals attempted", "fga"} or compact == "fga":
        return _f("proj_player_fga")
    if p in {"fg made", "field goals made", "fgm"} or compact == "fgm":
        return _f("proj_player_fgm")
    if "two pointer" in p and "attempt" in p or compact in {"fg2a", "2pta"}:
        return _f("proj_player_fg2a")
    if "two pointer" in p and "made" in p or compact in {"fg2m", "2ptm"}:
        return _f("proj_player_fg2m")
    if p in {"3 pt made", "3pt made", "three pointers made", "threes", "fg3m"} or "3 pt made" in p:
        return _f("proj_player_fg3m")
    if p in {"3 pt attempted", "3pt attempted", "three pointers attempted", "fg3a"} or "3 pt attempt" in p:
        return _f("proj_player_fg3a")

    # Points: FG-implied (missing FT → scale)
    if p in {"points", "pts"} or compact == "pts":
        fg2 = _f("proj_player_fg2m")
        fg3 = _f("proj_player_fg3m")
        if fg2 is None and fg3 is None:
            fgm = _f("proj_player_fgm")
            fg3p = _f("proj_player_fg3m")
            if fgm is None:
                return None
            # crude if only FGM: assume ~1/3 threes
            th = fg3p if fg3p is not None else fgm * 0.35
            tw = max(fgm - th, 0.0)
            fg_pts = 2.0 * tw + 3.0 * th
        else:
            fg_pts = 2.0 * (fg2 or 0.0) + 3.0 * (fg3 or 0.0)
        if fg_pts <= 0:
            return None
        return fg_pts / _FT_SCALE

    return None


def _finite(v: object) -> float | None:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if x == x else None


def attach_poss_blend_to_proj_mu(df: pd.DataFrame) -> pd.DataFrame:
    """Overwrite observe ``proj_mu`` when possession-share adds signal."""
    out = df.copy()
    for c in FULL_COLS:
        if c not in out.columns:
            out[c] = np.nan if c != "proj_source_full" else ""
    if out.empty:
        return out
    if "proj_mu" not in out.columns:
        out["proj_mu"] = np.nan

    hit = 0
    for idx, row in out.iterrows():
        prop = row.get("prop_type") or row.get("prop") or row.get("Prop")
        rate = _finite(row.get("proj_mu"))
        poss = _poss_value_for_prop(prop, row)
        out.at[idx, "proj_mu_pre_poss"] = rate if rate is not None else np.nan
        out.at[idx, "proj_poss_raw"] = poss if poss is not None else np.nan
        if poss is None:
            out.at[idx, "proj_source_full"] = "rate_min" if rate is not None else ""
            continue

        p = _prop_key(prop)
        if p in {"points", "pts"}:
            if rate is None:
                mu, src = poss, "poss_points"
            else:
                mu = (1.0 - _POINTS_SHARE_W) * rate + _POINTS_SHARE_W * poss
                src = "rate_poss_blend"
        else:
            # Attempt/make props: possession share is the volume model.
            mu, src = poss, "poss_share"

        out.at[idx, "proj_mu"] = round(float(mu), 4)
        out.at[idx, "proj_source_full"] = src
        hit += 1

    out.attrs["poss_blend_hit"] = hit
    return out
