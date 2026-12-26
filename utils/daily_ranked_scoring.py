"""Scoring helpers for daily ranked Standard / Goblin lists."""
from __future__ import annotations

import math
import re
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

REPO = Path(__file__).resolve().parents[1]
MODEL_PATH = REPO / "models" / "nba_standard_logistic.pkl"

PROP_COL = {
    "points": "pts",
    "pts": "pts",
    "rebounds": "reb",
    "reb": "reb",
    "assists": "ast",
    "ast": "ast",
    "steals": "stl",
    "blocks": "blk",
    "blockedshots": "blk",
    "turnovers": "tov",
    "tov": "tov",
    "3ptmade": "fg3m",
    "3-ptmade": "fg3m",
    "threes": "fg3m",
    "3ptattempted": "fg3a",
    "3-ptattempted": "fg3a",
    "fgmade": "fgm",
    "fgattempted": "fga",
    "twopointersmade": "fg2m",
    "2ptmade": "fg2m",
    "twopointersattempted": "fg2a",
    "2ptattempted": "fg2a",
    "freethrowsmade": "ftm",
    "freethrowsattempted": "fta",
    "fta": "fta",
    "offensiverebounds": "oreb",
    "defensiverebounds": "dreb",
    "personalfouls": "pf",
    "pts+rebs+asts": "pra",
    "pts-rebs-asts": "pra",
    "pra": "pra",
    "pts+rebs": "pr",
    "pts+asts": "pa",
    "rebs+asts": "ra",
    "blks+stls": "bs",
    "fantasyscore": "fantasy_score",
}


def norm_prop(p: str) -> str:
    s = str(p or "").strip().lower().replace("(combo)", "").strip()
    s = re.sub(r"[\s_]+", "", s)
    return s.replace("–", "-").replace("—", "-")


def prop_category(prop: str) -> str:
    col = PROP_COL.get(norm_prop(prop), "")
    if col in {"pts", "pra", "pr", "pa", "fantasy_score"}:
        return "scoring"
    if col in {"reb", "oreb", "dreb", "ra"}:
        return "rebounds"
    if col in {"ast"}:
        return "assists"
    if col in {"fta", "ftm", "fga", "fgm", "fg2a", "fg2m", "fg3a", "fg3m"}:
        return "volume"
    if col in {"tov", "pf", "stl", "blk", "bs"}:
        return "ancillary"
    return "other"


def minutes_flag(avg: float | None) -> str:
    if avg is None or (isinstance(avg, float) and math.isnan(avg)):
        return "UNK"
    if avg >= 28:
        return "HIGH"
    if avg >= 18:
        return "MED"
    if avg > 0:
        return "LOW"
    return "UNK"


def side_hits(vals: list[float], line: float, side: str) -> int:
    if side == "OVER":
        return sum(1 for v in vals if v > line)
    return sum(1 for v in vals if v < line)


def window_side_feats(vals: list[float], mins: list[float], line: float, side: str) -> dict:
    arr = np.asarray(vals, dtype=float)
    n = len(arr)
    k5 = side_hits(list(arr[-5:]), line, side)
    a10 = arr[-10:] if n >= 10 else arr
    k10 = side_hits(list(a10), line, side)
    mean = float(a10.mean())
    gap = mean - line
    gap_side = gap if side == "OVER" else -gap
    std = float(a10.std(ddof=0)) if len(a10) >= 2 else 0.0
    z_raw = (line - mean) / std if std > 1e-6 else 0.0
    z_score = z_raw if side == "UNDER" else -z_raw
    mflag = minutes_flag(float(np.mean(mins[-10:] if len(mins) >= 10 else mins)))
    return {
        "k5": k5,
        "k10": k10,
        "gap_side": gap_side,
        "z_score": z_score,
        "minutes_flag": mflag,
        "l10_mean": mean,
    }


class NbaStandardLogistic:
    def __init__(self, path: Path = MODEL_PATH):
        if not path.exists():
            raise FileNotFoundError(path)
        blob = joblib.load(path)
        self.model = blob["model"]
        self.feature_cols = blob["feature_cols"]
        self.base_rates = blob["base_rates"]
        self.global_rate = float(blob["global_rate"])
        self.source = (
            f"calibrated logistic ({path.name}): base_rate(category×side), "
            "k5, k10, line-vs-avg gap, z-score, minutes flags"
        )

    def base_rate(self, prop: str, side: str) -> float:
        key = f"{prop_category(prop)}|{side}"
        return float(self.base_rates.get(key, self.global_rate))

    def predict(self, *, prop: str, side: str, vals: list[float], mins: list[float], line: float) -> float:
        feat = window_side_feats(vals, mins, line, side)
        br = self.base_rate(prop, side)
        mf = feat["minutes_flag"]
        row = [
            br,
            float(feat["k5"]),
            float(feat["k10"]),
            float(feat["gap_side"]),
            float(feat["z_score"]),
            1.0 if mf == "HIGH" else 0.0,
            1.0 if mf == "MED" else 0.0,
            1.0 if mf == "LOW" else 0.0,
        ]
        X = np.asarray([row], dtype=float)
        return float(self.model.predict_proba(X)[0, 1])


def cfb_consistency_score(
    *,
    l10_hits: int,
    l10_n: int,
    l5_hits: int,
    line: float,
    l10_mean: float | None,
    side: str,
    matchup: str,
) -> float:
    """0.35*L10_hr + 0.30*(L5/5) + 0.20*cushion + 0.15*matchup → 0..1 Score."""
    l10_hr = (l10_hits / l10_n) if l10_n else 0.0
    l5_frac = l5_hits / 5.0
    # cushion: how far mean is on the correct side of the line, scaled
    if l10_mean is None or not math.isfinite(l10_mean) or abs(line) < 1e-9:
        cushion = 0.5
    else:
        raw = (l10_mean - line) if side == "OVER" else (line - l10_mean)
        # normalize by |line| so yards props comparable; clip to [0,1]
        cushion = max(0.0, min(1.0, 0.5 + raw / (abs(line) + 1e-6)))
    match = {"FOR": 1.0, "MIXED": 0.5, "AGAINST": 0.0}.get(str(matchup).upper(), 0.5)
    score = 0.35 * l10_hr + 0.30 * l5_frac + 0.20 * cushion + 0.15 * match
    return round(float(score), 4)


def cfb_vals_from_row(row: dict) -> list[float]:
    """stat_g1..g10 — g1 is most recent."""
    vals = []
    for i in range(1, 11):
        v = pd.to_numeric(row.get(f"stat_g{i}"), errors="coerce")
        if pd.isna(v):
            break  # stop at first hole so n is contiguous recent games
        vals.append(float(v))
    return vals


def night_bootstrap_rates(
    hits_by_night: list[tuple[int, int]], n_boot: int = 2000, seed: int = 42
) -> dict:
    """Bootstrap overall hit rate by resampling nights."""
    if not hits_by_night:
        return {"nights": 0, "hit_rate": None, "boot_95": (None, None)}
    rng = np.random.default_rng(seed)
    nights = np.array(hits_by_night, dtype=float)
    rates = []
    for _ in range(n_boot):
        idx = rng.integers(0, len(nights), size=len(nights))
        samp = nights[idx]
        h, n = samp[:, 0].sum(), samp[:, 1].sum()
        rates.append(h / n if n else 0.0)
    lo, hi = float(np.percentile(rates, 2.5)), float(np.percentile(rates, 97.5))
    h0, n0 = nights[:, 0].sum(), nights[:, 1].sum()
    return {
        "nights": int(len(nights)),
        "hits": int(h0),
        "n": int(n0),
        "hit_rate": float(h0 / n0) if n0 else None,
        "boot_95": (lo, hi),
    }
