#!/usr/bin/env python3
"""Holdout test: does matchup-adjusted NBA projection beat the base blend?

Reads data/retrain_dataset.csv NBA rows with projection + actual.
Reports MAE and signed-edge hit rate for:
  - base projection
  - multiplicative tier+pace adj
  - train-fit residual offsets by stat_def_tier (holdout apply)

Observe-only research. Does not write ticket gates.
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from utils.nba_proj_matchup_adj import (  # noqa: E402
    adjust_projection,
    apply_residual_offsets,
    fit_tier_residual_offsets,
    prop_takes_full_matchup,
)

def _data_path() -> Path:
    for cand in (
        ROOT / "data" / "retrain_dataset.csv",
        Path(r"H:\PropORACLE") / "data" / "retrain_dataset.csv",
    ):
        if cand.exists():
            return cand
    return ROOT / "data" / "retrain_dataset.csv"


DATA = _data_path()
COLS = [
    "sport",
    "prop",
    "line",
    "direction",
    "pick_type",
    "actual_value",
    "result_binary",
    "hit",
    "def_tier",
    "def_tier_norm",
    "projection",
    "usage_pct",
    "team_pace",
    "opp_pace",
    "pace_context",
    "stat_def_tier",
    "stat_def_category",
    "opp_def_rating",
]


def _load() -> pd.DataFrame:
    parts = []
    for chunk in pd.read_csv(
        DATA,
        low_memory=False,
        encoding="utf-8-sig",
        chunksize=250_000,
        usecols=lambda c: c in COLS,
    ):
        sp = chunk["sport"].astype(str).str.upper()
        sub = chunk.loc[sp.eq("NBA")].copy()
        if len(sub):
            parts.append(sub)
        if sum(map(len, parts)) > 80_000:
            break
    df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    df["projection"] = pd.to_numeric(df["projection"], errors="coerce")
    df["actual_value"] = pd.to_numeric(df["actual_value"], errors="coerce")
    df["line"] = pd.to_numeric(df["line"], errors="coerce")
    df["hitb"] = pd.to_numeric(df.get("result_binary"), errors="coerce")
    if df["hitb"].isna().all():
        df["hitb"] = pd.to_numeric(df.get("hit"), errors="coerce")
    df = df[
        df["projection"].notna()
        & df["actual_value"].notna()
        & df["line"].notna()
        & df["hitb"].isin([0, 1])
    ].copy()
    return df.reset_index(drop=True)


def _signed_edge(proj: pd.Series, line: pd.Series, direction: pd.Series) -> pd.Series:
    d = direction.astype(str).str.upper()
    return pd.Series(
        np.where(d.str.contains("UNDER"), line - proj, proj - line),
        index=proj.index,
    )


def _metrics(name: str, proj: pd.Series, actual: pd.Series, line: pd.Series, direction: pd.Series, hit: pd.Series) -> dict:
    err = (proj - actual).abs()
    signed = _signed_edge(proj, line, direction)
    pos = signed > 0
    return {
        "name": name,
        "n": int(len(proj)),
        "mae": float(err.mean()),
        "med_ae": float(err.median()),
        "corr_signed_hit": float(pd.Series(signed).corr(hit)),
        "hit_when_proj_favors": float(hit[pos].mean()) if pos.any() else float("nan"),
        "n_favor": int(pos.sum()),
        "hit_when_against": float(hit[~pos].mean()) if (~pos).any() else float("nan"),
        "n_against": int((~pos).sum()),
        "hit_edge_ge2": float(hit[signed >= 2].mean()) if (signed >= 2).any() else float("nan"),
        "n_edge_ge2": int((signed >= 2).sum()),
    }


def _print(m: dict) -> None:
    print(
        f"{m['name']:28} n={m['n']:5d}  MAE={m['mae']:.3f}  medAE={m['med_ae']:.3f}  "
        f"corr={m['corr_signed_hit']:.3f}  "
        f"favor_hit={m['hit_when_proj_favors']:.3f}({m['n_favor']})  "
        f"vs={m['hit_when_against']:.3f}({m['n_against']})  "
        f"edge>=2={m['hit_edge_ge2']:.3f}({m['n_edge_ge2']})"
    )


def main() -> int:
    if not DATA.exists():
        print(f"missing {DATA}")
        return 1
    df = _load()
    print(f"graded NBA rows with projection: {len(df)}")
    scoring = df["prop"].map(prop_takes_full_matchup)
    print(f"scoring/combo props in sample: {int(scoring.sum())}")

    rng = np.random.default_rng(20261129)
    mask = rng.random(len(df)) < 0.70
    train, test = df.loc[mask].copy(), df.loc[~mask].copy()
    print(f"train={len(train)} holdout={len(test)}")

    # Multiplicative adj on holdout
    mult_proj = []
    for _, row in test.iterrows():
        mult_proj.append(adjust_projection(row["projection"], row)["projection_with_matchup"])
    test["proj_mult"] = pd.to_numeric(pd.Series(mult_proj, index=test.index), errors="coerce")

    # Residual offsets fit on train, applied on holdout (tier additive)
    offsets = fit_tier_residual_offsets(train, min_n=60)
    print("train residual offsets (shrunk):", {k: round(v, 3) for k, v in sorted(offsets.items())})
    resid_proj = []
    for _, row in test.iterrows():
        tier = row.get("stat_def_tier") or row.get("def_tier") or row.get("def_tier_norm")
        # Start from mult-adjusted when available, else base.
        base = row["projection"]
        resid_proj.append(apply_residual_offsets(float(base), tier, offsets))
    test["proj_resid"] = resid_proj

    # Hybrid: mult then add half the residual offset (conservative)
    hybrid = []
    for _, row in test.iterrows():
        tier = row.get("stat_def_tier") or row.get("def_tier") or row.get("def_tier_norm")
        m = adjust_projection(row["projection"], row)["projection_with_matchup"]
        if m is None:
            hybrid.append(row["projection"])
            continue
        add = apply_residual_offsets(0.0, tier, offsets)
        hybrid.append(float(m) + 0.5 * add)
    test["proj_hybrid"] = hybrid

    print("\nHOLDOUT metrics")
    for name, col in (
        ("base projection", "projection"),
        ("tier+pace mult", "proj_mult"),
        ("tier residual add", "proj_resid"),
        ("mult + 0.5*resid", "proj_hybrid"),
    ):
        sub = test.dropna(subset=[col])
        _print(
            _metrics(
                name,
                sub[col],
                sub["actual_value"],
                sub["line"],
                sub["direction"],
                sub["hitb"],
            )
        )

    # Scoring-only slice
    print("\nHOLDOUT scoring/combo props only")
    scor = test[test["prop"].map(prop_takes_full_matchup)].copy()
    for name, col in (
        ("base projection", "projection"),
        ("tier+pace mult", "proj_mult"),
        ("mult + 0.5*resid", "proj_hybrid"),
    ):
        sub = scor.dropna(subset=[col])
        _print(
            _metrics(
                name,
                sub[col],
                sub["actual_value"],
                sub["line"],
                sub["direction"],
                sub["hitb"],
            )
        )

    # By tier: does mult fix Elite overshoot?
    print("\nHOLDOUT MAE by stat_def_tier (scoring)")
    if "stat_def_tier" in scor.columns:
        for tier, g in scor.groupby(scor["stat_def_tier"].astype(str)):
            if len(g) < 40:
                continue
            base_mae = float((g["projection"] - g["actual_value"]).abs().mean())
            mult_mae = float((g["proj_mult"] - g["actual_value"]).abs().mean())
            print(f"  {tier:12} n={len(g):4d}  baseMAE={base_mae:.3f}  multMAE={mult_mae:.3f}  d={mult_mae-base_mae:+.3f}")

    base = _metrics("base", test["projection"], test["actual_value"], test["line"], test["direction"], test["hitb"])
    mult = _metrics("mult", test["proj_mult"], test["actual_value"], test["line"], test["direction"], test["hitb"])
    helped = (mult["mae"] < base["mae"] - 0.01) or (
        mult["hit_when_proj_favors"] > base["hit_when_proj_favors"] + 0.005
        and mult["corr_signed_hit"] >= base["corr_signed_hit"] - 0.005
    )
    print("\nVERDICT:", "HELPS" if helped else "NO CLEAR GAIN — keep observe-only / do not replace base projection")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
