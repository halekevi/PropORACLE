#!/usr/bin/env python3
"""Holdout: rate+matchup Proj vs L5 avg and L5-GAP as predictors."""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from utils.nba_player_projection import DEFAULT_DB, NbaBoxIndex  # noqa: E402
from utils.nba_proj_matchup_adj import adjust_projection, prop_takes_full_matchup  # noqa: E402
from utils.nba_rate_minutes_proj import attach_rate_minutes_projection  # noqa: E402

COLS = [
    "sport",
    "player",
    "prop",
    "line",
    "direction",
    "actual_value",
    "result_binary",
    "hit",
    "projection",
    "stat_last5_avg",
    "stat_def_tier",
    "def_tier",
    "def_tier_norm",
    "team_pace",
    "opp_pace",
    "usage_pct",
    "min_per_game",
    "min_last5_avg",
    "file_date",
    "step8_game_date",
]


def _data() -> Path:
    for p in (ROOT / "data" / "retrain_dataset.csv", Path(r"H:\PropORACLE") / "data" / "retrain_dataset.csv"):
        if p.exists():
            return p
    raise FileNotFoundError("retrain_dataset.csv")


def mae(proj, actual) -> float:
    return float((pd.to_numeric(proj, errors="coerce") - actual).abs().mean())


def favor(proj, line, direction, hit) -> tuple[float, int]:
    d = direction.astype(str).str.upper()
    signed = np.where(d.str.contains("UNDER"), line - proj, proj - line)
    pos = signed > 0
    if not pos.any():
        return float("nan"), 0
    return float(hit[pos].mean()), int(pos.sum())


def main() -> int:
    parts = []
    for chunk in pd.read_csv(
        _data(), low_memory=False, encoding="utf-8-sig", chunksize=250_000, usecols=lambda c: c in COLS
    ):
        sub = chunk.loc[chunk["sport"].astype(str).str.upper().eq("NBA")].copy()
        if len(sub):
            parts.append(sub)
        if sum(map(len, parts)) > 80_000:
            break
    df = pd.concat(parts, ignore_index=True)
    for c in ("projection", "actual_value", "line", "stat_last5_avg"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["hitb"] = pd.to_numeric(df.get("result_binary"), errors="coerce")
    if df["hitb"].isna().all():
        df["hitb"] = pd.to_numeric(df.get("hit"), errors="coerce")
    gd = df.get("step8_game_date")
    fd = df.get("file_date")
    df["game_date"] = gd.fillna(fd) if gd is not None else fd
    df = df[
        df["actual_value"].notna()
        & df["line"].notna()
        & df["stat_last5_avg"].notna()
        & df["hitb"].isin([0, 1])
        & df["player"].notna()
        & df["game_date"].astype(str).str.len().ge(10)
    ].copy()

    scoring = df["prop"].map(prop_takes_full_matchup)
    prefer = df.loc[scoring]
    other = df.loc[~scoring]
    if len(prefer) > 2200:
        prefer = prefer.sample(n=2200, random_state=29)
    if len(other) > 400:
        other = other.sample(n=400, random_state=29)
    work = pd.concat([prefer, other], ignore_index=True)

    db = DEFAULT_DB
    if not Path(db).is_file():
        alt = Path(r"H:\PropORACLE") / "data" / "cache" / "proporacle_ref.db"
        db = alt if alt.is_file() else db
    work = attach_rate_minutes_projection(work, index=NbaBoxIndex(db))
    rm = []
    for _, row in work.iterrows():
        base = row.get("proj_mu")
        if base != base or base is None:
            base = row.get("projection")
        rm.append(adjust_projection(base, row)["projection_with_matchup"])
    work["proj_rm"] = rm

    rng = np.random.default_rng(20261129)
    test = work.loc[rng.random(len(work)) >= 0.70].copy()
    sub = test[
        test["proj_rm"].notna() & test["stat_last5_avg"].notna() & test["projection"].notna()
    ].copy()
    print(f"holdout n={len(sub)}")

    print("\nMAE (closer to actual = better)")
    for name, col in (
        ("L5 avg", "stat_last5_avg"),
        ("blend proj", "projection"),
        ("rate+matchup", "proj_rm"),
    ):
        print(f"  {name:14} {mae(sub[col], sub['actual_value']):.3f}")

    print("\nFavor-hit when model sides with the pick (L5 GAP = L5 vs line)")
    for name, col in (
        ("L5 / GAP", "stat_last5_avg"),
        ("blend proj", "projection"),
        ("rate+matchup", "proj_rm"),
    ):
        fh, n = favor(sub[col], sub["line"], sub["direction"], sub["hitb"])
        print(f"  {name:14} {fh:.3f}  n={n}")

    d = sub["direction"].astype(str).str.upper()
    sgap = np.where(d.str.contains("UNDER"), sub["line"] - sub["stat_last5_avg"], sub["stat_last5_avg"] - sub["line"])
    sed = np.where(d.str.contains("UNDER"), sub["line"] - sub["proj_rm"], sub["proj_rm"] - sub["line"])
    sub = sub.assign(_sgap=sgap, _sed=sed)

    print("\nHit rate by L5 GAP size")
    for label, m in (
        ("GAP <= 0", sub["_sgap"] <= 0),
        ("GAP 0-1", (sub["_sgap"] > 0) & (sub["_sgap"] <= 1)),
        ("GAP 1-3", (sub["_sgap"] > 1) & (sub["_sgap"] <= 3)),
        ("GAP 3+", sub["_sgap"] > 3),
    ):
        g = sub.loc[m]
        if len(g) < 20:
            print(f"  {label:10} n={len(g)} skip")
            continue
        print(f"  {label:10} hit={g['hitb'].mean():.3f}  n={len(g)}")

    print("\nHit rate by rate+matchup edge size")
    for label, m in (
        ("edge <= 0", sub["_sed"] <= 0),
        ("edge 0-1", (sub["_sed"] > 0) & (sub["_sed"] <= 1)),
        ("edge 1-3", (sub["_sed"] > 1) & (sub["_sed"] <= 3)),
        ("edge 3+", sub["_sed"] > 3),
    ):
        g = sub.loc[m]
        if len(g) < 20:
            print(f"  {label:10} n={len(g)} skip")
            continue
        print(f"  {label:10} hit={g['hitb'].mean():.3f}  n={len(g)}")

    l5_mae = mae(sub["stat_last5_avg"], sub["actual_value"])
    rm_mae = mae(sub["proj_rm"], sub["actual_value"])
    l5_fh, _ = favor(sub["stat_last5_avg"], sub["line"], sub["direction"], sub["hitb"])
    rm_fh, _ = favor(sub["proj_rm"], sub["line"], sub["direction"], sub["hitb"])
    print(
        "\nVERDICT:",
        "Proj better than L5"
        if (rm_mae < l5_mae - 0.05) or (rm_fh > l5_fh + 0.01)
        else "L5 competitive / Proj not clearly better",
        f"(MAE L5 {l5_mae:.3f} vs Proj {rm_mae:.3f}; favor L5 {l5_fh:.3f} vs Proj {rm_fh:.3f})",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
