#!/usr/bin/env python3
"""Holdout: rate×minutes (+ matchup) vs step7 blend projection on graded NBA.

Uses boxes strictly before step8_game_date / file_date.
"""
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
    "pick_type",
    "actual_value",
    "result_binary",
    "hit",
    "projection",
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


def _load() -> pd.DataFrame:
    parts = []
    path = _data()
    for chunk in pd.read_csv(path, low_memory=False, encoding="utf-8-sig", chunksize=250_000, usecols=lambda c: c in COLS):
        sp = chunk["sport"].astype(str).str.upper()
        sub = chunk.loc[sp.eq("NBA")].copy()
        if len(sub):
            parts.append(sub)
        if sum(map(len, parts)) > 80_000:
            break
    df = pd.concat(parts, ignore_index=True)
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
        & df["player"].notna()
    ].copy()
    # Prefer true game date when present.
    gd = df.get("step8_game_date")
    fd = df.get("file_date")
    df["game_date"] = gd.fillna(fd) if gd is not None else fd
    df = df[df["game_date"].astype(str).str.len() >= 10].copy()
    return df.reset_index(drop=True)


def _mae(proj: pd.Series, actual: pd.Series) -> float:
    return float((pd.to_numeric(proj, errors="coerce") - actual).abs().mean())


def _signed_hit(proj: pd.Series, line: pd.Series, direction: pd.Series, hit: pd.Series) -> tuple[float, int]:
    d = direction.astype(str).str.upper()
    signed = np.where(d.str.contains("UNDER"), line - proj, proj - line)
    pos = signed > 0
    if not pos.any():
        return float("nan"), 0
    return float(hit[pos].mean()), int(pos.sum())


def main() -> int:
    df = _load()
    print(f"graded NBA with blend proj: {len(df)}")
    # Cap runtime: sample if huge, keep scoring props priority.
    scoring = df["prop"].map(prop_takes_full_matchup)
    prefer = df.loc[scoring].copy()
    other = df.loc[~scoring].copy()
    rng = np.random.default_rng(20261129)
    if len(prefer) > 2500:
        prefer = prefer.sample(n=2500, random_state=20261129)
    if len(other) > 500:
        other = other.sample(n=500, random_state=20261129)
    work = pd.concat([prefer, other], ignore_index=True)
    print(f"eval sample: {len(work)} (scoring={int(work['prop'].map(prop_takes_full_matchup).sum())})")

    db = DEFAULT_DB
    if not Path(db).is_file():
        alt = Path(r"H:\PropORACLE") / "data" / "cache" / "proporacle_ref.db"
        db = alt if alt.is_file() else db
    print(f"box db: {db}")
    index = NbaBoxIndex(db)
    scored = attach_rate_minutes_projection(work, index=index)
    hit = int(scored.attrs.get("rate_min_proj_hit") or 0)
    print(f"proj_mu filled: {hit}/{len(scored)}")

    # Matchup on rate×minutes base
    mproj = []
    for _, row in scored.iterrows():
        base = row.get("proj_mu")
        if base != base or base is None:
            base = row.get("projection")
        mproj.append(adjust_projection(base, row)["projection_with_matchup"])
    scored["projection_with_matchup"] = mproj

    both = scored[scored["proj_mu"].notna()].copy()
    print(f"rows with both blend + proj_mu: {len(both)}")
    if both.empty:
        return 1

    # Holdout split
    mask = rng.random(len(both)) < 0.70
    test = both.loc[~mask].copy()
    print(f"holdout n={len(test)}")

    print("\nHOLDOUT overall")
    for name, col in (
        ("blend projection", "projection"),
        ("rate×minutes", "proj_mu"),
        ("rate×min + matchup", "projection_with_matchup"),
    ):
        sub = test.dropna(subset=[col])
        mae = _mae(sub[col], sub["actual_value"])
        fh, n = _signed_hit(sub[col], sub["line"], sub["direction"], sub["hitb"])
        print(f"  {name:22} n={len(sub):4d}  MAE={mae:.3f}  favor_hit={fh:.3f}({n})")

    print("\nHOLDOUT MAE by prop (min n=40)")
    rows = []
    for prop, g in test.groupby(test["prop"].astype(str)):
        if len(g) < 40 or g["proj_mu"].notna().sum() < 40:
            continue
        b = _mae(g["projection"], g["actual_value"])
        r = _mae(g["proj_mu"], g["actual_value"])
        m = _mae(g["projection_with_matchup"], g["actual_value"])
        rows.append((prop, len(g), b, r, m, r - b, m - b))
    rows.sort(key=lambda x: x[5])
    print(f"  {'prop':22} {'n':>4}  {'blend':>7}  {'rate':>7}  {'+match':>7}  {'d_rate':>7}  {'d_m':>7}")
    for prop, n, b, r, m, dr, dm in rows:
        print(f"  {prop:22} {n:4d}  {b:7.3f}  {r:7.3f}  {m:7.3f}  {dr:+7.3f}  {dm:+7.3f}")

    base_mae = _mae(test["projection"], test["actual_value"])
    rate_mae = _mae(test["proj_mu"], test["actual_value"])
    match_mae = _mae(test["projection_with_matchup"], test["actual_value"])
    helped = rate_mae < base_mae - 0.05 or match_mae < base_mae - 0.05
    print(
        "\nVERDICT:",
        "HELPS" if helped else "NO CLEAR GAIN",
        f"(blend {base_mae:.3f} → rate {rate_mae:.3f} → matchup {match_mae:.3f})",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
