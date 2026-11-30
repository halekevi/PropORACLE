#!/usr/bin/env python3
"""Holdout: blend vs rate×min+matchup vs full (poss + offense + matchup)."""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from utils.nba_minutes_role import load_nba_box_frame  # noqa: E402
from utils.nba_player_projection import DEFAULT_DB, NbaBoxIndex  # noqa: E402
from utils.nba_possession_share import attach_possession_share_columns  # noqa: E402
from utils.nba_proj_matchup_adj import adjust_projection, prop_takes_full_matchup  # noqa: E402
from utils.nba_proj_offense_asof import attach_offense_tiers_asof  # noqa: E402
from utils.nba_proj_poss_blend import attach_poss_blend_to_proj_mu  # noqa: E402
from utils.nba_rate_minutes_proj import attach_rate_minutes_projection  # noqa: E402

COLS = [
    "sport",
    "player",
    "team",
    "prop",
    "line",
    "direction",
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
    "team_top3_rank",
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


def _mae(proj, actual) -> float:
    return float((pd.to_numeric(proj, errors="coerce") - actual).abs().mean())


def _signed_hit(proj, line, direction, hit) -> tuple[float, int]:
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
    gd = df.get("step8_game_date")
    fd = df.get("file_date")
    df["game_date"] = gd.fillna(fd) if gd is not None else fd
    df = df[
        df["projection"].notna()
        & df["actual_value"].notna()
        & df["line"].notna()
        & df["hitb"].isin([0, 1])
        & df["player"].notna()
        & df["game_date"].astype(str).str.len().ge(10)
    ].copy()

    scoring = df["prop"].map(prop_takes_full_matchup)
    prefer = df.loc[scoring]
    other = df.loc[~scoring]
    if len(prefer) > 2200:
        prefer = prefer.sample(n=2200, random_state=20261129)
    if len(other) > 400:
        other = other.sample(n=400, random_state=20261129)
    work = pd.concat([prefer, other], ignore_index=True)
    print(f"sample n={len(work)}")

    db = DEFAULT_DB
    if not Path(db).is_file():
        alt = Path(r"H:\PropORACLE") / "data" / "cache" / "proporacle_ref.db"
        db = alt if alt.is_file() else db
    index = NbaBoxIndex(db)
    work = attach_rate_minutes_projection(work, index=index)
    print(f"proj_mu: {int(work.attrs.get('rate_min_proj_hit') or 0)}")

    try:
        boxes = load_nba_box_frame(require_fresh=False)
    except Exception as e:
        print(f"boxes load failed: {e}")
        boxes = None

    # Possession share per game_date (as-of)
    if boxes is not None and not boxes.empty:
        chunks = []
        for gd, g in work.groupby(work["game_date"].astype(str).str[:10]):
            chunks.append(attach_possession_share_columns(g, slate_date=gd, boxes=boxes))
        work = pd.concat(chunks, ignore_index=True)
        print(f"poss filled: {pd.to_numeric(work.get('proj_player_fga'), errors='coerce').notna().sum()}")
        work = attach_offense_tiers_asof(work, boxes)
        print(f"offense asof: {int(work.attrs.get('offense_asof_hit') or 0)}")

    # Snapshot rate-only matchup before poss blend
    rate_match = []
    for _, row in work.iterrows():
        base = row.get("proj_mu")
        if base != base or base is None:
            base = row.get("projection")
        rate_match.append(adjust_projection(base, row)["projection_with_matchup"])
    work["proj_rate_matchup"] = rate_match

    work = attach_poss_blend_to_proj_mu(work)
    print(f"poss blend: {int(work.attrs.get('poss_blend_hit') or 0)}")

    full = []
    for _, row in work.iterrows():
        base = row.get("proj_mu")
        if base != base or base is None:
            base = row.get("projection")
        full.append(adjust_projection(base, row)["projection_with_matchup"])
    work["proj_full"] = full

    both = work[work["proj_mu"].notna() | work["proj_full"].notna()].copy()
    rng = np.random.default_rng(20261129)
    mask = rng.random(len(both)) < 0.70
    test = both.loc[~mask].copy()
    print(f"holdout n={len(test)}")

    print("\nHOLDOUT overall")
    for name, col in (
        ("blend", "projection"),
        ("rate×min + matchup", "proj_rate_matchup"),
        ("full (poss+off+D)", "proj_full"),
    ):
        sub = test.dropna(subset=[col])
        if sub.empty:
            print(f"  {name}: empty")
            continue
        mae = _mae(sub[col], sub["actual_value"])
        fh, n = _signed_hit(sub[col], sub["line"], sub["direction"], sub["hitb"])
        print(f"  {name:22} n={len(sub):4d}  MAE={mae:.3f}  favor_hit={fh:.3f}({n})")

    print("\nHOLDOUT MAE by prop (min n=35)")
    rows = []
    for prop, g in test.groupby(test["prop"].astype(str)):
        if len(g) < 35:
            continue
        if g["proj_full"].notna().sum() < 20:
            continue
        b = _mae(g["projection"], g["actual_value"])
        r = _mae(g["proj_rate_matchup"], g["actual_value"])
        f = _mae(g["proj_full"], g["actual_value"])
        rows.append((prop, len(g), b, r, f, f - b, f - r))
    rows.sort(key=lambda x: x[5])
    print(f"  {'prop':22} {'n':>4}  {'blend':>7}  {'rate+m':>7}  {'full':>7}  {'d_b':>7}  {'d_r':>7}")
    for prop, n, b, r, f, db, dr in rows:
        print(f"  {prop:22} {n:4d}  {b:7.3f}  {r:7.3f}  {f:7.3f}  {db:+7.3f}  {dr:+7.3f}")

    base = _mae(test["projection"], test["actual_value"])
    rate = _mae(test["proj_rate_matchup"], test["actual_value"])
    full_mae = _mae(test["proj_full"], test["actual_value"])
    helped = full_mae < min(base, rate) - 0.03
    print(
        "\nVERDICT:",
        "HELPS" if helped else ("SIMILAR/NO CLEAR GAIN" if full_mae <= min(base, rate) + 0.03 else "WORSE"),
        f"(blend {base:.3f} → rate+m {rate:.3f} → full {full_mae:.3f})",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
