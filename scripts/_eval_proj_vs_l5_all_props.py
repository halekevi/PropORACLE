#!/usr/bin/env python3
"""Holdout by prop: L5 avg vs rate+matchup vs full (poss+off+D)."""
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
from utils.nba_proj_matchup_adj import adjust_projection  # noqa: E402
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
    "stat_last5_avg",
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
MIN_N = 25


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
        if sum(map(len, parts)) > 120_000:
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

    # Cap huge props so runtime stays sane; keep all props represented.
    pieces = []
    for prop, g in df.groupby(df["prop"].astype(str)):
        if len(g) > 400:
            g = g.sample(n=400, random_state=29)
        pieces.append(g)
    work = pd.concat(pieces, ignore_index=True)
    print(f"sample n={len(work)} props={work['prop'].nunique()}")

    db = DEFAULT_DB
    if not Path(db).is_file():
        alt = Path(r"H:\PropORACLE") / "data" / "cache" / "proporacle_ref.db"
        db = alt if alt.is_file() else db
    work = attach_rate_minutes_projection(work, index=NbaBoxIndex(db))
    print(f"proj_mu hit={int(work.attrs.get('rate_min_proj_hit') or 0)}")

    try:
        boxes = load_nba_box_frame(require_fresh=False)
    except Exception:
        boxes = None
    if boxes is not None and not boxes.empty:
        chunks = []
        for gdate, g in work.groupby(work["game_date"].astype(str).str[:10]):
            chunks.append(attach_possession_share_columns(g, slate_date=gdate, boxes=boxes))
        work = pd.concat(chunks, ignore_index=True)
        work = attach_offense_tiers_asof(work, boxes)

    # rate+match before poss overwrite
    rate_m = []
    for _, row in work.iterrows():
        base = row.get("proj_mu")
        if base != base or base is None:
            base = row.get("projection")
        rate_m.append(adjust_projection(base, row)["projection_with_matchup"])
    work["proj_rm"] = rate_m

    work = attach_poss_blend_to_proj_mu(work)
    full = []
    for _, row in work.iterrows():
        base = row.get("proj_mu")
        if base != base or base is None:
            base = row.get("projection")
        full.append(adjust_projection(base, row)["projection_with_matchup"])
    work["proj_full"] = full

    rng = np.random.default_rng(20261129)
    test = work.loc[rng.random(len(work)) >= 0.70].copy()
    print(f"holdout n={len(test)}")

    # Overall on rows with L5 + at least one model
    print("\nOVERALL (rows with L5)")
    for name, col in (
        ("L5 avg", "stat_last5_avg"),
        ("blend", "projection"),
        ("rate+matchup", "proj_rm"),
        ("full+poss", "proj_full"),
    ):
        s = test.dropna(subset=[col])
        if s.empty:
            continue
        fh, n = favor(s[col], s["line"], s["direction"], s["hitb"])
        print(f"  {name:14} n={len(s):5d}  MAE={mae(s[col], s['actual_value']):.3f}  favor={fh:.3f}({n})")

    rows = []
    for prop, g in test.groupby(test["prop"].astype(str)):
        if len(g) < MIN_N:
            continue
        l5 = mae(g["stat_last5_avg"], g["actual_value"])
        bl = mae(g["projection"], g["actual_value"]) if g["projection"].notna().sum() >= 15 else float("nan")
        rm = mae(g["proj_rm"], g["actual_value"]) if g["proj_rm"].notna().sum() >= 15 else float("nan")
        fu = mae(g["proj_full"], g["actual_value"]) if g["proj_full"].notna().sum() >= 15 else float("nan")
        l5fh, _ = favor(g["stat_last5_avg"], g["line"], g["direction"], g["hitb"])
        rmfh, _ = favor(g["proj_rm"], g["line"], g["direction"], g["hitb"]) if g["proj_rm"].notna().any() else (float("nan"), 0)
        fufh, _ = favor(g["proj_full"], g["line"], g["direction"], g["hitb"]) if g["proj_full"].notna().any() else (float("nan"), 0)
        cands = [("L5", l5), ("blend", bl), ("rate", rm), ("full", fu)]
        cands = [(n, v) for n, v in cands if v == v]
        win = min(cands, key=lambda x: x[1])[0] if cands else "?"
        rows.append((prop, len(g), l5, bl, rm, fu, l5fh, rmfh, fufh, win, (rm - l5) if rm == rm else float("nan")))

    rows.sort(key=lambda x: (x[10] if x[10] == x[10] else 99, x[0]))
    print(
        f"\n{'prop':28} {'n':>4}  {'L5':>6}  {'blend':>6}  {'rate':>6}  {'full':>6}  "
        f"{'L5fh':>5}  {'Rfh':>5}  {'Ffh':>5}  win"
    )
    for prop, n, l5, bl, rm, fu, l5fh, rmfh, fufh, win, _d in rows:
        def _f(v: float) -> str:
            return f"{v:6.3f}" if v == v else f"{'nan':>6}"

        def _h(v: float) -> str:
            return f"{v:5.3f}" if v == v else f"{'nan':>5}"

        print(
            f"  {prop:28} {n:4d}  {_f(l5)}  {_f(bl)}  {_f(rm)}  {_f(fu)}  "
            f"{_h(l5fh)}  {_h(rmfh)}  {_h(fufh)}  {win}"
        )

    # Summary counts (MAE win vs L5)
    rate_better = sum(1 for r in rows if r[4] == r[4] and r[4] < r[2] - 0.03)
    rate_worse = sum(1 for r in rows if r[4] == r[4] and r[4] > r[2] + 0.03)
    rate_tie = sum(1 for r in rows if r[4] == r[4] and abs(r[4] - r[2]) <= 0.03)
    full_better = sum(1 for r in rows if r[5] == r[5] and r[5] < r[2] - 0.03)
    full_worse = sum(1 for r in rows if r[5] == r[5] and r[5] > r[2] + 0.03)
    print(
        f"\nvs L5 MAE: rate better={rate_better} worse={rate_worse} similar={rate_tie}; "
        f"full better={full_better} worse={full_worse}"
    )

    out = ROOT / "data" / "reports" / "nba_proj_vs_l5_by_prop.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        [
            {
                "prop": r[0],
                "n": r[1],
                "mae_l5": r[2],
                "mae_blend": r[3],
                "mae_rate_matchup": r[4],
                "mae_full": r[5],
                "favor_l5": r[6],
                "favor_rate": r[7],
                "favor_full": r[8],
                "mae_winner": r[9],
                "d_rate_minus_l5": r[10],
            }
            for r in rows
        ]
    ).to_csv(out, index=False)
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
