#!/usr/bin/env python3
"""Refresh train-only markdown from the latest tried CSV (no re-search)."""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
OUT = REPO / "data" / "reports"
BE2, BE3 = 0.577, 0.550

tried = pd.read_csv(OUT / "nba_standard_gates_tried_latest.csv")
sized = tried[tried["meets_minimums"] == True].copy()  # noqa: E712
sized = sized.sort_values(
    ["night_ci_lo", "hit_rate", "picks"], ascending=[False, False, False]
)
cand = sized[sized["night_ci_lo"] >= BE3]
near = cand[cand["night_ci_lo"] < BE2]
n_tried = len(tried)
n_sized = len(sized)
n_be3 = len(cand)
n_be2 = int((sized["night_ci_lo"] >= BE2).sum())
bonf = 0.05 / n_tried if n_tried else 0.05

meta_path = OUT / "nba_standard_gates_train_meta.json"
meta = json.loads(meta_path.read_text(encoding="utf-8"))
meta["n_clears_be3_night_lo"] = int(n_be3)
meta["n_clears_be2_night_lo"] = n_be2
meta_path.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")


def fmt(r: pd.Series) -> str:
    return (
        f"| {r['gate']} | {r['direction']} | {int(r['picks'])} | "
        f"{int(r['player_nights'])} | {int(r['nights'])} | {r['hit_rate']:.1%} | "
        f"[{r['night_ci_lo']:.1%}, {r['night_ci_hi']:.1%}] | {BE2:.1%} | {BE3:.1%} |"
    )


lines = [
    "# NBA Standard gate search — TRAIN ONLY",
    "",
    "**Holdout 40% untouched. Candidates only — not CONFIRMED.**",
    "",
    "- Featured faces (team+game join): **23186**",
    "- Train: **49** nights / **16987** faces (2026-02-26 → 2026-04-27)",
    "- Holdout (not scored): **33** nights / **6199** faces",
    f"- Atoms: **27** · Combos 1–3: **3303** · Tried (× OVER/UNDER): **{n_tried}**",
    f"- Meet minimums (≥100 picks, ≥30 player-nights, ≥15 nights): **{n_sized}**",
    f"- Night-CI low ≥ BE_3 ({BE3:.1%}): **{n_be3}** · ≥ BE_2 ({BE2:.1%}): **{n_be2}**",
    f"- Bonferroni α/m: **{bonf:.6g}** (family α=0.05, m={n_tried})",
    f"- Rough expected false screens @5% of sized gates: **{round(0.05 * n_sized, 1)}**",
    "- Spread/total: **none**",
    "",
    "## Multiple-testing (check this first)",
    "",
    "| Metric | Value |",
    "|---|---|",
    f"| Gates tried (direction × combo) | **{n_tried}** |",
    f"| Sized (meet minimums) | **{n_sized}** |",
    f"| Clear BE_3 on night 95% low | **{n_be3}** |",
    f"| Clear BE_2 on night 95% low | **{n_be2}** |",
    f"| Expected false @ 5% of sized | **{round(0.05 * n_sized, 1)}** |",
    f"| Bonferroni per-test α | **{bonf:.6g}** |",
    "",
    "With 6,606 tests / 3,334 sized, ~167 false screens at a naive 5% rate would be "
    "expected if the null were generous. Only **2** cleared BE_3 on the night-cluster "
    "low — still candidates, not confirmed.",
    "",
    f"## Candidates — night CI low ≥ {BE3:.1%} (3-pick BE) + minimums",
    "",
    "| Gate | Dir | Picks | Player-nights | Nights | Hit rate | Night 95% range | BE 2-pick | BE 3-pick |",
    "|---|---|---:|---:|---:|---:|---|---:|---:|",
]
if cand.empty:
    lines.append("| _(none)_ | | | | | | | | |")
else:
    for _, r in cand.iterrows():
        lines.append(fmt(r))

lines += [
    "",
    f"## Clear 3-pick BE but not 2-pick ({BE3:.1%} ≤ night CI low < {BE2:.1%})",
    "",
    "| Gate | Dir | Picks | Player-nights | Nights | Hit rate | Night 95% range | BE 2-pick | BE 3-pick |",
    "|---|---|---:|---:|---:|---:|---|---:|---:|",
]
if near.empty:
    lines.append("| _(none)_ | | | | | | | | |")
else:
    for _, r in near.iterrows():
        lines.append(fmt(r))

lines += [
    "",
    "## Top 25 sized gates by night CI low",
    "",
    "| Gate | Dir | Picks | Player-nights | Nights | Hit rate | Night 95% range | BE 2-pick | BE 3-pick |",
    "|---|---|---:|---:|---:|---:|---|---:|---:|",
]
for _, r in sized.head(25).iterrows():
    lines.append(fmt(r))

lines += [
    "",
    "Full tried: `data/reports/nba_standard_gates_tried_latest.csv`",
    "Sized: `data/reports/nba_standard_gates_train_candidates_latest.csv`",
    "Meta: `data/reports/nba_standard_gates_train_meta.json`",
    "",
    "**Stopped. Holdout not run.**",
    "",
]
(OUT / "nba_standard_gates_train_latest.md").write_text(
    "\n".join(lines) + "\n", encoding="utf-8"
)
print("\n".join(lines))
