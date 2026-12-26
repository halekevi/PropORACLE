# NBA Standard gate search — TRAIN ONLY

**Holdout 40% untouched. Candidates only — not CONFIRMED.**

- Featured faces (team+game join): **23186**
- Train: **49** nights / **16987** faces (2026-02-26 → 2026-04-27)
- Holdout (not scored): **33** nights / **6199** faces
- Atoms: **27** · Combos 1–3: **3303** · Tried (× OVER/UNDER): **6606**
- Meet minimums (≥100 picks, ≥30 player-nights, ≥15 nights): **3334**
- Night-CI low ≥ BE_3 (55.0%): **2** · ≥ BE_2 (57.7%): **0**
- Bonferroni α/m: **7.56888e-06** (family α=0.05, m=6606)
- Rough expected false screens @5% of sized gates: **166.7**
- Spread/total: **none**

## Multiple-testing (check this first)

| Metric | Value |
|---|---|
| Gates tried (direction × combo) | **6606** |
| Sized (meet minimums) | **3334** |
| Clear BE_3 on night 95% low | **2** |
| Clear BE_2 on night 95% low | **0** |
| Expected false @ 5% of sized | **166.7** |
| Bonferroni per-test α | **7.56888e-06** |

With 6,606 tests / 3,334 sized, ~167 false screens at a naive 5% rate would be expected if the null were generous. Only **2** cleared BE_3 on the night-cluster low — still candidates, not confirmed.

## Candidates — night CI low ≥ 55.0% (3-pick BE) + minimums

| Gate | Dir | Picks | Player-nights | Nights | Hit rate | Night 95% range | BE 2-pick | BE 3-pick |
|---|---|---:|---:|---:|---:|---|---:|---:|
| gap_l10>0 & line_above_mean & minutes_HIGH | UNDER | 131 | 77 | 29 | 67.9% | [57.3%, 74.9%] | 57.7% | 55.0% |
| L10>=8 & line_below_mode & opp_def_bottom10 | OVER | 113 | 65 | 28 | 66.4% | [55.7%, 76.9%] | 57.7% | 55.0% |

## Clear 3-pick BE but not 2-pick (55.0% ≤ night CI low < 57.7%)

| Gate | Dir | Picks | Player-nights | Nights | Hit rate | Night 95% range | BE 2-pick | BE 3-pick |
|---|---|---:|---:|---:|---:|---|---:|---:|
| gap_l10>0 & line_above_mean & minutes_HIGH | UNDER | 131 | 77 | 29 | 67.9% | [57.3%, 74.9%] | 57.7% | 55.0% |
| L10>=8 & line_below_mode & opp_def_bottom10 | OVER | 113 | 65 | 28 | 66.4% | [55.7%, 76.9%] | 57.7% | 55.0% |

## Top 25 sized gates by night CI low

| Gate | Dir | Picks | Player-nights | Nights | Hit rate | Night 95% range | BE 2-pick | BE 3-pick |
|---|---|---:|---:|---:|---:|---|---:|---:|
| gap_l10>0 & line_above_mean & minutes_HIGH | UNDER | 131 | 77 | 29 | 67.9% | [57.3%, 74.9%] | 57.7% | 55.0% |
| L10>=8 & line_below_mode & opp_def_bottom10 | OVER | 113 | 65 | 28 | 66.4% | [55.7%, 76.9%] | 57.7% | 55.0% |
| L10>=8 & line_below_mean & opp_def_bottom10 | OVER | 142 | 71 | 27 | 65.5% | [54.8%, 75.4%] | 57.7% | 55.0% |
| gap_l10>1 & line_above_mode | UNDER | 116 | 70 | 21 | 65.5% | [54.7%, 75.6%] | 57.7% | 55.0% |
| gap_l10>0 & gap_l10>1 & line_above_mode | UNDER | 116 | 70 | 21 | 65.5% | [54.7%, 75.6%] | 57.7% | 55.0% |
| gap_l10>1 & line_above_mode & phase_regular | UNDER | 116 | 70 | 21 | 65.5% | [54.7%, 75.6%] | 57.7% | 55.0% |
| L10>=8 & line_below_median & opp_def_bottom10 | OVER | 134 | 71 | 27 | 65.7% | [54.6%, 76.0%] | 57.7% | 55.0% |
| line_above_mean & minutes_HIGH & opp_def_bottom10 | UNDER | 406 | 149 | 32 | 59.9% | [54.6%, 65.7%] | 57.7% | 55.0% |
| L5>=4 & line_above_mode & minutes_LOW | UNDER | 234 | 107 | 33 | 61.1% | [54.1%, 68.5%] | 57.7% | 55.0% |
| L10>=7 & line_below_mean & opp_def_bottom10 | OVER | 366 | 165 | 34 | 59.6% | [53.8%, 66.7%] | 57.7% | 55.0% |
| L10>=7 & line_below_mode & opp_def_bottom10 | OVER | 315 | 165 | 35 | 60.0% | [53.7%, 67.6%] | 57.7% | 55.0% |
| L10>=7 & line_below_median & opp_def_bottom10 | OVER | 343 | 158 | 35 | 60.1% | [53.6%, 68.6%] | 57.7% | 55.0% |
| gap_l10>0 & line_above_median & minutes_HIGH | UNDER | 133 | 80 | 27 | 64.7% | [53.4%, 70.8%] | 57.7% | 55.0% |
| gap_l5>2 & line_below_mode & opp_def_bottom10 | OVER | 327 | 162 | 35 | 60.2% | [53.2%, 67.6%] | 57.7% | 55.0% |
| gap_l10>0 & line_above_median & line_above_mode | UNDER | 244 | 160 | 35 | 62.3% | [52.9%, 69.0%] | 57.7% | 55.0% |
| L5>=4 & minutes_LOW | UNDER | 265 | 112 | 34 | 60.0% | [52.8%, 66.0%] | 57.7% | 55.0% |
| L5>=4 & minutes_LOW & bench | UNDER | 265 | 112 | 34 | 60.0% | [52.8%, 66.0%] | 57.7% | 55.0% |
| L5>=4 & minutes_LOW & phase_regular | UNDER | 265 | 112 | 34 | 60.0% | [52.8%, 66.0%] | 57.7% | 55.0% |
| line_above_median & minutes_HIGH & opp_def_bottom10 | UNDER | 393 | 157 | 33 | 58.5% | [52.7%, 64.4%] | 57.7% | 55.0% |
| L5>=5 & L10>=7 & opp_def_bottom10 | UNDER | 147 | 71 | 28 | 61.9% | [52.6%, 70.5%] | 57.7% | 55.0% |
| L5>=4 & line_above_median & minutes_LOW | UNDER | 222 | 92 | 34 | 60.8% | [52.5%, 67.7%] | 57.7% | 55.0% |
| gap_l5>0 & line_above_mean & minutes_HIGH | UNDER | 135 | 66 | 25 | 64.4% | [52.2%, 72.6%] | 57.7% | 55.0% |
| gap_l10>0 & line_above_median | UNDER | 295 | 188 | 35 | 60.7% | [52.0%, 67.7%] | 57.7% | 55.0% |
| gap_l10>0 & line_above_median & phase_regular | UNDER | 295 | 188 | 35 | 60.7% | [52.0%, 67.7%] | 57.7% | 55.0% |
| L5>=4 & line_below_mode & minutes_HIGH | UNDER | 291 | 163 | 36 | 59.8% | [51.9%, 66.9%] | 57.7% | 55.0% |

Full tried: `data/reports/nba_standard_gates_tried_latest.csv`
Sized: `data/reports/nba_standard_gates_train_candidates_latest.csv`
Meta: `data/reports/nba_standard_gates_train_meta.json`

**Stopped. Holdout not run.**

