# NBA Standard holdout — two candidates (20261031_143037)

## Pass rule (locked before scoring)

- Gates: Under search form, Under simple (`line_above_L10_mean & minutes_HIGH`), Over with **as-of** `opp_def_bottom10`.
- **PASS** = night-cluster 95% low ≥ **55%** AND picks ≥ **60**.
- Run once. No tuning after.
- Even on PASS → 3-pick Power only, forward-tracking flags (2-pick BE 57.7% not cleared on train).
- Rule file: `nba_standard_holdout_pass_rule.json`

## Holdout composition

- Train: **2026-02-26 → 2026-04-27** (49 nights, 16987 faces) phases={'REGULAR': 14369, 'PLAYIN': 578, 'PLAYOFF': 2040}
- Holdout: **2026-04-28 → 2026-10-25** (33 nights, 6199 faces) phases={'PLAYOFF': 4081, 'REGULAR': 2118}
- Label: Train nights 2026-02-26..2026-04-27 (mostly late RS + play-in start). Holdout = newest 40% of matched nights: almost all playoffs (late Apr through June Finals) plus a thin 2026-10 regular-season slice. This test says little about regular-season Standards.

## Train recheck (as-of Over + Under simple)

| Id | Gate | Dir | Picks | PN | Nights | Hit | Night 95% | Note |
|---|---|---|---:|---:|---:|---:|---|---|
| UNDER_search | gap_l10>0 & line_above_mean & minutes_HIGH | UNDER | 131 | 77 | 29 | 67.9% | [57.3%, 74.9%] | clears BE3 mins |
| UNDER_simple | line_above_L10_mean & minutes_HIGH | UNDER | 1501 | 540 | 37 | 52.0% | [48.1%, 55.7%] | train |
| OVER_asof | L10>=8 & line_below_mode & opp_def_bottom10_asof | OVER | 84 | 50 | 24 | 53.6% | [39.8%, 66.0%] | train |
| OVER_snapshot_AUDIT_ONLY | L10>=8 & line_below_mode & opp_def_bottom10_SNAPSHOT | OVER | 113 | 65 | 28 | 66.4% | [55.7%, 76.9%] | lookahead snapshot — do not holdout; comparison only |

## Holdout (once)

| Id | Gate | Dir | Picks | PN | Nights | Hit | Night 95% | Verdict |
|---|---|---|---:|---:|---:|---:|---|---|
| UNDER_search | gap_l10>0 & line_above_mean & minutes_HIGH | UNDER | 30 | 20 | 8 | 83.3% | [60.0%, 91.9%] | FAIL |
| UNDER_simple | line_above_L10_mean & minutes_HIGH | UNDER | 395 | 123 | 24 | 65.1% | [59.7%, 71.1%] | PASS |
| OVER_asof | L10>=8 & line_below_mode & opp_def_bottom10_asof | OVER | 38 | 16 | 2 | 47.4% | [45.9%, 100.0%] | FAIL |

JSON: `H:\PropORACLE\data\reports\nba_standard_holdout_candidates_latest.json`

