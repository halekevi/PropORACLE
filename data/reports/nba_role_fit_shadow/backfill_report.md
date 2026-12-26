# NBA role-fit aligned UNDER backfill

Observe only. Not placed. Thresholds were not changed after seeing these results.

Window requested: 2026-10-29 through 2026-12-12.

Covered dates: 42 saved pre-tip step1 boards.

Skipped dates:
- 2026-11-03 — step1 empty
- 2026-11-26 — step1 empty
- 2026-12-09 — step1 empty

Boards were read from `H:\PropORACLE_main_cp\outputs\<date>\nba\step1_pp_props_today.csv`. Boxes came from the local ref DB. No PrizePicks request was made.

## Legs first

Promotion arm is pooled `rule4_applied`.

| Arm | Logged | Decided | Hits | Hit rate | Wilson 95% low | Clears 55.03% | Clears 57.74% |
|---|---:|---:|---:|---:|---:|---|---|
| rule4_applied | 106 | 103 | 47 | 45.63% | 36.34% | no | no |
| rule4_waived | 129 | 126 | 56 | 44.44% | 36.06% | no | no |

rule4_applied also logged 1 PUSH and 2 DNP. Those stay in the log and are not decided legs.

Per cell, rule4_applied, report only:

| Cell | Decided | Hits | Hit rate | Wilson low |
|---|---:|---:|---:|---:|
| Assists | 12 | 6 | 50.00% | 25.38% |
| Rebounds | 19 | 11 | 57.89% | 36.28% |
| Points | 72 | 30 | 41.67% | 30.99% |

Decided n is 103. The Wilson lower bound does not clear 55.03% or 57.74%. Flat 3x and 6x quotes are shown here and do not count as a met promotion bar.

## Slips second

Flat $20. Valid slip: at least 2 teams, at most 1 leg per player. 5-leg stays blocked. VOID_LOSS is a refund, net 0, and is not a decided win or loss.

rule4_applied:

| Slip | Slips | Decided | Win rate | Net | ROI | void_loss_ct |
|---|---:|---:|---:|---:|---:|---:|
| 2-leg 3x | 38 | 36 | 22.22% | -240 | -33.33% | 2 |
| 3-leg 6x | 19 | 19 | 15.79% | -20 | -5.26% | 0 |
| 4-leg 10x | 12 | 12 | 8.33% | -40 | -16.67% | 0 |

rule4_waived:

| Slip | Slips | Decided | Win rate | Net | ROI | void_loss_ct |
|---|---:|---:|---:|---:|---:|---:|
| 2-leg 3x | 49 | 47 | 23.40% | -280 | -29.79% | 2 |
| 3-leg 6x | 26 | 26 | 15.38% | -40 | -7.69% | 0 |
| 4-leg 10x | 15 | 15 | 13.33% | 100 | 33.33% | 0 |

## Forward

2026-12-13 local board, games not yet started: 0 qualifying legs. Of 35 upcoming Standard Points/Rebounds/Assists faces, 34 missed card-window L5 UNDER 5/5 and 1 failed role rank top 3. 2026-12-14 has no saved step1 board. Forward log is separate from the backfill log.

Logs:
- `data/reports/nba_role_fit_shadow/backfill_legs.jsonl`
- `data/reports/nba_role_fit_shadow/backfill_slips.jsonl`
- `data/reports/nba_role_fit_shadow/forward_legs.jsonl`
