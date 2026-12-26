# NBA Standard — forward-tracking registry (locked 2026-10-31)

**Flags, not drops.** Do not gate, drop, or ticket from these alone.

## Dead
- **Over** `L10>=8 & line_below_mode & opp_def_bottom10` — snapshot 66% was lookahead; as-of train 53.6% / holdout 47.4%.

## Flags (log RS vs playoffs separately when grading)
| Id | Gate | Train | Holdout |
|---|---|---|---|
| UNDER_search | `gap_l10>0 & line_above_mean & minutes_HIGH` | 67.9% n=131 | 83.3% n=30 (too thin) |
| UNDER_simple | `line_above_L10_mean & minutes_HIGH` | 52.0% n=1,501 (fail train) | 65.1% n=395 (playoff-heavy holdout) |

## RS forward bar (unchanged 55% night-CI idea)
A flag clears only with **≥100 regular-season picks over ≥5 nights** and night-cluster 95% **low ≥ 55%**. Until then: watch list.

## Tonight
Regular-season slate → **skip NBA Standard tickets.** Simple Under’s RS evidence is ~52% (below 3-pick need). Extra L5/L10 cuts on today’s Unders were untested.

No further Standard gate tuning on this split — need more RS games.
