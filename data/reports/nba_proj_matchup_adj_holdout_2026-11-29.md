# NBA matchup-adjusted projection holdout (2026-11-29)

Observe-only. Ticket `projection` / edge math unchanged.

## Setup

- Source: `data/retrain_dataset.csv` NBA rows with projection + actual
- n graded with proj: 5034 (scoring/combo 4163)
- 70/30 random split (seed 20261129): train 3489 / holdout 1545
- Layers tested on top of step7 L5/L10/season blend:
  1. prop-specific `stat_def_tier` + blended pace multiplier
  2. train residual offsets by tier (additive)
  3. hybrid = mult + 0.5 × residual

## Holdout

| Model | MAE | favor-side hit | corr(signed, hit) |
|---|---|---|---|
| Base projection | 3.697 | 0.614 | 0.241 |
| Tier+pace mult | 3.648 | 0.619 | 0.252 |
| Tier residual add | 3.613 | 0.664 | 0.250 |
| **Mult + 0.5×resid** | **3.577** | **0.651** | **0.257** |

Elite tier MAE: 4.717 → 4.564 (−0.153). Below Avg slightly worse on mult-only.

## Verdict

**Helps modestly.** Hybrid is the best of the three. Still not a ticket gate — improve display / ranking only until a larger as-of date-split clears a payout bar.

Wired as observe columns: `projection_with_matchup`, `proj_matchup_mult`, `proj_matchup_tier`, `proj_matchup_pace`.
