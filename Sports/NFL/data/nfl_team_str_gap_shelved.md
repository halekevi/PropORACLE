# Team-strength gap — shelved (2026-11-01)

## Verdict

Do **not** gate `rush_attempts` / `rushing_yards` OVER on `team_str_gap`.
Rush Overs stay off tickets.

## Why

| Cell | Result |
|---|---|
| rush_attempts OVER Standard | Base ~47%; gap → 50–54% (still coin-flip) |
| rush_attempts OVER Goblin | Gap did nothing; holdout 48–50% |
| rushing_yards OVER Standard | Holdout 65–68% (n=31–42) but choose 43–47% below base → noise |
| rushing_yards OVER Goblin | Gap added nothing beyond L5=5 |

Quintile splits by strength gap were non-monotonic (not the rising pattern script would produce).

## Leakage

Training used a **full-season rank snapshot**. Week-3 legs are scored with games
played after them. That can inflate the gap. Retry only with:

1. Ranks as they stood **before each slate**, or
2. Spreads / implied team totals (Odds API), when credits return.

A filter still needs choose + holdout lift (holdout n≥15), then the same
W9–W11 pooled promotion rule with **pre-slate** ranks — even then observe-only
until that clears.

## Sanity (kept)

- Gap **would** flag Taylor (weaker team / script).
- Gap **misses** Jones (role / snaps / depth chart) — expected.

## Code

- Columns remain on `nfl_leg_training_rows.csv` (builder: `build_nfl_leg_training_rows.py`).
- Gap filters removed from active `scan_nfl_prop_filters.py` candidates.
