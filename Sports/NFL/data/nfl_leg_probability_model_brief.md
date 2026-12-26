# Cursor Brief: NFL Leg Probability Model (walk-forward baseline)

## Goal

Predict hit probability for every NFL leg, both sides. Ticket on probability instead of stacked gates. Prove it beats the current gate before it replaces anything.

## Step 1: Training data

Build `Sports/NFL/data/nfl_leg_training_rows.csv` from all graded weeks (W1 to latest).

- One row per unique player-game, prop, side, pick_type. Dedupe ladder rungs: keep the deepest L5=5 rung, or the rung closest to the median line.
- Skip VOID, NO_ACTUAL, DNP, and Demons.
- Label: hit (1/0).
- Explicit `prop_family` (pass / rush / receiving / sacks / tds / tackles / kicking / …) — no pass fallthrough for sacks/TDs/targets.
- `cover_pct` / `min_m_pct` from as-of L5 box window only; null when missing (never fake 0.0 from projection).
- `snap_l3` null for tackles/sacks/kicking and cache zeros.

## Step 2: Features

- `l5_hits`, `l10_hits`, `min_m_pct`, `cover_pct`
- `snap_l3` (null for kickers / tackles / sacks)
- `opp_d_tier` + `opp_d_axis` (correct D axis for the prop family)
- `not_elite_off`, `pace_tier`, `pick_type`
- `prop_side` = `prop_norm|side` interaction (required — additive prop+side cannot represent sacks UNDER vs OVER)

Do **not** use: DL run tier, combined DL tier, secondary tier.

## Step 3: Model

Logistic regression only. Over and Under as separate rows. `prop_side` one-hot is the interaction term.

## Step 4: Walk-forward

Train on weeks 1..N, score week N+1, repeat. Never score training rows. Save OOS to `nfl_leg_model_oos.csv`.

Also score a prop×side past-hit-rate baseline each fold for AUC comparison.

## Step 5: Report

`Sports/NFL/data/nfl_leg_model_report.md` — early vs W4+ diagnostic; ticketed calibration; model vs gate vs prop×side AUC; by family; direction.

## Rules fixed before results (revised)

- Ticket at p >= 0.75
- **Score / decide on W4+ only** (W2-3 is early-week noise)
- Calibration on the **ticketed set** (p>=0.75): |mean p − actual| ≤ 5pp, n≥30 (not the 70-80 bin alone)
- Replace gate only if OOS HR >= gate **and** volume >= 70% of gate **and** model AUC > prop×side baseline AUC
- W4+ clear is **provisional** until W9+ confirms — do not act on the post-hoc early split alone
- If bars still fail by W10, **shelve**
- Keep gate until then; packing tiebreaker only
- Bins under n=30 flagged thin (diagnostic)

## Next edges (priority)

1. **Line snapshots (live now)** — every NFL step1 already archives into `data/line_history.db`. Study: `Sports/NFL/scripts/study_nfl_line_movement.py`. Fill blank `game_date` via `scripts/line_history_archive.py --backfill-game-date --sport NFL`. Tue/Wed/Sat/Sun rescrapes thicken open→close paths.
2. **Count model** — Poisson on sacks / receptions / tackles_ast / fg_made: `Sports/NFL/scripts/nfl_leg_count_model.py`. Observe until it clears the same W4+/W9+ bars.
3. **Sharp line vs PP** — Odds API is out of credits (`OUT_OF_USAGE_CREDITS`). Cheap/free alternates to trial: **ParlayAPI** (1k free credits/mo, whole-sport props call) or EndzoneAPI / Playbook free tiers. Do not wire until a key is live.
4. **Game script + availability** — implied totals + injury/snap. step6b already falls back to ESPN totals when Odds API is dry; real totals + injury feed still blocked on (3).
