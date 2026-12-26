# Step 0 — Box-score feasibility + existing history (2026-10-31)

Owner: Cursor. Review before Step 4 gate search.

## Provider decision

**Primary provider: ESPN**, already wired through `scripts/build_boxscore_ref.py` → `data/cache/proporacle_ref.db` for basketball/hockey/soccer, plus sport-specific ESPN caches for football and MLB gamelog in the same DB.

One provider family (ESPN) covers every sport we currently bet **except tennis**, which is match-level (Sackmann / ESPN scoreboard), not minutes-based. Tennis stays on a **different table shape** (match rows, not player-minutes).

## Sport coverage

| Sport | Source | Minutes / PT | Coverage now | Verdict |
|---|---|---|---|---|
| **NBA** | `proporacle_ref.nba` (ESPN) | `minutes` 99.7%, `starter`, `season_window` | 33.8k rows, 2025-10-10 → 2026-10-30 | **GO — build first** |
| **WNBA** | `proporacle_ref.wnba` | `minutes` 99.8% | 13.6k rows, 2025-05-02 → 2026-10-19 | GO (after NBA method clears) |
| **NHL** | `proporacle_ref.nhl` | `toi` 97.5% | 24k rows, 2026-02-25 → 2026-10-21 | GO (needs backfill + regrade already done) |
| **Soccer** | `proporacle_ref.soccer` | `minutes_played` **56.6%** | 119k rows, 2019 → 2026-10-30 | **CONDITIONAL** — fill minutes gaps before gate search |
| **MLB** | `proporacle_ref.mlb_gamelog` | N/A (stat_value per prop) | 905k rows, 2025-03-19 → 2026-10-19 | GO (pitcher IP / hitter PA as PT proxies later) |
| **NFL** | `Sports/NFL/data/cache/nfl_boxscore_cache.csv` | `MIN` **100%** | 18.2k rows, 2025-09-05 → 2026-09-18 | GO |
| **CFB** | `Sports/CFB/data/cache/cfb_boxscore_cache.csv` | `MIN` **100%** | 62.3k rows, 2024-08-29 → 2026-01-20 | GO (refresh needed for 2026 fall weeks) |
| **CBB** | `proporacle_ref.cbb` schema ready | minutes col | **0 rows** | Drop from this wave until backfilled |
| **Tennis** | ESPN scoreboard + Sackmann | no minutes | match stats | **Separate schema**; not the player-game minutes table |

**Dropped from this wave:** CBB (empty). Tennis uses a match log, not this minutes game-log design.

## Existing history check (does **not** replace game logs)

| Asset | What it is | Useful for game-log? |
|---|---|---|
| `data/retrain_dataset*.csv` | **Prop legs** (board faces + grade), not one-row-per-game | No — NBA goblin-clean has 147k rows but only **7,663** unique player-games |
| `data/accuracy_tracking.db` | Aggregate hit-rate slices (`daily_accuracy`, `accuracy_slices`) | No — no per-game stats |
| `proporacle_ref.db` | **Real game logs** (NBA/WNBA/NHL/soccer/MLB) | **Yes — primary Step 2 input** |

`minutes_tier` / `clean_minutes` on retrain files are board features, not full game logs.

## Step 1 status (already done this session)

- Regrade report: `data/reports/regrade_voids_latest.md`
- Flips: NHL FO%/SV% + soccer DNP absences; tennis unchanged
- Spot-check: 10/10 correct
- CFB copied-actuals quarantine path (`data/quarantine/cfb_actuals_copied/`) is wired in `build_cfb_master_tape._find_actuals` and **does not exist on disk** right now — nothing to exclude; stays out of the live `outputs/<date>/` path

## Forward tracking (running)

- **CFB** pre-tip re-frozen 2026-10-31 from `step5b_cfb.csv` → `data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/` (6,349 faces). Spread/total/open_line still empty on CFB source (not on that board).
- **NFL** freeze before 1 PM ET Sunday 2026-11-01 when Sunday step8/step5 is ready.

## Step 2 NBA deliverable (this wave)

- Builder: `scripts/build_nba_game_log_table.py`
- Outputs: `data/game_logs/nba_player_games.parquet` (+ csv, meta, raw pull stamp, lookahead test JSON)
- Phase: `season_window` when present; else calendar Apr 15–Jun 30 → PLAYOFF (window was null on ~94% of rows)
- Spread/total joined from `game_lines.db` where present (~22% overall; denser Mar–Jun 2026)
- Lookahead test on `rest_days` / `back_to_back`: **PASS** (0 mismatches / 33k checks)
- Gate search (Steps 4–5) waits for Claude review of this table. Do **not** widen past NBA until HOLDOUT behaves.
