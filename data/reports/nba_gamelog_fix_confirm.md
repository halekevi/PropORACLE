# NBA game-log fix report (stop for review)

Rebuilt `data/game_logs/nba_player_games.parquet` (+ CSV) via `scripts/build_nba_game_log_table.py`. **No gate search run.**

## Row counts by phase

| Phase | Rows |
|---|---|
| REGULAR | 28,521 |
| PRESEASON | 3,192 |
| PLAYOFF | 1,937 |
| PLAYIN | 127 |
| **Total** | **33,777** |

Dropped: **63** All-Star (event IDs 401838140–143) · **25** blank-player zero-stat rows → `data/reports/nba_gamelog_blank_players_dropped.csv`.

## Phase / starter / L5 rules (in table meta)

- **PRESEASON:** `game_date <= 2025-10-20` or `2026-10-03..2026-10-16` (or season_window pre). Stays out of live L5/L10 use.
- **PLAYIN:** `2026-04-14..2026-04-17`. **PLAYOFF** from `04-18`.
- **starter_flag:** prior same-phase **played** L10 mean minutes `>= 28` (ESPN starter unused, ~7% fill). `role_tier` starter/rotation/bench; `minutes_tier` board bands LOW/MED/HIGH on the same avg. Cutoff written in `nba_player_games_meta.json`.
- **L5/L10:** same phase only; DNP (`minutes==0`) excluded; blank until 5/10 played same-phase games. `dnp_last10` counts 0-min among prior 10 listed same-phase rows.

## Missing graded rebound nights (~6.6%)

Window `2026-03-24..2026-10-20`, all pick types, unique player×date:

| | Nights | Missing (exact name) |
|---|---|---|
| All picks | 2,584 | **171 (6.6%)** ≈ WO 128/1,930 rate |
| Standard only | 1,449 | 104 |

**Exact-name miss causes (all picks):**

| Cause | Count |
|---|---|
| `name_key_mismatch` (Jr. / accent / `da` — resolved by `player_key`) | 156 |
| `graded_date_shift` (2026-05-14 graded → 2026-05-15 ESPN boxes; actuals match) | 15 |

**After `player_key` join:** **15** residual, all `graded_date_shift`. ESPN scoreboard for 2026-05-14 returns **0** events — not a missing pull. Full list: `data/reports/nba_gamelog_missing_graded_rebounds.json`.

## Checks

| Check | Result |
|---|---|
| Rest / B2B lookahead | **PASS** 32,982 checked, 0 mismatch (1 same-day pair: Darius Brown CLE 2026-02-24 double entry) |
| L5/L10 no-lookahead | **PASS** 4,000 sampled, 0 leak / 0 value mismatch |
| Graded Standard reb exact-date | **2,543 / 2,548** (5 ESPN↔PP `actual_value` conflicts) |
| Graded Standard pts | **3,823 / 3,825** |
| Graded Standard ast | **1,475 / 1,477** |

Mismatches are source conflicts (e.g. Amen Thompson 2026-03-10 ESPN reb 3 vs graded 4; a few 2026-10-23/25 rows). Boxes re-pulled for those dates; ESPN values unchanged. Table keeps ESPN.

## Sample

20 stratified rows → `data/reports/nba_gamelog_sample20.csv`.

---

**Stopped for review.** Gate search starts only after you sign off.
