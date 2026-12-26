# NFL prop backfill inventory

## Do we have pre-season / 2025 PrizePicks boards?

**No.** `data/line_history.db` NFL rows start `2026-09-19`. Zero 2025 NFL fetched_at / game_date. Sports/NFL step1 archives on disk: two files (`2026-06-01`, `2026-09-27`). No NFL Odds API / line_movement caches.

August graded_nfl folders on main_cp are thin preseason (20–189 rows) and are not RS PrizePicks boards. Sportsbook lines as a PP stand-in would be rough-check only — not recommended for filter locks.

## Graded rows in the fixed training file

Rows: **6032**. Weeks: [1, 2, 3, 4, 5, 6, 7, 8, 9].

| Prop | n | Max week | Notes |
|---|---:|---:|---|
| receiving_yards | 949 | 9 | scannable (≥80) |
| receptions | 767 | 9 | scannable (≥80) |
| tackles_ast | 515 | 9 | scannable (≥80) |
| rushing_yards | 427 | 9 | scannable (≥80) |
| fantasy_score | 404 | 3 | scannable (≥80) |
| longest_reception | 332 | 3 | scannable (≥80) |
| sacks | 306 | 8 | scannable (≥80) |
| rec_targets | 284 | 9 | scannable (≥80) |
| rush_attempts | 234 | 9 | scannable (≥80) |
| anytime_tds | 215 | 8 | scannable (≥80) |
| kicking_points | 170 | 9 | scannable (≥80) |
| longest_rush | 136 | 3 | scannable (≥80) |
| passing_yards | 128 | 8 | scannable (≥80) |
| player_touchdowns | 116 | 2 | scannable (≥80) |
| pass_attempts | 108 | 8 | scannable (≥80) |
| pass_completions | 104 | 8 | scannable (≥80) |
| fg_made | 104 | 9 | scannable (≥80) |
| rush_rec_yds | 93 | 3 | scannable (≥80) |
| passing_tds | 93 | 8 | scannable (≥80) |
| yards_on_first_reception | 83 | 3 | scannable (≥80) |
| longest_completion | 64 | 3 |  |
| pass_rush_yds | 64 | 3 |  |
| int | 51 | 8 | watch — need ~80 (likely W10–11) |
| rush_yards_per_carry | 35 | 3 | too thin |
| yards_on_first_rush_attempt | 35 | 3 | too thin |
| rush_yards_in_first_5_attempts | 35 | 3 | too thin |
| completion_percentage | 31 | 3 | too thin |
| punts | 28 | 3 | too thin |
| sacks_taken | 24 | 3 | too thin |
| punts_inside_20 | 24 | 3 | too thin |
| rush_tds | 23 | 8 | too thin |
| halves_with_25_receiving_yards | 6 | 2 | too thin |
| completions_in_first_10_pass_attempts | 6 | 3 | too thin |
| halves_with_25_rush_yards | 6 | 2 | too thin |
| quarters_with_5_rush_yards | 6 | 2 | too thin |
| quarters_with_5_receiving_yards | 5 | 2 | too thin |
| quarters_with_1_reception | 5 | 2 | too thin |
| pass_rush_rec_tds | 5 | 3 | too thin |
| halves_with_100_pass_yards | 4 | 3 | too thin |
| quarters_with_25_pass_yards | 3 | 2 | too thin |
| receiving_yards_in_first_2_receptions | 3 | 2 | too thin |
| rec_tds | 1 | 7 | too thin |

## Timeline

- **Backfill:** not available from saved PP boards (one session cannot invent them).
- **New weeks:** ~700 graded rows/week all props; thin chips reach n=80 ~W10–11.
- **W9 grades** exist on main_cp (2026-10-29+) — included when training max_week≥9. Locked filters are judged on W9+ only.

