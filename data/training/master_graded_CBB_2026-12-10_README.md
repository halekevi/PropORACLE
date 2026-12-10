# CBB master graded props

Built: 2026-12-10T09:42:43-05:00
File: `master_graded_CBB_2026-12-10.parquet`

## Row identity
One row per `(player, prop, line, pick_type, side, game_date)`.
Goblin/Demon: OVER only. Standard: OVER and UNDER.

## Leakage rule
L5/L10/L20, season average, season hit rate, minutes/TOI, volume, rest, and opponent ranks use only games with `game_date` **strictly before** the prop date.

## Column coverage
| column | filled | share |
|---|---:|---:|
| game_date | 49,054 | 100.0% |
| line | 49,054 | 100.0% |
| projection_id | 49,054 | 100.0% |
| actual | 49,054 | 100.0% |
| hit | 48,918 | 99.7% |
| push | 49,054 | 100.0% |
| void | 49,054 | 100.0% |
| feature_key | 49,054 | 100.0% |
| pp_board | 49,054 | 100.0% |
| l5_hits | 46,417 | 94.6% |
| l5_n | 46,421 | 94.6% |
| l10_hits | 46,417 | 94.6% |
| l10_n | 46,421 | 94.6% |
| l20_hits | 46,417 | 94.6% |
| l20_n | 46,421 | 94.6% |
| l5_avg | 46,421 | 94.6% |
| l10_avg | 46,421 | 94.6% |
| gap | 46,421 | 94.6% |
| l5_sd | 46,421 | 94.6% |
| gap_sd | 43,499 | 88.7% |
| season_hits | 46,417 | 94.6% |
| season_n | 46,421 | 94.6% |
| season_avg | 46,421 | 94.6% |
| season_hit_rate | 46,417 | 94.6% |
| minutes_l5_avg | 46,421 | 94.6% |
| starter_l5_rate | 46,421 | 94.6% |
| days_rest | 46,421 | 94.6% |
| b2b_flag | 49,054 | 100.0% |
| opp_days_rest | 45,499 | 92.8% |
| opp_b2b_flag | 45,499 | 92.8% |
| team_off_rank | 46,452 | 94.7% |
| opp_stat_def_rank | 45,499 | 92.8% |
| opp_def_rank | 45,499 | 92.8% |
| team_net_l10 | 46,452 | 94.7% |
| team_power | 46,452 | 94.7% |
| opp_power | 45,499 | 92.8% |
| matchup_gap | 45,259 | 92.3% |
| team_pace_l10 | 46,452 | 94.7% |
| spread | 0 | 0.0% |
| total | 0 | 0.0% |
| team_spread | 0 | 0.0% |
| first_line | 41,174 | 83.9% |
| last_line | 41,174 | 83.9% |
| n_fetches | 41,174 | 83.9% |
| line_move | 41,174 | 83.9% |
| line_moved | 49,054 | 100.0% |

## Prop categories

### Scoring (points-type)

- Points (`points`): 9,336 rows
- Pts+Rebs+Asts (`pra`): 6,666 rows
- Pts+Rebs (`pts+reb`): 5,042 rows
- Assists (`assists`): 4,602 rows
- Pts+Asts (`pts+ast`): 4,302 rows
- Rebs+Asts (`reb+ast`): 1,415 rows
- Fantasy Score (`fantasy`): 1,396 rows

### Other props

- Rebounds (`rebounds`): 6,842 rows
- 3-PT Made (`threes`): 3,884 rows
- Steals (`steals`): 2,661 rows
- Turnovers (`turnovers`): 942 rows
- Blocked Shots (`blocks`): 833 rows
- Double-Double (`double_double`): 564 rows
- Blks+Stls (`stocks`): 561 rows
- Triple-Double (`triple_double`): 8 rows

## Counts
- total rows: **49,054**

### by season_tag × pick_type
- board / Demon: 22,894
- board / Goblin: 12,740
- board / Standard: 13,420

## Notes
- CBB box is proporacle_ref.db cbb (minutes, starter, shooting). Pace is own points L10 plus points allowed L10.
- starter_l5_rate uses a top-5 minutes proxy because the cbb starter column is null.
- The box starts 2026-11-02. Earlier rows use prior graded actuals of the same prop, still strictly before the prop date.
- Dropped 20,579 rows with no prop category (blank or unmapped labels).
- Graded-export actuals are replaced with the same-day box stat. Regraded 0. Dropped 8,194 with no box line.
- line_move is first-to-last pre-tip line on one projection_id. Unmatched ids stay null.
- opp_stat_def_rank is day-as-of L10 of this stat allowed (1 = stingiest). opp_def_rank is the scoring stat.
- team_power is L10 score for minus L10 score allowed. It is not a market power rating.
- Spread/total come from game_lines_history when that sport is in the file. Home-relative spread.
