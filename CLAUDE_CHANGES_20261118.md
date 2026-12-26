# Changes made by Claude (Nov 15-18, 2026) - for Cursor

## Edited existing files (backups beside each)
- scripts/wo_append_tennis_espn_to_gamelog.py (.bak_20261115): added drop_duplicates(["event_id","player_key"], keep="first") after base-key filter. scripts/claude_tennis_dedup.py deduped tennis parquet/csv logs (.bak_20261115).
- PropORACLE_main_cp/scripts/step7b_edge_score.py (.bak_20261116): empty feature columns now WARN and fill 0.0 instead of aborting (affects every sport using 7b). Removed `return False`.
- PropORACLE_main_cp/scripts/run_nba_late_fetch.ps1 (.bak_20261116): WNBA and MLB fetch skipped when MM-DD < 03-15 or > 11-05 (override: env PROPORACLE_FORCE_ALL_SPORTS=1). Confirmed in Nov 17 logs.
- scripts/claude_grade_day.py (.bak_20261118): optional 2nd arg TAG reads tiered_all_<day><TAG>.xlsx and writes graded_ours_<day><TAG>.csv.

## New scripts (scripts/, all claude_*.py, read-only except outputs/)
- claude_ab_snapshot.py <day>: run after EVERY NBA fetch; saves outputs/tiered_all_<day>_snap_<HHMM>.xlsx + raw board to data/cache/board_archive/<day>/ab_NBA_<HHMM>.csv. Plan: run daily through Fri 2026-11-27.
- claude_line_change_log.py <day>: first vs last snap of day -> outputs/line_changes_<day>.xlsx and outputs/line_change_log.csv (Against/For/Removed/New/Same, gate_pass flag). Night snaps (HHMM>=1200) sort BEFORE morning snaps.
- claude_fetch_compare.py <day>: grades first and last snap separately, appends outputs/fetch_ab_log.csv, prints pooled hit rates and same-line vs moved-line split.
- claude_l5_gap_rank.py <day>: L5 5/5 or 4/5 ranked by gap and gap in SD (Goblin/Demon/Standard sheets).
- claude_season_consistency.py: grades every saved board 2026-10-13..11-17 vs box scores -> outputs/season_graded_rows.csv, season_consistency.csv. (1-per-day version season_graded_rows_1perday.csv made inline: Goblin = highest rung per player-prop-day, Standard = last line.)

## Key findings to respect
- Walk-forward test: "consistent" Goblin players legs hit 64.03% vs 57.97% board baseline; Standard shows NO persistence (49.76% vs 50.00%). Break-even needs about 77% (2-leg 1.30x) to 71% (3-leg 1.40x).
- Gate-pass picks that moved overnight were line moves (e.g. Mara/Larsson Goblin 4.5 to 5.5, Durant 14.5 to 16.5), not removals.
- 2-leg Goblin pays about 1.30x; payout ladder data in ui_runner/data/payout_ladder_live_cdp.json (WNBA/MLB only).

## Open bugs / not fixed
- Pipeline 6a/6d resolve wrong default DB ("no such table: nba"); manual runs need --db H:\PropORACLE\data\cache\proporacle_ref.db.
- NBA step8 (Sports\NBA\scripts\step8_add_direction_context.py) hung once.
- claude_all_props_xlsx.py needs an NHL file and fails; claude_pace_flag.py depends on its workbook.
- claude_cbb_today.py crashes if CBB board empty.
- Soccer pass-attempt grading marks all 112 rows as misses with bad actuals; no passing history.
- Game lines (spreads/Favorite) missing: run scripts/fetch_game_lines.py on the PC.
- PrizePicks IP block (DataDome 403): scheduled refresh tasks (Refresh 1030AM/430PM), DayAhead and Daily 1AM/8AM were to be disabled; confirm in Task Scheduler. PS 5.1 parse errors on em-dashes are encoding only (tasks run in pwsh 7).
