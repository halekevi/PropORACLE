# L5 mismatch causes (PRE-PATCH) — 2026-10-31

PRE-PATCH board vs game-log L5. Cause tags are hypotheses — PrizePicks card last-5 is the ground truth. Do not patch board from log.

## NHL
- Mismatch **100/147** (68.0%)
- Cause counts: `{'log_hotter_than_board_or_board_stale_line': 28, 'suspect_log_includes_zero_games_board_excludes': 3, 'one_game_disagreement_window_or_value': 40, 'board_hotter_than_log_window_or_missing_log_games': 16, 'suspect_board_padded_or_log_missing_easy_overs': 13}`

1. **Jacob Trouba** UNDER shots_on_goal 1.5 — board L5=3 · log L5=5 · tag=`log_hotter_than_board_or_board_stale_line`
   - log values: [1.0, 1.0, 0.0, 1.0, 0.0]
   - box window: 2026-10-20=1.0 toi=23.1; 2026-10-22=1.0 toi=23.8; 2026-10-24=0.0 toi=23.5; 2026-10-27=1.0 toi=24.6; 2026-10-29=0.0 toi=24.0
2. **Filip Hronek** UNDER shots_on_goal 1.5 — board L5=4 · log L5=3 · tag=`suspect_log_includes_zero_games_board_excludes`
   - log values: [0.0, 0.0, 1.0, 2.0, 3.0]
   - box window: 2026-10-20=0.0 toi=27.0; 2026-10-22=0.0 toi=24.4; 2026-10-25=1.0 toi=25.6; 2026-10-27=2.0 toi=27.1; 2026-10-29=3.0 toi=27.1
3. **Ridly Greig** UNDER shots_on_goal 1.5 — board L5=4 · log L5=3 · tag=`one_game_disagreement_window_or_value`
   - log values: [1.0, 2.0, 2.0, 1.0, 0.0]
   - box window: 2026-10-21=1.0 toi=17.1; 2026-10-22=2.0 toi=19.1; 2026-10-24=2.0 toi=19.4; 2026-10-27=1.0 toi=15.9; 2026-10-29=0.0 toi=19.4
4. **Jake Sanderson** UNDER shots_on_goal 2.5 — board L5=5 · log L5=3 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [4.0, 2.0, 2.0, 4.0, 1.0]
   - box window: 2026-10-21=4.0 toi=22.6; 2026-10-22=2.0 toi=26.1; 2026-10-24=2.0 toi=23.9; 2026-10-27=4.0 toi=26.6; 2026-10-29=1.0 toi=29.3
5. **Martin Necas** UNDER shots_on_goal 2.5 — board L5=5 · log L5=3 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [2.0, 3.0, 1.0, 0.0, 4.0]
   - box window: 2026-10-19=2.0 toi=17.7; 2026-10-20=3.0 toi=19.1; 2026-10-23=1.0 toi=16.5; 2026-10-25=0.0 toi=19.1; 2026-10-28=4.0 toi=19.6
6. **Anton Frondell** UNDER shots_on_goal 1.5 — board L5=3 · log L5=4 · tag=`one_game_disagreement_window_or_value`
   - log values: [1.0, 1.0, 2.0, 1.0, 0.0]
   - box window: 2026-10-17=1.0 toi=12.7; 2026-10-23=1.0 toi=14.1; 2026-10-25=2.0 toi=16.8; 2026-10-27=1.0 toi=15.5; 2026-10-29=0.0 toi=11.7
7. **Easton Cowan** OVER points 0.5 — board L5=4 · log L5=5 · tag=`one_game_disagreement_window_or_value`
   - log values: [3.0, 1.0, 1.0, 1.0, 1.0]
   - box window: 2026-10-20=3.0 toi=13.6; 2026-10-22=1.0 toi=16.8; 2026-10-24=1.0 toi=15.3; 2026-10-26=1.0 toi=15.5; 2026-10-28=1.0 toi=19.1
8. **Emil Heineman** UNDER shots_on_goal 1.5 — board L5=3 · log L5=2 · tag=`suspect_log_includes_zero_games_board_excludes`
   - log values: [0.0, 6.0, 0.0, 4.0, 2.0]
   - box window: 2026-10-20=0.0 toi=14.5; 2026-10-22=6.0 toi=17.1; 2026-10-25=0.0 toi=15.0; 2026-10-27=4.0 toi=18.0; 2026-10-29=2.0 toi=17.1
9. **Brandt Clarke** UNDER shots_on_goal 1.5 — board L5=2 · log L5=4 · tag=`log_hotter_than_board_or_board_stale_line`
   - log values: [2.0, 1.0, 1.0, 1.0, 0.0]
   - box window: 2026-10-22=2.0 toi=19.9; 2026-10-24=1.0 toi=20.0; 2026-10-26=1.0 toi=20.2; 2026-10-27=1.0 toi=22.3; 2026-10-29=0.0 toi=11.6
10. **Alex Laferriere** UNDER shots_on_goal 2.5 — board L5=4 · log L5=3 · tag=`one_game_disagreement_window_or_value`
   - log values: [2.0, 0.0, 2.0, 5.0, 7.0]
   - box window: 2026-10-22=2.0 toi=22.3; 2026-10-24=0.0 toi=21.5; 2026-10-26=2.0 toi=18.3; 2026-10-27=5.0 toi=20.4; 2026-10-29=7.0 toi=22.3
11. **Adam Fantilli** UNDER hits 2.5 — board L5=4 · log L5=2 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [0.0, 2.0, 3.0, 3.0, 5.0]
   - box window: 2026-10-18=0.0 toi=21.3; 2026-10-20=2.0 toi=21.4; 2026-10-24=3.0 toi=19.2; 2026-10-27=3.0 toi=20.8; 2026-10-29=5.0 toi=22.3
12. **Valeri Nichushkin** UNDER shots_on_goal 1.5 — board L5=3 · log L5=4 · tag=`one_game_disagreement_window_or_value`
   - log values: [1.0, 0.0, 2.0, 1.0, 1.0]
   - box window: 2026-10-18=1.0 toi=16.6; 2026-10-20=0.0 toi=12.4; 2026-10-24=2.0 toi=17.2; 2026-10-27=1.0 toi=16.8; 2026-10-29=1.0 toi=18.0
13. **Nazem Kadri** UNDER shots_on_goal 2.5 — board L5=2 · log L5=4 · tag=`log_hotter_than_board_or_board_stale_line`
   - log values: [1.0, 2.0, 1.0, 3.0, 2.0]
   - box window: 2026-10-19=1.0 toi=21.3; 2026-10-20=2.0 toi=21.6; 2026-10-23=1.0 toi=15.1; 2026-10-25=3.0 toi=16.7; 2026-10-28=2.0 toi=15.1
14. **Anthony Cirelli** UNDER shots_on_goal 1.5 — board L5=4 · log L5=3 · tag=`one_game_disagreement_window_or_value`
   - log values: [1.0, 2.0, 1.0, 2.0, 1.0]
   - box window: 2026-10-17=1.0 toi=17.1; 2026-10-20=2.0 toi=10.5; 2026-10-23=1.0 toi=17.3; 2026-10-24=2.0 toi=19.8; 2026-10-29=1.0 toi=19.0
15. **David Pastrnak** UNDER shots_on_goal 3.5 — board L5=1 · log L5=4 · tag=`log_hotter_than_board_or_board_stale_line`
   - log values: [0.0, 3.0, 5.0, 1.0, 3.0]
   - box window: 2026-10-20=0.0 toi=21.7; 2026-10-22=3.0 toi=16.6; 2026-10-24=5.0 toi=20.4; 2026-10-27=1.0 toi=22.6; 2026-10-29=3.0 toi=21.5
16. **Philip Broberg** UNDER shots_on_goal 1.5 — board L5=3 · log L5=2 · tag=`one_game_disagreement_window_or_value`
   - log values: [6.0, 3.0, 1.0, 6.0, 1.0]
   - box window: 2026-10-20=6.0 toi=23.7; 2026-10-22=3.0 toi=22.9; 2026-10-24=1.0 toi=24.6; 2026-10-27=6.0 toi=26.2; 2026-10-29=1.0 toi=25.9
17. **Dylan Cozens** UNDER hits 3.0 — board L5=3 · log L5=2 · tag=`one_game_disagreement_window_or_value`
   - log values: [2.0, 1.0, 5.0, 4.0, 4.0]
   - box window: 2026-10-21=2.0 toi=18.4; 2026-10-22=1.0 toi=17.3; 2026-10-24=5.0 toi=16.8; 2026-10-27=4.0 toi=17.5; 2026-10-29=4.0 toi=17.5
18. **William Nylander** UNDER shots_on_goal 2.5 — board L5=1 · log L5=2 · tag=`one_game_disagreement_window_or_value`
   - log values: [2.0, 1.0, 3.0, 4.0, 3.0]
   - box window: 2026-10-20=2.0 toi=17.9; 2026-10-22=1.0 toi=20.2; 2026-10-24=3.0 toi=16.0; 2026-10-26=4.0 toi=19.2; 2026-10-28=3.0 toi=22.2
19. **Bo Horvat** UNDER faceoffs_won 10.0 — board L5=5 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [11.0, 11.0, 7.0, 11.0, 11.0]
   - box window: 2026-10-20=11.0 toi=21.6; 2026-10-22=11.0 toi=21.6; 2026-10-25=7.0 toi=19.3; 2026-10-27=11.0 toi=26.1; 2026-10-29=11.0 toi=20.9
20. **Kiefer Sherwood** UNDER shots_on_goal 1.5 — board L5=4 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [2.0, 3.0, 5.0, 3.0, 3.0]
   - box window: 2026-10-20=2.0 toi=16.2; 2026-10-22=3.0 toi=18.6; 2026-10-24=5.0 toi=14.9; 2026-10-27=3.0 toi=16.0; 2026-10-29=3.0 toi=18.0

## NFL
- Mismatch **1/4** (25.0%)
- Cause counts: `{'one_game_disagreement_window_or_value': 1}`

1. **Tucker Kraft** OVER receptions 4.5 — board L5=3 · log L5=4 · tag=`one_game_disagreement_window_or_value`
   - log values: [6.0, 5.0, 5.0, 4.0, 6.0]
   - box window: 2026-10-04=6.0 min=1.0; 2026-10-11=5.0 min=1.0; 2026-10-19=5.0 min=1.0; 2026-10-25=4.0 min=1.0; 2026-10-30=6.0 min=1.0

## TENNIS
- Mismatch **233/296** (78.7%)
- Cause counts: `{'one_game_disagreement_window_or_value': 46, 'board_hotter_than_log_window_or_missing_log_games': 129, 'log_hotter_than_board_or_board_stale_line': 56, 'suspect_board_padded_or_log_missing_easy_overs': 2}`

1. **Storm Hunter** OVER total games won 6.5 — board L5=1 · log L5=0 · tag=`one_game_disagreement_window_or_value`
   - log values: [4.0, 4.0, 4.0, 4.0, 4.0]
   - box window: 2026-10-03=4.0 void=0 score=; 2026-10-03=4.0 void=0 score=; 2026-10-03=4.0 void=0 score=; 2026-10-03=4.0 void=0 score=; 2026-10-03=4.0 void=0 score=
2. **Toby Samuel** OVER total games 39.5 — board L5=1 · log L5=0 · tag=`one_game_disagreement_window_or_value`
   - log values: [22.0, 22.0, 22.0, 22.0, 22.0]
   - box window: 2026-10-20=22.0 void=0 score=; 2026-10-20=22.0 void=0 score=; 2026-10-20=22.0 void=0 score=; 2026-10-20=22.0 void=0 score=; 2026-10-20=22.0 void=0 score=
3. **Toby Samuel** OVER total games won 20.5 — board L5=1 · log L5=0 · tag=`one_game_disagreement_window_or_value`
   - log values: [9.0, 9.0, 9.0, 9.0, 9.0]
   - box window: 2026-10-20=9.0 void=0 score=; 2026-10-20=9.0 void=0 score=; 2026-10-20=9.0 void=0 score=; 2026-10-20=9.0 void=0 score=; 2026-10-20=9.0 void=0 score=
4. **Rei Sakamoto** OVER total games 39.5 — board L5=1 · log L5=0 · tag=`one_game_disagreement_window_or_value`
   - log values: [18.0, 18.0, 18.0, 18.0, 18.0]
   - box window: 2026-10-20=18.0 void=0 score=; 2026-10-20=18.0 void=0 score=; 2026-10-20=18.0 void=0 score=; 2026-10-20=18.0 void=0 score=; 2026-10-20=18.0 void=0 score=
5. **Rei Sakamoto** OVER total games won 20.5 — board L5=1 · log L5=0 · tag=`one_game_disagreement_window_or_value`
   - log values: [6.0, 6.0, 6.0, 6.0, 6.0]
   - box window: 2026-10-20=6.0 void=0 score=; 2026-10-20=6.0 void=0 score=; 2026-10-20=6.0 void=0 score=; 2026-10-20=6.0 void=0 score=; 2026-10-20=6.0 void=0 score=
6. **Juncheng Shang** OVER total games 38.5 — board L5=5 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [20.0, 39.0, 30.0, 18.0, 16.0]
   - box window: 2026-01-05=20.0 void=0 score=6-1 7-6(2); 2026-01-19=39.0 void=0 score=6-4 6-7(2) 6-4 6-0; 2026-01-19=30.0 void=0 score=7-6(6) 6-2 6-3; 2026-02-16=18.0 void=0 score=6-4 6-2; 2026-02-23=16.0 void=0 score=6-1 6-3
7. **Juncheng Shang** OVER total games 38.5 — board L5=5 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [20.0, 39.0, 30.0, 18.0, 16.0]
   - box window: 2026-01-05=20.0 void=0 score=6-1 7-6(2); 2026-01-19=39.0 void=0 score=6-4 6-7(2) 6-4 6-0; 2026-01-19=30.0 void=0 score=7-6(6) 6-2 6-3; 2026-02-16=18.0 void=0 score=6-4 6-2; 2026-02-23=16.0 void=0 score=6-1 6-3
8. **Dalibor Svrcina** OVER total games 38.5 — board L5=2 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [17.0, 17.0, 17.0, 17.0, 17.0]
   - box window: 2026-10-12=17.0 void=0 score=; 2026-10-12=17.0 void=0 score=; 2026-10-12=17.0 void=0 score=; 2026-10-12=17.0 void=0 score=; 2026-10-12=17.0 void=0 score=
9. **Xiyu Wang** OVER total games won 6.5 — board L5=5 · log L5=4 · tag=`one_game_disagreement_window_or_value`
   - log values: [12.0, 5.0, 12.0, 13.0, 9.0]
   - box window: 2025-10-20=12.0 void=0 score=6-3 2-6 6-3; 2025-10-27=5.0 void=0 score=6-1 6-4; 2026-05-25=12.0 void=0 score=6-3 6-1; 2026-05-25=13.0 void=0 score=6-3 7-5; 2026-05-25=9.0 void=0 score=6-3 7-6(4)
10. **Yibing Wu** OVER total games 39.0 — board L5=5 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [20.0, 21.0, 21.0, 30.0, 30.0]
   - box window: 2026-02-23=20.0 void=0 score=7-6(4) 6-1; 2026-03-18=21.0 void=0 score=6-2 7-6(3); 2026-03-30=21.0 void=0 score=7-6(6) 6-2; 2026-05-25=30.0 void=0 score=7-5 6-2 6-4; 2026-05-25=30.0 void=0 score=6-4 6-4 6-4
11. **Dino Prizmic** OVER total games 37.5 — board L5=4 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [29.0, 29.0, 29.0, 29.0, 29.0]
   - box window: 2026-10-21=29.0 void=0 score=; 2026-10-21=29.0 void=0 score=; 2026-10-21=29.0 void=0 score=; 2026-10-21=29.0 void=0 score=; 2026-10-21=29.0 void=0 score=
12. **Tommy Paul** OVER total games 33.5 — board L5=5 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [23.0, 23.0, 23.0, 23.0, 23.0]
   - box window: 2026-10-30=23.0 void=0 score=; 2026-10-30=23.0 void=0 score=; 2026-10-30=23.0 void=0 score=; 2026-10-30=23.0 void=0 score=; 2026-10-30=23.0 void=0 score=
13. **Terence Atmane** OVER total games 39.5 — board L5=4 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [20.0, 20.0, 20.0, 20.0, 20.0]
   - box window: 2026-10-23=20.0 void=0 score=; 2026-10-23=20.0 void=0 score=; 2026-10-23=20.0 void=0 score=; 2026-10-23=20.0 void=0 score=; 2026-10-23=20.0 void=0 score=
14. **Alexander Bublik** OVER total games 38.5 — board L5=2 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [36.0, 36.0, 36.0, 36.0, 36.0]
   - box window: 2026-10-23=36.0 void=0 score=; 2026-10-23=36.0 void=0 score=; 2026-10-23=36.0 void=0 score=; 2026-10-23=36.0 void=0 score=; 2026-10-23=36.0 void=0 score=
15. **Alexander Bublik** OVER total games won 20.5 — board L5=2 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [18.0, 18.0, 18.0, 18.0, 18.0]
   - box window: 2026-10-23=18.0 void=0 score=; 2026-10-23=18.0 void=0 score=; 2026-10-23=18.0 void=0 score=; 2026-10-23=18.0 void=0 score=; 2026-10-23=18.0 void=0 score=
16. **Brandon Nakashima** OVER total games 35.5 — board L5=5 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [30.0, 30.0, 30.0, 30.0, 30.0]
   - box window: 2026-10-28=30.0 void=0 score=; 2026-10-28=30.0 void=0 score=; 2026-10-28=30.0 void=0 score=; 2026-10-28=30.0 void=0 score=; 2026-10-28=30.0 void=0 score=
17. **Karen Khachanov** OVER total games 36.5 — board L5=5 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [23.0, 23.0, 23.0, 23.0, 23.0]
   - box window: 2026-10-27=23.0 void=0 score=; 2026-10-27=23.0 void=0 score=; 2026-10-27=23.0 void=0 score=; 2026-10-27=23.0 void=0 score=; 2026-10-27=23.0 void=0 score=
18. **Lorenzo Musetti** OVER total games 35.5 — board L5=5 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [32.0, 32.0, 32.0, 32.0, 32.0]
   - box window: 2026-10-29=32.0 void=0 score=; 2026-10-29=32.0 void=0 score=; 2026-10-29=32.0 void=0 score=; 2026-10-29=32.0 void=0 score=; 2026-10-29=32.0 void=0 score=
19. **Alexander Blockx** OVER total games 35.5 — board L5=2 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [33.0, 33.0, 33.0, 33.0, 33.0]
   - box window: 2026-10-09=33.0 void=0 score=; 2026-10-09=33.0 void=0 score=; 2026-10-09=33.0 void=0 score=; 2026-10-09=33.0 void=0 score=; 2026-10-09=33.0 void=0 score=
20. **Quentin Halys** OVER total games 37.5 — board L5=5 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [36.0, 36.0, 36.0, 36.0, 36.0]
   - box window: 2026-10-26=36.0 void=0 score=; 2026-10-26=36.0 void=0 score=; 2026-10-26=36.0 void=0 score=; 2026-10-26=36.0 void=0 score=; 2026-10-26=36.0 void=0 score=

## SOCCER
- Mismatch **23/30** (76.7%)
- Cause counts: `{'one_game_disagreement_window_or_value': 12, 'board_hotter_than_log_window_or_missing_log_games': 5, 'suspect_board_padded_or_log_missing_easy_overs': 2, 'suspect_log_includes_zero_games_board_excludes': 2, 'log_hotter_than_board_or_board_stale_line': 2}`

1. **Óscar Jiménez** OVER goalie saves 3.0 — board L5=2 · log L5=1 · tag=`one_game_disagreement_window_or_value`
   - log values: [5.0, 1.0, 1.0, 1.0, 3.0]
   - box window: 2026-09-25=5.0 min=90.0; 2026-10-10=1.0 min=90.0; 2026-10-16=1.0 min=90.0; 2026-10-20=1.0 min=90.0; 2026-10-23=3.0 min=90.0
2. **Orlando Mosquera** OVER goalie saves 2.5 — board L5=3 · log L5=4 · tag=`one_game_disagreement_window_or_value`
   - log values: [3.0, 1.0, 3.0, 5.0, 5.0]
   - box window: 2026-09-12=3.0 min=90.0; 2026-10-11=1.0 min=90.0; 2026-10-15=3.0 min=90.0; 2026-10-19=5.0 min=90.0; 2026-10-22=5.0 min=90.0
3. **Cristiano Ronaldo** UNDER shots 5.0 — board L5=5 · log L5=3 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [2.0, 0.0, 6.0, 3.0, 6.0]
   - box window: 2026-09-12=2.0 min=90.0; 2026-10-09=0.0 min=90.0; 2026-10-20=6.0 min=90.0; 2026-10-23=3.0 min=90.0; 2026-10-29=6.0 min=90.0
4. **Alex Freeman** OVER shots 0.5 — board L5=3 · log L5=2 · tag=`suspect_board_padded_or_log_missing_easy_overs`
   - log values: [0.0, 1.0, 0.0, 0.0, 1.0]
   - box window: 2026-09-17=0.0 min=90.0; 2026-09-20=1.0 min=90.0; 2026-10-10=0.0 min=90.0; 2026-10-17=0.0 min=90.0; 2026-10-24=1.0 min=90.0
5. **Berke Özer** UNDER goalie saves 3.5 — board L5=5 · log L5=4 · tag=`one_game_disagreement_window_or_value`
   - log values: [3.0, 2.0, 1.0, 5.0, 3.0]
   - box window: 2026-09-20=3.0 min=90.0; 2026-10-10=2.0 min=90.0; 2026-10-21=1.0 min=90.0; 2026-10-25=5.0 min=90.0; 2026-10-30=3.0 min=90.0
6. **João Félix** OVER shots on target 1.5 — board L5=3 · log L5=1 · tag=`suspect_board_padded_or_log_missing_easy_overs`
   - log values: [1.0, 0.0, 2.0, 0.0, 0.0]
   - box window: 2026-09-12=1.0 min=90.0; 2026-10-09=0.0 min=90.0; 2026-10-20=2.0 min=90.0; 2026-10-23=0.0 min=90.0; 2026-10-29=0.0 min=90.0
7. **Luis Jiménez** UNDER goalie saves 3.5 — board L5=4 · log L5=2 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [5.0, 5.0, 3.0, 4.0, 3.0]
   - box window: 2026-08-28=5.0 min=90.0; 2026-09-05=5.0 min=90.0; 2026-09-11=3.0 min=90.0; 2026-09-27=4.0 min=90.0; 2026-10-11=3.0 min=90.0
8. **Nicolás Ibáñez** UNDER shots 3.5 — board L5=4 · log L5=5 · tag=`one_game_disagreement_window_or_value`
   - log values: [2.0, 3.0, 3.0, 1.0, 2.0]
   - box window: 2026-09-12=2.0 min=90.0; 2026-09-26=3.0 min=90.0; 2026-10-11=3.0 min=90.0; 2026-10-17=1.0 min=90.0; 2026-10-25=2.0 min=90.0
9. **Manuel Neuer** OVER goalie saves 2.0 — board L5=2 · log L5=3 · tag=`one_game_disagreement_window_or_value`
   - log values: [3.0, 1.0, 2.0, 3.0, 3.0]
   - box window: 2026-08-28=3.0 min=90.0; 2026-09-05=1.0 min=90.0; 2026-09-18=2.0 min=90.0; 2026-10-10=3.0 min=90.0; 2026-10-21=3.0 min=90.0
10. **Julen Agirrezabala** UNDER goalie saves 3.0 — board L5=4 · log L5=2 · tag=`suspect_log_includes_zero_games_board_excludes`
   - log values: [3.0, 4.0, 0.0, 5.0, 0.0]
   - box window: 2026-09-16=3.0 min=90.0; 2026-09-19=4.0 min=90.0; 2026-10-11=0.0 min=90.0; 2026-10-18=5.0 min=90.0; 2026-10-24=0.0 min=90.0
11. **Óscar García** UNDER goalie saves 3.0 — board L5=3 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [2.0, 3.0, 5.0, 6.0, 4.0]
   - box window: 2026-09-14=2.0 min=90.0; 2026-09-20=3.0 min=90.0; 2026-10-17=5.0 min=90.0; 2026-10-20=6.0 min=90.0; 2026-10-24=4.0 min=90.0
12. **Matías Dituro** UNDER goalie saves 3.0 — board L5=3 · log L5=2 · tag=`one_game_disagreement_window_or_value`
   - log values: [2.0, 4.0, 0.0, 6.0, 4.0]
   - box window: 2026-09-15=2.0 min=90.0; 2026-09-18=4.0 min=90.0; 2026-10-11=0.0 min=90.0; 2026-10-17=6.0 min=90.0; 2026-10-24=4.0 min=90.0
13. **Donovan Léon** UNDER goalie saves 3.0 — board L5=2 · log L5=4 · tag=`log_hotter_than_board_or_board_stale_line`
   - log values: [4.0, 0.0, 2.0, 2.0, 2.0]
   - box window: 2026-09-09=4.0 min=90.0; 2026-09-13=0.0 min=90.0; 2026-10-24=2.0 min=90.0; 2026-10-27=2.0 min=90.0; 2026-10-30=2.0 min=90.0
14. **Kevin Mier** UNDER goalie saves 3.0 — board L5=3 · log L5=2 · tag=`one_game_disagreement_window_or_value`
   - log values: [3.0, 1.0, 7.0, 4.0, 2.0]
   - box window: 2026-08-28=3.0 min=90.0; 2026-09-06=1.0 min=90.0; 2026-09-12=7.0 min=90.0; 2026-09-19=4.0 min=90.0; 2026-10-11=2.0 min=90.0
15. **Olivier Giroud** UNDER shots on target 0.5 — board L5=3 · log L5=2 · tag=`suspect_log_includes_zero_games_board_excludes`
   - log values: [1.0, 1.0, 0.0, 0.0, 2.0]
   - box window: 2026-08-23=1.0 min=90.0; 2026-08-28=1.0 min=90.0; 2026-09-03=0.0 min=90.0; 2026-10-10=0.0 min=90.0; 2026-10-17=2.0 min=90.0
16. **Agustín Palavecino** OVER shots 3.0 — board L5=3 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [1.0, 5.0, 1.0, 2.0, 2.0]
   - box window: 2026-09-26=1.0 min=90.0; 2026-10-11=5.0 min=90.0; 2026-10-17=1.0 min=90.0; 2026-10-21=2.0 min=90.0; 2026-10-25=2.0 min=90.0
17. **James Beadle** UNDER goalie saves 2.5 — board L5=3 · log L5=2 · tag=`one_game_disagreement_window_or_value`
   - log values: [3.0, 2.0, 1.0, 4.0, 3.0]
   - box window: 2026-09-19=3.0 min=90.0; 2026-10-10=2.0 min=90.0; 2026-10-13=1.0 min=90.0; 2026-10-17=4.0 min=90.0; 2026-10-24=3.0 min=90.0
18. **Rúben Neves** UNDER shots 1.5 — board L5=2 · log L5=4 · tag=`log_hotter_than_board_or_board_stale_line`
   - log values: [1.0, 1.0, 1.0, 2.0, 1.0]
   - box window: 2026-09-07=1.0 min=90.0; 2026-09-12=1.0 min=90.0; 2026-10-10=1.0 min=90.0; 2026-10-19=2.0 min=90.0; 2026-10-23=1.0 min=90.0
19. **Milan Borjan** UNDER goalie saves 3.5 — board L5=3 · log L5=4 · tag=`one_game_disagreement_window_or_value`
   - log values: [3.0, 3.0, 0.0, 3.0, 10.0]
   - box window: 2026-09-13=3.0 min=90.0; 2026-10-11=3.0 min=90.0; 2026-10-20=0.0 min=90.0; 2026-10-24=3.0 min=90.0; 2026-10-29=10.0 min=90.0
20. **Mike Maignan** UNDER goalie saves 2.0 — board L5=3 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [3.0, 2.0, 3.0, 5.0, 2.0]
   - box window: 2026-10-11=3.0 min=90.0; 2026-10-18=2.0 min=90.0; 2026-10-22=3.0 min=90.0; 2026-10-25=5.0 min=90.0; 2026-10-28=2.0 min=90.0

## GOLF
- Mismatch **24/30** (80.0%)
- Cause counts: `{'one_game_disagreement_window_or_value': 14, 'board_hotter_than_log_window_or_missing_log_games': 10}`

1. **Corey Conners** UNDER strokes 68.0 — board L5=2 · log L5=1 · tag=`one_game_disagreement_window_or_value`
   - log values: [70.0, 70.0, 69.0, 69.0, 64.0]
   - box window: 2026-08-16=70.0; 2026-09-17=70.0; 2026-09-18=69.0; 2026-09-19=69.0; 2026-09-20=64.0
2. **Brian Campbell** UNDER strokes 69.0 — board L5=4 · log L5=2 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [68.0, 70.0, 72.0, 70.0, 68.0]
   - box window: 2026-07-31=68.0; 2026-08-01=70.0; 2026-08-02=72.0; 2026-08-06=70.0; 2026-08-07=68.0
3. **Christiaan Bezuidenhout** OVER strokes 68.0 — board L5=3 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [68.0, 68.0, 68.0, 70.0, 68.0]
   - box window: 2026-10-04=68.0; 2026-10-08=68.0; 2026-10-09=68.0; 2026-10-10=70.0; 2026-10-11=68.0
4. **Tom Kim** OVER strokes 67.5 — board L5=3 · log L5=4 · tag=`one_game_disagreement_window_or_value`
   - log values: [68.0, 67.0, 68.0, 68.0, 68.0]
   - box window: 2026-08-23=68.0; 2026-08-27=67.0; 2026-08-28=68.0; 2026-08-29=68.0; 2026-08-30=68.0
5. **Chandler Phillips** UNDER strokes 68.5 — board L5=2 · log L5=0 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [70.0, 70.0, 71.0, 71.0, 69.0]
   - box window: 2026-10-02=70.0; 2026-10-08=70.0; 2026-10-09=71.0; 2026-10-10=71.0; 2026-10-11=69.0
6. **Trace Crowe** UNDER strokes 68.5 — board L5=4 · log L5=5 · tag=`one_game_disagreement_window_or_value`
   - log values: [67.0, 66.0, 65.0, 64.0, 66.0]
   - box window: 2026-09-20=67.0; 2026-10-01=66.0; 2026-10-02=65.0; 2026-10-03=64.0; 2026-10-04=66.0
7. **Keita Nakajima** UNDER strokes 68.0 — board L5=1 · log L5=0 · tag=`one_game_disagreement_window_or_value`
   - log values: [71.0, 69.0, 74.0, 69.0, 68.0]
   - box window: 2026-09-18=71.0; 2026-10-08=69.0; 2026-10-09=74.0; 2026-10-10=69.0; 2026-10-11=68.0
8. **Brice Garnett** UNDER strokes 69.0 — board L5=4 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [73.0, 69.0, 65.0, 69.0, 69.0]
   - box window: 2026-09-20=73.0; 2026-10-01=69.0; 2026-10-02=65.0; 2026-10-03=69.0; 2026-10-04=69.0
9. **Max Homa** OVER strokes 68.5 — board L5=3 · log L5=2 · tag=`one_game_disagreement_window_or_value`
   - log values: [68.0, 65.0, 68.0, 70.0, 70.0]
   - box window: 2026-10-04=68.0; 2026-10-08=65.0; 2026-10-09=68.0; 2026-10-10=70.0; 2026-10-11=70.0
10. **Steven Fisk** OVER strokes 68.5 — board L5=2 · log L5=3 · tag=`one_game_disagreement_window_or_value`
   - log values: [67.0, 74.0, 76.0, 70.0, 67.0]
   - box window: 2026-10-04=67.0; 2026-10-08=74.0; 2026-10-09=76.0; 2026-10-10=70.0; 2026-10-11=67.0
11. **Zecheng Dou** UNDER strokes 68.5 — board L5=3 · log L5=2 · tag=`one_game_disagreement_window_or_value`
   - log values: [65.0, 69.0, 65.0, 70.0, 73.0]
   - box window: 2026-09-20=65.0; 2026-10-01=69.0; 2026-10-02=65.0; 2026-10-03=70.0; 2026-10-04=73.0
12. **Jeffrey Kang** UNDER strokes 69.0 — board L5=4 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [69.0, 70.0, 71.0, 69.0, 68.0]
   - box window: 2026-08-07=69.0; 2026-09-17=70.0; 2026-09-18=71.0; 2026-10-01=69.0; 2026-10-02=68.0
13. **Luke Clanton** UNDER strokes 68.5 — board L5=5 · log L5=3 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [75.0, 67.0, 69.0, 65.0, 62.0]
   - box window: 2026-09-18=75.0; 2026-10-01=67.0; 2026-10-02=69.0; 2026-10-03=65.0; 2026-10-04=62.0
14. **Jackson Suber** UNDER strokes 68.0 — board L5=4 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [70.0, 72.0, 70.0, 67.0, 70.0]
   - box window: 2026-10-04=70.0; 2026-10-08=72.0; 2026-10-09=70.0; 2026-10-10=67.0; 2026-10-11=70.0
15. **Doug Ghim** OVER strokes 67.5 — board L5=3 · log L5=4 · tag=`one_game_disagreement_window_or_value`
   - log values: [69.0, 69.0, 68.0, 70.0, 67.0]
   - box window: 2026-10-04=69.0; 2026-10-08=69.0; 2026-10-09=68.0; 2026-10-10=70.0; 2026-10-11=67.0
16. **Gordon Sargent** UNDER strokes 68.5 — board L5=4 · log L5=3 · tag=`one_game_disagreement_window_or_value`
   - log values: [70.0, 67.0, 65.0, 66.0, 69.0]
   - box window: 2026-09-20=70.0; 2026-10-01=67.0; 2026-10-02=65.0; 2026-10-03=66.0; 2026-10-04=69.0
17. **Mackenzie Hughes** UNDER strokes 68.5 — board L5=3 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [70.0, 64.0, 70.0, 70.0, 71.0]
   - box window: 2026-09-18=70.0; 2026-09-19=64.0; 2026-09-20=70.0; 2026-10-01=70.0; 2026-10-02=71.0
18. **Max Greyserman** OVER strokes 68.5 — board L5=2 · log L5=3 · tag=`one_game_disagreement_window_or_value`
   - log values: [67.0, 70.0, 71.0, 74.0, 68.0]
   - box window: 2026-10-02=67.0; 2026-10-08=70.0; 2026-10-09=71.0; 2026-10-10=74.0; 2026-10-11=68.0
19. **Kensei Hirata** UNDER strokes 69.5 — board L5=4 · log L5=2 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [71.0, 68.0, 79.0, 70.0, 68.0]
   - box window: 2026-08-09=71.0; 2026-09-17=68.0; 2026-09-18=79.0; 2026-10-01=70.0; 2026-10-02=68.0
20. **Adrien Dumont De Chassart** UNDER strokes 69.0 — board L5=5 · log L5=1 · tag=`board_hotter_than_log_window_or_missing_log_games`
   - log values: [78.0, 69.0, 65.0, 69.0, 70.0]
   - box window: 2026-09-18=78.0; 2026-10-01=69.0; 2026-10-02=65.0; 2026-10-03=69.0; 2026-10-04=70.0
