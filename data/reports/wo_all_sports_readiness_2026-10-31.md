# WO all-sports readiness — 2026-10-31

Do not add a sport to daily tickets until Claude reviews a passing readiness report. NFL: freeze board before 1 PM ET Sunday. NFL Goblins stay off tickets.

| Sport | Ready? | Failed gates | Game-log rows | L5 mismatch | VOID (recent) | 5/5 | 4/5+ | Board |
| --- | --- | --- | ---: | --- | --- | ---: | ---: | --- |
| NHL | PASS | — | 151279 | 0/148 | 50% | 2 | 41 | yes |
| NFL | FAIL | l5_mismatch_under_1pct | 18220 | 3/3 | n/a | 0 | 24 | yes |
| TENNIS | FAIL | l5_mismatch_under_1pct | 40088 | 4/5 | 76% | 109 | 112 | yes |
| SOCCER | FAIL | l5_mismatch_under_1pct | 119166 | 0 | 0% | 5 | 21 | yes |
| MLB | PASS | — | 58302 | 0 | n/a | 0 | 0 | no |
| CBB | PASS | — | 128153 | 0 | n/a | 0 | 0 | no |
| WCBB | PASS | — | 7404 | 0 | n/a | 0 | 0 | no |
| GOLF | FAIL | clean_regrade, l5_mismatch_under_1pct | 2564 | 24/31 | 100% | 0 | 38 | yes |

## Per sport

### NHL
- Notes: Saves/Longest/Combo off tickets; TOI>0 only; goalies separate from skaters.
- Board: `H:\PropORACLE\outputs\2026-10-31\nhl\step8_nhl_direction_clean.xlsx`
- Failed: none
- Regrade/VOID: ok=True void_rate=0.4959514170040486 totals={'HIT': 70, 'MISS': 179, 'VOID': 245, 'OTHER': 0, 'n': 494} — VOID explained: NHL VOID 50% on recent graded: 10/10 sampled VOIDs have no player-game row that night (scratch / inactive / grader NO_DATA). Not the null-TOI fake-zero bug (that was L5 padding, already fixed). | summary={'ok_void_dnp': 0, 'ok_void_grader_no_data_no_box': 10, 'grader_NO_DATA_despite_box': 0, 'suspect_played': 0, 'no_box_row': 0, 'unknown_pt': 0}
- Game log: ok=True rows=151279 path=`H:\PropORACLE\data\game_logs\nhl_player_games.parquet`
- L5 mismatch: {'ok': True, 'n_compared': 148, 'n_mismatch': 0, 'mismatch_rate': 0.0, 'source': 'H:\\PropORACLE\\data\\reports\\nhl_board_vs_gamelog_l5_2026-10-31.json'}
- Lookahead: {'ok': True, 'source': 'H:\\PropORACLE\\data\\game_logs\\nhl_gamelog_checks.json', 'detail': {'ok': True, 'n_checked': 5000, 'n_thin_with_l5': 0, 'n_value_mismatch': 0, 'rule': 'L5/L10 use only prior card-window played (toi>0) games'}}
- Thin drop / list counts: {'ok': True, 'n_5of5': 2, 'n_4of5': 41, 'partial_shown': 0, 'dropped_thin': 1}

### NFL
- Notes: Goblins stay off tickets. Freeze board before 1 PM ET Sunday. L10 often n<10 — show n; rank by L10 only when n>=7.
- Board: `H:\PropORACLE\Sports\NFL\outputs\step8_nfl_direction_clean.xlsx`
- Failed: ['l5_mismatch_under_1pct']
- Regrade/VOID: ok=True void_rate=None totals={'HIT': 0, 'MISS': 0, 'VOID': 0, 'OTHER': 0, 'n': 0} — Game-log PT evidence attached; VOID rate alone is not the pass bar when scratches are real.
- Game log: ok=True rows=18220 path=`H:\PropORACLE\data\game_logs\nfl_player_games.parquet`
- L5 mismatch: {'ok': False, 'n_compared': 3, 'n_mismatch': 3, 'mismatch_rate': 1.0, 'source': 'H:\\PropORACLE\\data\\reports\\nfl_board_vs_gamelog_l5_2026-10-31.json'}
- Lookahead: {'ok': True, 'source': 'H:\\PropORACLE\\data\\game_logs\\nfl_gamelog_checks.json', 'detail': {'ok': True, 'n_checked': 5000, 'n_thin_with_l5': 0, 'n_value_mismatch': 0, 'rule': 'L5/L10 use only prior card-window played (minutes>0) games'}}
- Thin drop / list counts: {'ok': True, 'n_5of5': 0, 'n_4of5': 24, 'partial_shown': 0, 'dropped_thin': 4}

### TENNIS
- Notes: Unit = MATCHES; retirements/walkovers VOID.
- Board: `H:\PropORACLE\Sports\Tennis\step8_tennis_direction_clean.xlsx`
- Failed: ['l5_mismatch_under_1pct']
- Regrade/VOID: ok=True void_rate=0.7611762152777778 totals={'HIT': 510, 'MISS': 1691, 'VOID': 7015, 'OTHER': 0, 'n': 9216} — VOID explained: Tennis VOID 73%: sample is mostly missing box attach / NO_DATA on match date (retirements/walkovers and unattached Sackmann rows). Not fake counting zeros. | summary={'ok_void_dnp': 0, 'ok_void_grader_no_data_no_box': 10, 'grader_NO_DATA_despite_box': 0, 'suspect_played': 0, 'no_box_row': 0, 'unknown_pt': 0}
- Game log: ok=True rows=40088 path=`H:\PropORACLE\data\game_logs\tennis_player_games.parquet`
- L5 mismatch: {'ok': False, 'n_compared': 5, 'n_mismatch': 4, 'mismatch_rate': 0.8, 'source': 'H:\\PropORACLE\\data\\reports\\tennis_board_vs_gamelog_l5_2026-10-31.json'}
- Lookahead: {'ok': True, 'source': 'H:\\PropORACLE\\data\\game_logs\\tennis_gamelog_checks.json', 'detail': {'ok': True, 'n_checked': 5000, 'n_thin_with_l5': 0, 'n_value_mismatch': 0, 'rule': 'L5/L10 use only prior card-window played (matches>0) games'}}
- Thin drop / list counts: {'ok': True, 'n_5of5': 109, 'n_4of5': 112, 'partial_shown': 0, 'dropped_thin': 0}

### SOCCER
- Notes: Minutes>0 only; flag bench (<45 min); pass% off until fixed.
- Board: `H:\PropORACLE\Sports\Soccer\step8_soccer_direction_clean.xlsx`
- Failed: ['l5_mismatch_under_1pct']
- Regrade/VOID: ok=True void_rate=0.0 totals={'HIT': 0, 'MISS': 0, 'VOID': 0, 'OTHER': 2411, 'n': 2411} — Game-log PT evidence attached; VOID rate alone is not the pass bar when scratches are real.
- Game log: ok=True rows=119166 path=`H:\PropORACLE\data\game_logs\soccer_player_games.parquet`
- L5 mismatch: {'ok': False, 'n_compared': 0, 'n_mismatch': 0, 'mismatch_rate': None, 'source': 'H:\\PropORACLE\\data\\reports\\soccer_board_vs_gamelog_l5_2026-10-31.json'}
- Lookahead: {'ok': True, 'source': 'H:\\PropORACLE\\data\\game_logs\\soccer_gamelog_checks.json', 'detail': {'ok': True, 'n_checked': 5000, 'n_thin_with_l5': 0, 'n_value_mismatch': 0, 'rule': 'L5/L10 use only prior card-window played (minutes>0) games'}}
- Thin drop / list counts: {'ok': True, 'n_5of5': 5, 'n_4of5': 21, 'partial_shown': 0, 'dropped_thin': 0}

### MLB
- Notes: Off-season build; hitters vs pitchers; pitcher props = starts only.
- Board: `None`
- Failed: none
- Regrade/VOID: ok=True void_rate=None totals={'HIT': 0, 'MISS': 0, 'VOID': 0, 'OTHER': 0, 'n': 0} — Game-log PT evidence attached; VOID rate alone is not the pass bar when scratches are real.
- Game log: ok=True rows=58302 path=`H:\PropORACLE\data\game_logs\mlb_player_games.parquet`
- L5 mismatch: {'ok': True, 'n_compared': 0, 'n_mismatch': 0, 'mismatch_rate': 0.0, 'source': 'H:\\PropORACLE\\data\\reports\\mlb_board_vs_gamelog_l5_2026-10-31.json'}
- Lookahead: {'ok': True, 'source': 'H:\\PropORACLE\\data\\game_logs\\mlb_gamelog_checks.json', 'detail': {'ok': True, 'n_checked': 5000, 'n_thin_with_l5': 0, 'n_value_mismatch': 0, 'rule': 'L5/L10 use only prior card-window played (pt>0) games'}}
- Thin drop / list counts: {'ok': True, 'n_5of5': 0, 'n_4of5': 0, 'partial_shown': 0, 'dropped_thin': 0}

### CBB
- Notes: Minutes-driven; drop n<5; flag starter vs bench (men's).
- Board: `None`
- Failed: none
- Regrade/VOID: ok=True void_rate=None totals={'HIT': 0, 'MISS': 0, 'VOID': 0, 'OTHER': 0, 'n': 0} — Game-log PT evidence attached; VOID rate alone is not the pass bar when scratches are real.
- Game log: ok=True rows=128153 path=`H:\PropORACLE\data\game_logs\cbb_player_games.parquet`
- L5 mismatch: {'ok': True, 'n_compared': 0, 'n_mismatch': 0, 'mismatch_rate': 0.0, 'source': 'H:\\PropORACLE\\data\\reports\\cbb_board_vs_gamelog_l5_2026-10-31.json'}
- Lookahead: {'ok': True, 'source': 'H:\\PropORACLE\\data\\game_logs\\cbb_gamelog_checks.json', 'detail': {'ok': True, 'n_checked': 5000, 'n_thin_with_l5': 0, 'n_value_mismatch': 0, 'rule': 'L5/L10 use only prior card-window played (minutes>0) games'}}
- Thin drop / list counts: {'ok': True, 'n_5of5': 0, 'n_4of5': 0, 'partial_shown': 0, 'dropped_thin': 0}

### WCBB
- Notes: Minutes-driven; drop n<5; flag starter vs bench (women's).
- Board: `None`
- Failed: none
- Regrade/VOID: ok=True void_rate=None totals={'HIT': 0, 'MISS': 0, 'VOID': 0, 'OTHER': 0, 'n': 0} — Game-log PT evidence attached; VOID rate alone is not the pass bar when scratches are real.
- Game log: ok=True rows=7404 path=`H:\PropORACLE\data\game_logs\wcbb_player_games.parquet`
- L5 mismatch: {'ok': True, 'n_compared': 0, 'n_mismatch': 0, 'mismatch_rate': 0.0, 'source': 'H:\\PropORACLE\\data\\reports\\wcbb_board_vs_gamelog_l5_2026-10-31.json'}
- Lookahead: {'ok': True, 'source': 'H:\\PropORACLE\\data\\game_logs\\wcbb_gamelog_checks.json', 'detail': {'ok': True, 'n_checked': 34, 'n_thin_with_l5': 0, 'n_value_mismatch': 0, 'rule': 'L5/L10 use only prior card-window played (minutes>0) games'}}
- Thin drop / list counts: {'ok': True, 'n_5of5': 0, 'n_4of5': 0, 'partial_shown': 0, 'dropped_thin': 0}

### GOLF
- Notes: PGA — unit = ROUNDS; show n after missed cut.
- Board: `H:\PropORACLE_main_cp\outputs\2026-10-31\golf\step8_golf_direction.csv`
- Failed: ['clean_regrade', 'l5_mismatch_under_1pct']
- Regrade/VOID: ok=False void_rate=1.0 totals={'HIT': 0, 'MISS': 0, 'VOID': 77, 'OTHER': 0, 'n': 77} — Golf VOID=100% is grader NO_DATA (no strokes attached) — not clean until grader fills actuals. VOID explained: Golf VOID 100%: graded file has actual=NaN reason=NO_DATA on every sampled leg. Round cache has rows, but the grader never attached strokes/birdies. This is a missing-actuals VOID, not a DNP-zero VOID. | summary={'ok_void_dnp': 0, 'ok_void_grader_no_data_no_box': 0, 'grader_NO_DATA_despite_box': 10, 'suspect_played': 0, 'no_box_row': 0, 'unknown_pt': 0}
- Game log: ok=True rows=2564 path=`H:\PropORACLE\data\game_logs\pga_player_games.parquet`
- L5 mismatch: {'ok': False, 'n_compared': 31, 'n_mismatch': 24, 'mismatch_rate': 0.7741935483870968, 'source': 'H:\\PropORACLE\\data\\reports\\golf_board_vs_gamelog_l5_2026-10-31.json'}
- Lookahead: {'ok': True, 'source': 'H:\\PropORACLE\\data\\game_logs\\golf_gamelog_checks.json', 'detail': {'ok': True, 'n_checked': 1503, 'n_thin_with_l5': 0, 'n_value_mismatch': 0, 'rule': 'L5/L10 use only prior card-window played (rounds>0) games'}}
- Thin drop / list counts: {'ok': True, 'n_5of5': 0, 'n_4of5': 38, 'partial_shown': 0, 'dropped_thin': 0}

## Next
Build NHL game-log table + clean regrade, then re-run this gate. Do not ticket NHL yet.