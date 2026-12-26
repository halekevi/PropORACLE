# Tennis RET/W/O vs Total Games Won L5 — 2026-10-31

build_tennis sets matches=0 on RET/W/O/DEF scores; L5 uses matches>0 so void rows should already be excluded. Ranked-list path now also drops void_match==1 and RET/W/O scores. games_won is only parsed when not voidish.

- Void rows in log: **1426**
- Void rows with games_won filled: **0**
- Void rows with matches>0: **0**
- Pollution risk: **LOW — void rows have matches=0 and games_won left null at build time**
- Ranked 5/5 TGW Unders: `{'n_5of5': 37, 'n_tgw': 34, 'n_tgw_under': 31, 'n_tgw_under_5of5': 31}`

## Focus players (requested screenshots)

### Adam Walton UNDER Total Games Won 20.5
- clean-path L5 hits: **5** · raw completed-match L5: 5
- void flagged near history: 0
- last5 raw: [{'game_date': '2026-03-30', 'score': '6-2 6-3', 'games_won': 5.0, 'void_match': 0}, {'game_date': '2026-04-22', 'score': '6-2 6-3', 'games_won': 12.0, 'void_match': 0}, {'game_date': '2026-04-22', 'score': '6-2 6-3', 'games_won': 5.0, 'void_match': 0}, {'game_date': '2026-05-25', 'score': '6-2 1-6 6-1 1-6 6-4', 'games_won': 20.0, 'void_match': 0}, {'game_date': '2026-05-25', 'score': '6-3 6-4 6-7(4) 6-2', 'games_won': 16.0, 'void_match': 0}]
- last5 clean: [{'game_date': '2026-03-30', 'score': '6-2 6-3', 'games_won': 5.0}, {'game_date': '2026-04-22', 'score': '6-2 6-3', 'games_won': 12.0}, {'game_date': '2026-04-22', 'score': '6-2 6-3', 'games_won': 5.0}, {'game_date': '2026-05-25', 'score': '6-2 1-6 6-1 1-6 6-4', 'games_won': 20.0}, {'game_date': '2026-05-25', 'score': '6-3 6-4 6-7(4) 6-2', 'games_won': 16.0}]

### Adrian Mannarino UNDER Total Games Won 18.5
- clean-path L5 hits: **5** · raw completed-match L5: 5
- void flagged near history: 4
- last5 raw: [{'game_date': '2026-04-13', 'score': '6-3 6-4', 'games_won': 7.0, 'void_match': 0}, {'game_date': '2026-04-22', 'score': '6-4 6-2', 'games_won': 6.0, 'void_match': 0}, {'game_date': '2026-05-06', 'score': '6-4 6-0', 'games_won': 4.0, 'void_match': 0}, {'game_date': '2026-05-17', 'score': '6-3 7-6(5)', 'games_won': 9.0, 'void_match': 0}, {'game_date': '2026-05-25', 'score': '6-3 6-4 6-3', 'games_won': 10.0, 'void_match': 0}]
- last5 clean: [{'game_date': '2026-04-13', 'score': '6-3 6-4', 'games_won': 7.0}, {'game_date': '2026-04-22', 'score': '6-4 6-2', 'games_won': 6.0}, {'game_date': '2026-05-06', 'score': '6-4 6-0', 'games_won': 4.0}, {'game_date': '2026-05-17', 'score': '6-3 7-6(5)', 'games_won': 9.0}, {'game_date': '2026-05-25', 'score': '6-3 6-4 6-3', 'games_won': 10.0}]

### Camila Osorio UNDER Total Games Won 6.5
- clean-path L5 hits: **0** · raw completed-match L5: 0
- void flagged near history: 9
- last5 raw: [{'game_date': '2026-05-18', 'score': '6-3 3-6 6-0', 'games_won': 15.0, 'void_match': 0}, {'game_date': '2026-05-18', 'score': '7-5 6-3', 'games_won': 8.0, 'void_match': 0}, {'game_date': '2026-05-25', 'score': '6-2 6-4', 'games_won': 12.0, 'void_match': 0}, {'game_date': '2026-05-25', 'score': '7-5 6-7(6) 7-5', 'games_won': 20.0, 'void_match': 0}, {'game_date': '2026-05-25', 'score': '6-3 0-6 6-2', 'games_won': 11.0, 'void_match': 0}]
- last5 clean: [{'game_date': '2026-05-18', 'score': '6-3 3-6 6-0', 'games_won': 15.0}, {'game_date': '2026-05-18', 'score': '7-5 6-3', 'games_won': 8.0}, {'game_date': '2026-05-25', 'score': '6-2 6-4', 'games_won': 12.0}, {'game_date': '2026-05-25', 'score': '7-5 6-7(6) 7-5', 'games_won': 20.0}, {'game_date': '2026-05-25', 'score': '6-3 0-6 6-2', 'games_won': 11.0}]
