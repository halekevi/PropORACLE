# NBA L5 card-window audit — 2026-10-31 (WO A)

- Game log: `H:\PropORACLE\data\game_logs\nba_player_games.parquet`
- Board: `H:\PropORACLE_main_cp\outputs\2026-10-30\step8_nba_direction_clean_2026-10-30.xlsx` (ALL sheet; no 2026-10-31 step8 found)
- Rule: REGULAR+PLAYIN+PLAYOFF played games only; no preseason; no lookahead

## Hard checks
- Scoot Henderson Pts+Asts Under 17.5 → L5 under **5/5** vals newest-first `[9.0, 5.0, 6.0, 16.0, 5.0]` PASS
- Toumani Camara Rebs+Asts Under 6.5 → L5 under **4/5** vals newest-first `[3.0, 2.0, 3.0, 5.0, 10.0]` PASS (WO hand list had a 4 where boxes have 3; hit rate still 4/5)

## Board last5 vs recomputed card L5 (Standard only)
- Standard rows on board: **1274**
- Compared (mapped prop + board last5 present): **1063**
- **Mismatches: 4** (0.4%)
- Unmapped props skipped: 18
- Thin (<5 played card games) skipped: 184

### Notes on the 4 mismatches
- Durant / Carter / Davis: same five values on our side; board O/U counts are swapped vs strict > / < the line (likely a board recompute quirk, not a missing playoff).
- Kyshawn George Assists 4.0: one push (exact 4). We count O=1 U=3 P=1; board shows 2/3 (push bucketed differently).
- Unmapped 18 = niche/combo props not in the game-log column map. Thin 184 = rookies / short card history.

Lists and tickets **not started** (WO: Claude reviews this A report before lists).

### Sample mismatches (first 15)

| Player | Prop | Line | Board O/U | Ours O/U | Vals (new→old) |
|---|---|---:|---|---|---|
| Kevin Durant | Pts+Rebs+Asts | 32.5 | 3/2 | 2/3 | `[27.0, 34.0, 28.0, 32.0, 39.0]` |
| Wendell Carter | Blks+Stls | 1.5 | 2/3 | 3/2 | `[1.0, 2.0, 2.0, 2.0, 1.0]` |
| Anthony Davis | Pts+Asts | 23.5 | 2/3 | 3/2 | `[21.0, 29.0, 24.0, 9.0, 38.0]` |
| Kyshawn George | Assists | 4.0 | 2/3 | 1/3 | `[11.0, 2.0, 4.0, 3.0, 3.0]` |
