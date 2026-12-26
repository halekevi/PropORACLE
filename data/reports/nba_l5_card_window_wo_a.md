# WO A — NBA L5/L10 card window (stop for Claude review)

Rebuilt `H:\PropORACLE\data\game_logs\nba_player_games.parquet` with REGULAR+PLAYIN+PLAYOFF L5/L10 (PRESEASON out). Phase column kept. Lookahead recompute: **PASS** (checked=27496, value_mismatch=0, thin/leak=0).

## Hand checks (as-of 2026-10-31, boxes through prior day)

**Scoot Henderson Pts+Asts Under 17.5** — L5 values=[5.0, 16.0, 6.0, 5.0, 9.0] hits=5/5 exact_wo_seq=False PASS
Games: 2026-04-28(PLAYOFF)=5, 2026-10-21(REGULAR)=16, 2026-10-23(REGULAR)=6, 2026-10-27(REGULAR)=5, 2026-10-29(REGULAR)=9

**Toumani Camara Rebs+Asts Under 6.5** — L5 values=[10.0, 5.0, 3.0, 2.0, 3.0] hits=4/5 exact_wo_seq=False PASS
Games: 2026-04-28(PLAYOFF)=10, 2026-10-21(REGULAR)=5, 2026-10-23(REGULAR)=3, 2026-10-27(REGULAR)=2, 2026-10-29(REGULAR)=3
Note: WO sequence is (3,2,4,5,10). ESPN log differs on at least one box (graded verify already flags Camara 2026-10-23 reb 2 vs graded 3). Hit count still 4/5.

## Board L5 mismatch (Standard rows vs card-window recompute)
Board: `H:\PropORACLE\outputs\2026-10-31\nba_all_props_2026-10-31.csv`
Compared: **960** Standard L5 cells (mappable props).
Skipped (unmapped prop / thin / missing board L5): **220**
**Mismatch count: 2**
Mismatch detail: `H:\PropORACLE\data\reports\nba_l5_board_mismatch.csv`

| Player | Side | Prop | Line | Board L5 | Our L5 | Values |
|---|---|---|---:|---:|---:|---|
| Donovan Clingan | OVER | Rebs+Asts | 13.5 | 0 | 1 | [11.0, 9.0, 14.0, 11.0, 9.0] |
| Donovan Clingan | UNDER | Rebs+Asts | 13.5 | 5 | 4 | [11.0, 9.0, 14.0, 11.0, 9.0] |

## Status

**Stopped after A.** Ranked lists (B–E) and tickets (F–H) wait for Claude sign-off.
