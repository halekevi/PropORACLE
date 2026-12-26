# Claude review reply — 2026-10-31 (mismatch causes + list fixes)

## Standing rules

- Pre-patch board-vs-log is the real L5 audit (circular post-patch counts discarded).
- **Do not patch board from log** until PrizePicks card check says which source is right (`wo_patch_board_l5_from_log.py` now requires `--force-after-pp-check`).
- NHL / NFL / tennis / soccer / golf **stay off tickets**.

## (1) Why 68–80% disagree — cause tags + 20 samples/sport

Full detail: `data/reports/wo_l5_mismatch_causes_2026-10-31.md` (+ `.json`).

| Sport | Mismatch | Dominant cause tags |
| --- | ---: | --- |
| NHL | 100/147 (68%) | one-game disagreement (40); log hotter / board stale (28); board hotter / missing log games (16); suspect board pad or missing easy overs (13) |
| Tennis | 221/287 (77%) | **board hotter / missing log games (130)**; one-game (75); log hotter (14). **Root cause candidate: tennis game log ends 2026-05-25** while the board is October — L5 windows are not the same season. |
| Soccer | 23/30 (77%) | one-game (12); board hotter (5) |
| Golf | 24/30 (80%) | one-game (14); board hotter (10) |
| NFL | 1/4 (25%) | one-game only (thin n) |

Each sample row has: **board L5**, **log L5**, **five log box values** (date + stat + TOI/min/score when present).  
Hypothesis tags only — **PrizePicks card last-5** decides which side is wrong.

Requested card screenshots: `data/reports/wo_pp_card_check_requested_10.md`

## (2) Soccer saves dropped

Goalie Saves / Saves excluded from soccer ranked lists (`dropped_saves_off_tickets=24` Standard, `goblin_dropped_saves=36`). Soccer 4/5+ list now **2** (was 8 with saves).

## (3) Tennis RET / W/O vs Total Games Won L5

Report: `data/reports/wo_tennis_ret_wo_l5_check_2026-10-31.md`

- Builder already sets `matches=0` on RET/W/O/DEF and does **not** parse `games_won` for voidish scores.
- Log: **1426** void rows; **0** with `games_won` filled; **0** with `matches>0`.
- Pollution risk: **LOW** (retirements are not padding the Games Won window in the log).
- Ranked-list path also drops `void_match==1` and RET/W/O scores.
- Still: **31/37** of tennis 5/5 are TGW Unders at 5/5 — pattern may be real (easy unders) or board/PP card disagreement; card screenshots for Walton / Mannarino / Osorio will settle it.

## (4) Board patch blocked

`scripts/wo_patch_board_l5_from_log.py` refuses without `--force-after-pp-check`.
