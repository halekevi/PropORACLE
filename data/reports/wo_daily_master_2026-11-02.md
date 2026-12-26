# PropORACLE daily master report — 2026-11-02

Directive: MASTER 2026-10-31 (+ **1b labels-not-blockers**) · pulled **2026-11-02T13:33:24Z**

## Status table

| Sport | Checks | Build? | Board S/G/D | Std 5/5·4/5 | Gob 5/5·4/5 | Dem 5/5·4/5 | Pre-patch L5 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| NBA | FAIL (2.4_independent_l5, 2.5_prizepicks_card) | yes | 562/484/1028 | 7·33 | 41·59 | 1·2 | 0/0 |
| CFB | FAIL (2.4_independent_l5, 2.5_prizepicks_card) | yes | 33/89/139 | 0·0 | 13·5 | 0·0 | 0/0 |
| NHL | FAIL (2.4_independent_l5, 2.5_prizepicks_card) | yes | 95/99/982 | 2·2 | 12·16 | 0·0 | 0/0 |
| NFL | FAIL (2.4_independent_l5, 2.5_prizepicks_card) | yes | 167/255/691 | 0·0 | 5·6 | 0·0 | 0/0 |
| TENNIS | FAIL (2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness) | yes | 109/247/367 | 5·7 | 34·8 | 1·3 | 0/0 |
| SOCCER | FAIL (2.4_independent_l5, 2.5_prizepicks_card) | no | 0/0/0 | 0·0 | 0·0 | 0·0 | 0/0 |
| GOLF | FAIL (2.4_independent_l5, 2.5_prizepicks_card) | no | 0/0/0 | 0·0 | 0·0 | 0·0 | 0/0 |
| MLB | FAIL (2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness) | no | 0/0/0 | 0·0 | 0·0 | 0·0 | 0/0 |
| CBB | FAIL (2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness) | yes | 327/309/0 | 15·13 | 23·27 | 0·0 | 0/0 |
| WCBB | FAIL (2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness) | no | 0/0/0 | 0·0 | 0·0 | 0·0 | 0/0 |

## Tickets by book (buildable sports tagged; buildable=['NBA', 'CFB', 'NHL', 'NFL', 'TENNIS', 'CBB'])

- `best_of_day`: **11** tickets
- `cbb_goblin`: **36** tickets
- `cbb_standard`: **24** tickets
- `cfb_goblin`: **16** tickets
- `mixed_demon_botd`: **1** tickets
- `mixed_standard_botd`: **11** tickets
- `nba_demon`: **2** tickets
- `nba_goblin`: **81** tickets
- `nba_standard`: **20** tickets
- `nhl_goblin`: **39** tickets
- `nhl_standard`: **1** tickets
- `tennis_demon`: **1** tickets
- `tennis_goblin`: **30** tickets
- `tennis_standard`: **8** tickets

## Skipped (no data to compute L5/L10)

- **SOCCER**: no board for run date (missing or stale tips)
- **GOLF**: no board for run date (missing or stale tips)
- **MLB**: no board for run date (missing or stale tips)
- **WCBB**: no board for run date (missing or stale tips)

## Yesterday grades (2026-11-01)

- lists present — grade runner not wired this cycle (propose in report)
- path: `H:\PropORACLE\outputs\2026-11-01\ranked`

## What failed / fixed / need from Kevin

### Fixed this run
- Re-ran participation scrub (actual=0 without PT must be 0)
- Rule 1b: section-2 checks are labels/report items — not list/ticket blockers
- NBA 2.4 card-window audit 4/1063=0.38%
- CFB PRE_PATCH L5 349/1470=23.7% (tagged, still ticketed)
- Rebuilt ranked lists from game-log L5 (all board+log sports); soccer saves excluded
- Rebuilt best-of-day under 1b (NHL/NFL/soccer eligible; tip filter at build; check tags)

### Failed checks (tags on lists/tickets — not blockers)
- **NBA**: 2.4_independent_l5, 2.5_prizepicks_card
- **CFB**: 2.4_independent_l5, 2.5_prizepicks_card
- **NHL**: 2.4_independent_l5, 2.5_prizepicks_card
- **NFL**: 2.4_independent_l5, 2.5_prizepicks_card
- **TENNIS**: 2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness
- **SOCCER**: 2.4_independent_l5, 2.5_prizepicks_card
- **GOLF**: 2.4_independent_l5, 2.5_prizepicks_card
- **MLB**: 2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness
- **CBB**: 2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness
- **WCBB**: 2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness

### Need from Kevin (STOP items)
- CBB: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- CFB: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- GOLF: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- MLB: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- NBA: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- NFL: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- NHL: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- SOCCER: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- TENNIS: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- WCBB: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)

## Standing

- **1b**: section-2 checks are labels; lists/tickets still build when board+log L5 exists.
- No board←log patch (circular audits blocked).
- Participation: actual=0 without PT evidence stays VOID.
- Soccer saves off lists. NFL Goblins off tickets. Demons ON (`<sport>_demon/`).
- Ticket sizes 2–6; one player per ticket; Overs labeled unconfirmed edge.
- PP card screenshots still needed for ground truth (tag: PP card check pending).

## Artifacts

- This report JSON: `data/reports/wo_daily_master_2026-11-02.json`
- Tickets report: `data/reports/daily_wo_tickets_report_2026-11-02.md`
- Pre-patch L5: `data/reports/wo_l5_pre_patch_and_pp_check_2026-11-02.md`
- NBA L5 card-window: `data/reports/nba_l5_card_window_audit_2026-11-02.json`
- CFB PRE_PATCH: `data/reports/cfb_board_vs_gamelog_l5_PRE_PATCH_2026-11-02.json`
- Mismatch causes: `data/reports/wo_l5_mismatch_causes_2026-11-02.md`
- PP screenshots needed: `data/reports/wo_pp_card_check_requested_10.md`
- Ranked lists: `outputs/2026-11-02/ranked/`
- Tickets: `outputs/2026-11-02/tickets/`
