# PropORACLE daily master report — 2026-10-31

Directive: MASTER 2026-10-31 (+ **1b**) · **defect fix 19:13 ET** — do not use prior 146 tickets.  
Details: `data/reports/wo_defect_fix_2026-10-31.md`

## Status table (post L10 + run-date board fix)

| Sport | Checks | Failed checks (tags) | Build? | Skip reason | Log newest | Lag d | Pre-patch L5 | 5/5 | 4/5+ |
| --- | --- | --- | --- | --- | --- | ---: | --- | ---: | ---: |
| NBA | FAIL | 2.5_prizepicks_card | yes | — | 2026-10-30 | 1 | 4/1063 | 14 | **33** |
| CFB | FAIL | 2.4_independent_l5, 2.5_prizepicks_card | yes | — | 2026-10-31 | 0 | 349/1470 | 7 | **14** |
| NHL | FAIL | 2.4_independent_l5, 2.5_prizepicks_card | yes | — | 2026-10-30 | 1 | 100/147 | 2 | 4 |
| NFL | FAIL | 2.4_independent_l5, 2.5_prizepicks_card | yes | — | 2026-10-30 | 1 | 1/4 | 1 | 0 |
| TENNIS | FAIL | 2.4_independent_l5, 2.5_prizepicks_card | yes | main_cp Oct board | 2026-10-31 | 0 | 233/296 | **17** | 0 |
| SOCCER | FAIL | 2.4, 2.5 | no | no board for run date (Aug only) | 2026-10-30 | 1 | 23/30 | 0 | 0 |
| GOLF | FAIL | 2.4, 2.5, 2.6 | yes | — | 2026-10-11 | 20 | 24/30 | 2 | 1 |
| MLB | FAIL | 2.4, 2.5, 2.6 | no | no board for run date | 2026-10-19 | 12 | 0/0 | 0 | 0 |
| CBB | FAIL | 2.4, 2.5, 2.6 | no | no board for run date | 2026-04-05 | 209 | 0/0 | 0 | 0 |
| WCBB | FAIL | 2.4, 2.5, 2.6 | no | no board for run date | 2026-04-04 | 210 | 0/0 | 0 | 0 |

## Tickets by book (rebuilt after L10 restore; ignore prior 146)

See `data/reports/daily_wo_tickets_report_2026-10-31.md` and BOTD `data/reports/best_of_day_report_2026-10-31.md`.

- `best_of_day`: **10** tickets
- `mixed_standard_botd`: **2** tickets
- `nba_standard`: **26** · `nba_goblin`: **57**
- `cfb_standard`: **18** · `cfb_goblin`: **29**
- `nfl_standard`: **2** (NFL Goblins off)
- `nhl_goblin`: **2** · `nhl_standard`: **0** (tip filter dropped 2/2 — games started / within 30m)
- `tennis_*` / `soccer_*` / `golf_*`: **0** after tip filter (tennis board tips dated Aug; soccer tips Aug; golf tips already tipped) — lists still written under `outputs/2026-10-31/ranked/`

## Skipped (no data to compute L5/L10)

- **MLB**: no board on slate
- **CBB**: no board on slate
- **WCBB**: no board on slate

## Yesterday grades (2026-10-30)

- no prior-day WO ranked lists to grade
- path: `n/a`

## What failed / fixed / need from Kevin

### Fixed this run
- Re-ran participation scrub (actual=0 without PT must be 0)
- Rule 1b: section-2 checks are labels/report items — not list/ticket blockers
- NBA 2.4 card-window audit 4/1063=0.38%
- CFB PRE_PATCH L5 349/1470=23.7% (tagged, still ticketed)
- Rebuilt ranked lists from game-log L5 (all board+log sports); soccer saves excluded

### Failed checks (tags on lists/tickets — not blockers)
- **NBA**: 2.5_prizepicks_card
- **CFB**: 2.4_independent_l5, 2.5_prizepicks_card
- **NHL**: 2.4_independent_l5, 2.5_prizepicks_card
- **NFL**: 2.4_independent_l5, 2.5_prizepicks_card
- **TENNIS**: 2.4_independent_l5, 2.5_prizepicks_card
- **SOCCER**: 2.4_independent_l5, 2.5_prizepicks_card
- **GOLF**: 2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness
- **MLB**: 2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness
- **CBB**: 2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness
- **WCBB**: 2.4_independent_l5, 2.5_prizepicks_card, 2.6_freshness

### Need from Kevin (STOP items)
- CBB: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- CFB: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- GOLF: PrizePicks card screenshots for 10 picks (see data/reports/wo_pp_card_check_requested_10.md)
- GOLF: game log newest 2026-10-11 lag 20d — need round ingest through yesterday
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
- Soccer saves off lists. NFL Goblins off tickets.
- Ticket sizes 2–6; one player per ticket; Overs labeled unconfirmed edge.
- PP card screenshots still needed for ground truth (tag: PP card check pending).

## Artifacts

- This report JSON: `data/reports/wo_daily_master_2026-10-31.json`
- Tickets report: `data/reports/daily_wo_tickets_report_2026-10-31.md`
- Pre-patch L5: `data/reports/wo_l5_pre_patch_and_pp_check_2026-10-31.md`
- NBA L5 card-window: `data/reports/nba_l5_card_window_audit_2026-10-31.json`
- CFB PRE_PATCH: `data/reports/cfb_board_vs_gamelog_l5_PRE_PATCH_2026-10-31.json`
- Mismatch causes: `data/reports/wo_l5_mismatch_causes_2026-10-31.md`
- PP screenshots needed: `data/reports/wo_pp_card_check_requested_10.md`
- Ranked lists: `outputs/2026-10-31/ranked/`
- Tickets: `outputs/2026-10-31/tickets/`
