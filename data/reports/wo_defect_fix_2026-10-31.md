# Defect fix confirmation — 2026-10-31

Built after Claude review of three defects. Do **not** use the prior 146-ticket set.

## (1) L10 gate restored on 4/5+ and Goblin

Rule: NBA ≥8/10 with n≥10; other sports ≥80% with n≥7.

| List | n | min L10 hits | min n | min rate |
| --- | ---: | ---: | ---: | ---: |
| NBA ranked_4of5 | **33** (was 139) | 8 | 10 | 0.80 |
| CFB ranked_4of5 | **14** (was 94) | 6 | 7 | 0.80 |
| NBA ranked_5of5 | 14 | 8 | 10 | 0.80 |
| CFB ranked_5of5 | 7 | 8 | 10 | 0.80 |
| NBA/CFB goblin_5of5 / goblin_4of5 | rewritten with same L10 gate | — | — | ≥0.80 |

Paths: `outputs/2026-10-31/ranked/*_ranked_4of5.csv`, `*_goblin_*.csv`  
Code: `scripts/wo_rebuild_ranked_lists.py` (`_l10_clears`)

## (2) Run-date boards only

| Sport | Board used | Notes |
| --- | --- | --- |
| TENNIS | `PropORACLE_main_cp/.../2026-10-31/tennis/step8_tennis_direction.csv` | Aug board under this checkout rejected (modal 2026-08-31). 5/5 now **17** with Oct 31 tips. |
| SOCCER | **skipped** | Only Aug board present — `no board for run date`. Lists emptied (incl. goblin leftovers). |
| MLB/CBB/WCBB | **skipped** | no board for run date |

Check: `wo_all_sports_readiness.board_matches_run_date` / `find_board`.

## (3) Best-of-the-day rebuilt under 1b

Built **2026-10-31T19:13:16-04:00** · tip buffer 30m · tags on legs.  
Index: `outputs/2026-10-31/tickets/best_of_day/_index_bestofday_*.md`  
Report: `data/reports/best_of_day_report_2026-10-31.md`

### Standard — who qualified
| Sport | Status | Top-3 after tip filter |
| --- | --- | --- |
| NBA | QUALIFIED | McDaniels O Reb 5.5 9/10 20:00; Kenrich U Pts 7.5 8/10 20:30 |
| CFB | QUALIFIED | Hardy O Rush 30.5 10/10 19:45 |
| NHL | skipped | Trouba 4PM + Cowan 7PM already started (now ~19:13) |
| NFL | skipped | only 5/5 face = Metchie TNF 10-29 (started) |
| SOCCER | skipped | empty 5/5 — no run-date board |
| TENNIS | skipped | all Oct 31 tips already tipped |
| GOLF | skipped | tips already tipped |

### Goblin — who qualified
| Sport | Status | Top-3 after tip filter |
| --- | --- | --- |
| NBA | QUALIFIED | Şengün / Amen / Vassell |
| CFB | QUALIFIED | Hardy / Colandrea / Brad Jackson |
| **NHL** | **QUALIFIED** | Backlund SOG 0.5 10PM; Fantilli SOG 1.5 8PM; Knies SOG 0.5 8PM |
| NFL | n/a | Goblins off tickets by rule |
| SOCCER | skipped | no run-date board / empty list |

Tags present on BOTD tickets (example Standard 2-leg header):  
`UNVERIFIED L5, pre-patch mismatch 24% (349/1470), PP card check pending`

Old “no game-log parquet” exclusions removed from BOTD index.
