# Line tracker schedule spec

Status: spec and dry-run only. The Windows task is not changed until approval after 11:00 PM ET on 2026-12-13. No PrizePicks request is made by this step.

Base branch: `cursor/calibrated-slice-shadow`.

## Task being replaced

Confirmed from Task Scheduler, not yet disabled:

| Field | Current value |
|---|---|
| Name | `PropOracle - Line Tracker` |
| Command | `pwsh.exe -File H:\PropORACLE_main_cp\scripts\run_line_tracker.ps1` |
| Evening trigger | Daily 6:00 PM, every 30 minutes, for 8 hours |
| Day trigger | Daily 3:00 AM, every 1 hour, for 14 hours |
| Script behavior | `run_line_tracker.ps1` calls `scripts/watch_tomorrow_props.py` and skips PrizePicks until 2026-12-13 23:00 ET |

The replacement must not run beside this task. After approval, disable `PropOracle - Line Tracker` and register the paced task. Do not leave both enabled.

## Sport list

`config/active_sports.json` is the source. The tracker requests card sports only.

Moved to inactive on 2026-12-13:
- `CFB1H`
- `EUROGOLF`

Left active:
- NBA, NBA1Q, NBA1H, NFL, NFL1Q, NFL1H, NHL, NHL1P, CBB, WCBB, CFB, SOCCER, TENNIS, GOLF

Named soccer leagues stay in the file with `card: false`. They are league ids under SOCCER, not separate tracker requests. MLB and WNBA stay inactive. GOLF stays active; a zero-row board backs off instead of being dropped from the list.

This cleaned list is on `cursor/line-tracker-schedule-spec`. The live `H:\PropORACLE_main_cp\config\active_sports.json` is unchanged until after the 9 PM day-ahead run.

## Request cap

N = 20 PrizePicks requests per rolling hour. One sport per request, at least 180 seconds apart, plus 20–80 seconds of jitter. Opening, intraday, and morning checks share this cap.

## Windows

- Opening watch: 5:00 PM ET through 2:00 AM ET. 1:00 AM is inside this window.
- Quiet hours: 2:00 AM to 5:00 PM ET, except the morning checks.
- Morning checks: 4:45–5:30 AM and 7:45–8:30 AM ET, for line moves before early bets.
- A sport's opening check stops when tomorrow returns any rows. Intraday then checks that sport at most once per hour until game start.
- Zero rows: backoff 30 minutes, then 1 hour, 2 hours, 4 hours, capped at 6 hours. A later board with rows clears the backoff.

## Freeze and cooldown

Lines freeze after `start_time`. Before every sport request, honor `data/cache/pp_datadome_cooldown.stamp`.

## Replacement task, not registered

| Field | Value |
|---|---|
| Name | `PropOracle - Line Tracker Pace` |
| Replaces | `PropOracle - Line Tracker` |
| Trigger | Daily, start 12:03 AM, repeat every 3 minutes for 24 hours. The runner skips quiet hours. |
| Action | `py -3.14 H:\PropORACLE_main_cp\scripts\line_tracker_pace.py --once` |
| Working directory | `H:\PropORACLE_main_cp` |
| Request cap | 20 per rolling hour |

## Dry-run

```powershell
py -3.14 scripts/line_tracker_dry_run.py
```
