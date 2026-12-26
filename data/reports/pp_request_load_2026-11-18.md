# PrizePicks request load — 2026-11-18

Goal: stop “Access is temporarily restricted” / DataDome 403 amplification while keeping
scheduled fetches (1AM / 5AM / 8AM / refresh / day-ahead) and line-move trackers
(`claude_ab_snapshot.py`, `claude_line_change_log.py`) through Nov 27+.

**No anti-detection work.** Changes are polite-client only: fewer requests, fail-fast on
403, multi-hour shared cooldown, skip empty/off-season boards.

## Before (measured from live logs)

| Run | Log | `403` hits | TLS `rotating` | session `warm` | Notes |
|---|---|---:|---:|---:|---|
| Daily 1AM 2026-11-18 | `run_daily_child_1am_2026-11-18_000100.log` | 46 | 8 | 25 | Parallel slate includes **WNBA** off-season |
| Daily 5AM 2026-11-18 | `run_daily_child_5am_2026-11-18_040037.log.stdout.tmp` | 44 | 8 | 26 | Same pattern |
| Late 8AM 2026-11-18 | `late_fetch_child_8AM_2026-11-18_070124.log` | 7 | 0 | 8 | Already fail-fast; skips WNBA/MLB |

### Burst anatomy (1AM WNBA)

Off-season WNBA still entered the parallel pipeline because `WNBAOffSeason` only covered
All-Star pause, not season end (`Date >= 2026-05-01` forever). One sport then burned:

1. HTTP page-1 with `max_403_retries=5` × TLS-profile rotation + session warm each retry
2. Second `in_game` flag / session wave → another 5 retries
3. CDP fallback (another PP hit)
4. No long shared cooldown, so later sports kept hitting a hot block

`claude_ab_snapshot` / line-change already **reuse on-disk step1** (no second PP board pull).

## After (expected from these patches)

| Change | Request effect |
|---|---|
| WNBA season end `2026-11-06` + MLB off-season gate in `run_pipeline.ps1` (not overridden by daily `-ForceAll`; use `PROPORACLE_FORCE_ALL_SPORTS=1`) | **0** PP requests for WNBA/MLB in Nov (was ~12+ failed attempts + warms at 1AM alone) |
| Daily inline late-fetch same MM-DD gate | Matches 8AM late_fetch; no Nov MLB/WNBA |
| First 403 → stop + `mark_datadome_cooldown(240)` (WNBA + NBA HTTP) | Worst case **1** GET per sport then all tasks skip for 4h |
| Default `max_403_retries=0`, waves=1 | Removes ~10 TLS-rotation retries per blocked sport |
| Shared stamp checked by late_fetch / cascade / step1 | Later sports/tasks do not re-hammer |

**Conservative before → after for a blocked Nov 1AM:** ~46 logged 403 mentions → ≤1–2 real 403s then quiet for 4 hours. Happy path (no block): drop WNBA/MLB empty fetches entirely (~2 sports × multi-page + CDP paths).

## Official / licensed feed check

- PrizePicks does **not** publish a documented public partner API for prop boards.
- Third-party aggregators (The Odds API, OpticOdds, PreciseAPI / similar) sell props odds
  feeds; none are an official PrizePicks board mirror with Goblin/Demon/Standard faces
  and N-correct payouts. Cost is typically subscription (hundreds+/mo) and still needs
  mapping work; payout capture would remain CDP/manual.
- **Recommendation:** stay on polite PrizePicks HTTP/CDP for boards; do not buy a
  third-party feed solely for this restriction. Revisit only if home-IP blocks persist
  after load cuts for several days.

## Recommended option (implemented)

**Option A — polite load cut (this patch set):**

1. Fail-fast on 403; 4h shared cooldown; no TLS-rotation retries after a block
2. Skip WNBA/MLB off-season (and All-Star) in pipeline + daily late-fetch
3. Keep schedules + ab/line trackers; share step1 disk cache (already true for ab/line)

Not chosen: proxy/fingerprint rotation, CAPTCHA solvers, or “disguise” clients.

## Backups

`*.bak_20261118` next to:

- `utils/prizepicks_cdp.py` (dev + live)
- `Sports/WNBA/step1_fetch_prizepicks.py` (dev + live)
- `Sports/NBA/scripts/step1_fetch_prizepicks_api.py` (dev + live)
- `run_pipeline.ps1` (dev + live)
- `scripts/run_daily.ps1` (live)

## Diff summary

- `prizepicks_cdp.py`: default cooldown **240m** (was 30–45)
- WNBA/NBA HTTP: first 403 marks cooldown and exits; cooldown check before fetch
- `run_pipeline.ps1`: `WNBA_SEASON_END`, true off-season; MLB off-season gate
- `run_daily.ps1`: late-fetch skips WNBA/MLB when MM-DD outside 03-15..11-05
