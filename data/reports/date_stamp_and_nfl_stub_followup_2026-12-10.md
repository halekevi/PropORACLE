# Date-stamp audit + NFL stub follow-up (2026-12-10)

## 1. Date stamps across sports

| Source | Stamp | Late-tip tip+1? |
|---|---|---|
| CBB `cbb_boxscore_cache.csv` | ESPN `event.date` → YYYYMMDD (UTC) | **Yes — 7/7** on tonight's late tips |
| CBB `proporacle_ref.db` | ISO tip-local | **No — 7/7 tip ET day** |
| WCBB cache | same ESPN YYYYMMDD path | same mechanism; thin late-tip sample today |
| NHL/NFL/CFB/WNBA/MLB/soccer boxes via `load_boxes` | ISO `YYYY-MM-DD` | no tip+1 hits in board↔box join samples |
| Tennis master | `match_date_utc` date | UTC by design |
| NBA | no boxes in this tree today | master uses strictly-before on its own box path |

**Live runs affected:** 1AM / 5AM refreshes that re-attach after a game is final can bake the own-game box into L5/L10 when the cache uses UTC tip+1 and the cut is slate/folder date. Those legs are already played (not bettable); graded history may still hold them.

**CBB fix already landed:** tip-ET cut from `start_time` in live step5b + features.

## 2. Masters

Probe (`master_leak_probe_2026-12-10.json`): **0 / ~2000** rows per sport had `prior_max >= prop_date` — the strictly-before cut holds against ref boxes.

CBB master reads **ref DB** (tip ET stamps), not the UTC cache. Residual risk is only slate `game_date = tip+1` with tip-day box included as “yesterday.” Not confirmed as a mass leak. Optional: rebuild CBB master with tip-ET prop dates before Goblin re-tests.

## 3. NFL Pass Att/Cmp stubs

**Live chain was the broken average.** `_pass_count` kept `PASS_ATT=0` rows; caches stamp `MIN=1.0`, so DNP-zero did not drop them.

**Fix:** skip Pass Attempts / Completions / Pass Yards when `PASS_ATT <= 0` in football step5b (NFL+CFB).

**Proof:** Kirk Cousins Pass Attempts L5 **21.8 → 34.4** (zeros removed from window). All Pass Att/Cmp faces: **0** L5 zeros after rebuild.

Rebuilt `outputs/2026-12-10/nfl/step5_nfl_with_stats.csv` and copied to `Sports/NFL/data/outputs/`.
