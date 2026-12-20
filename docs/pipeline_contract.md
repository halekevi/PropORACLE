# Pipeline contract (uniformity without sabotage)

**Status:** live. Cursor + Task Scheduler share `H:\PropORACLE_main_cp` on **`main`**.  
**Last agreed:** 2026-11-28 (Kevin + Cursor) — consolidate; retire dual-folder patching.

## Hard operator rules

1. **Single live folder** — Edit and schedule from `H:\PropORACLE_main_cp` only. Stay on **`main`**; no branch switching here. Experiments = second worktree, merge when green. Do not retarget Task Scheduler to `H:\PropORACLE`.
2. **Live-run quiet hours** — Do not edit during runs: **9 PM–midnight**, **5–7 AM**, and mid **10:30 AM** / **4:30 PM** refreshes (Eastern). Prefer **11:30 AM–2 PM** and **7–8:30 PM**. After any change, verify the **next** scheduled run log + `logs/pipeline_alerts.log`.
3. **Clean-run week** — Do not delete undated `Sports/*/step8_*.xlsx` (or other undated step artifacts) until there is a **full week of clean dated** `outputs/<YYYY-MM-DD>/<sport>/step8_*_direction_clean*.xlsx` for that sport. Hard rule.
4. **Claude scripts** — Canonical home is this tree:
   - `scripts/claude_*.py` (one-offs / studies)
   - `scripts/claude_<sport>/` (e.g. `scripts/claude_nfl/`)
   Do not scatter into sport roots or repo root. Fold stragglers into this prefix; do not rename production step1–8.
5. **Alert watch** — After each change, check for new **missing board** / step8-not-found warnings. Those are the first sign combined/G100 lost a sport board.
6. **Small commits** — Tested, small changes only; confirm 4:30 PM / 5 AM (or next window) afterward.

## Canonical step meaning (all sports)

| Step | Job | Canonical artifact |
|---|---|---|
| **1** | Fetch PrizePicks board | `step1_<sport>_*.csv` (+ optional raw JSON) |
| **2** | Pick types / normalize | Goblin / Standard / Demon columns |
| **3** | Defense / matchup attach | `def_tier` / sport-specific axis |
| **4** | Player stats | stats / raw L5 inputs |
| **4b/c/…** | Sport inserts only | weather, lineup, injury — **never renumber** core 1–8 |
| **5** | Line hit rates | directional L5 / L10 vs today’s line |
| **6** | Role / game context | usage, schedule, sport context |
| **7** | Rank / score | `step7_*_ranked.xlsx` |
| **7b** | Shared edge overlay | same entry path for every sport that uses it |
| **8** | Direction + clean board | **`step8_<sport>_direction_clean.xlsx`** |
| **9** | Sport-local tickets (optional) | local only; live card is combined + Goblin-100 |

Optional lettered steps (4b, 6e, …) are inserts. Core numbers stay 1–8.

## Output contract (source of truth)

- **Canonical step8 for combined / Goblin-100 / rankers:**  
  `outputs/<YYYY-MM-DD>/<sport>/step8_<sport>_direction_clean.xlsx`  
  (or dated filename `step8_<sport>_direction_clean_<date>.xlsx` under that tree).
- Undated copies under `Sports/<SPORT>/` may remain as **legacy mirrors** until the clean-run week passes.
- Combined (`scripts/combined_slate_tickets.py`) and Goblin-100 (`scripts/build_goblin100_tickets.py`) must prefer dated outputs. Do not make undated sport-root files the sole input.
- **Railway / live paths stay fixed** while the site depends on them (`ui_runner/templates/tickets_latest.json`, publish scripts). Do not relocate those in the same change as sport step moves.

## Layout (target; migrate slowly)

```text
run_pipeline.ps1                 # orchestrator entry
scripts/                         # cross-sport + claude_* + combined/G100/grader
utils/                           # shared libs
Sports/<SPORT>/scripts/          # sport step1–8 (or scripts/pipeline/ — one style per sport)
outputs/<date>/<sport>/          # canonical step artifacts
ui_runner/  mobile/              # app only
data/reports/  logs/             # reports + alerts
```

- Prefer **alias / thin wrappers** over moving WNBA, MLB, CFB, or CBB scripts.
- **One sport at a time.** Soccer is the cleanest template when a migration is requested.
- Never rename step numbers mid-season without updating `run_pipeline.ps1` and every sport runner in the **same** change.

## Combined / Goblin-100

- One combined engine: `scripts/combined_slate_tickets.py`.
- One Goblin-100 engine: `scripts/build_goblin100_tickets.py --write-web` (then payout capture + `Publish-LiveSite.ps1`).
- Variant JSON files (`*_goblin_only`, strong recombo, …) are **outputs**, not parallel engines.

## Safe rollout order

1. This contract (docs).
2. **Started 2026-11-28:** `Copy-DatedSlateOutput -SportFolder` dual-writes flat dated + `outputs/<date>/<sport>/` mirrors; NHL gained `Publish-NhlStep8Artifacts` (only + parallel). Undated `Sports/*/outputs` mirrors unchanged. No deletes.
3. Alias wrappers if needed — no deletes.
4. One sport path cleanup (Soccer-shaped) when explicitly requested.
5. After ≥7 clean dated days for that sport → then consider removing undated mirrors.
6. After each step: next scheduled run green + no new missing-board alerts.

### Phase 2 watch (next scheduled run after this change)

- Confirm no new **missing board** / step8-not-found alerts.
- Spot-check `outputs/<date>/<sport>/step8_*_direction_clean.xlsx` and flat `outputs/<date>/step8_*_<date>.xlsx` after 10:30 / 4:30.

## Related

- [CANONICAL_PIPELINES.md](./runbooks/CANONICAL_PIPELINES.md) — which orchestrators to run
- Live publish: `.cursor/rules/publish-live-tickets.mdc`
