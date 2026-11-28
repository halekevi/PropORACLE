# Pipeline contract (uniformity without sabotage)

**Status:** freeze / advice. No mass renames or deletes until a sport is explicitly chosen.  
**Last agreed:** 2026-11-28 (Kevin + Cursor).

This contract is the first step. It changes nothing on disk except this document.

## Hard operator rules

1. **Live-run quiet hours** — Do not apply structural changes (path aliases, output redirects, script moves) while scheduled jobs are running: **9 PM** day-ahead, **5 AM**, **10:30 AM**, **4:30 PM** (Eastern). Work **between** runs. After any change, verify the **next** scheduled run succeeded.
2. **Clean-run week** — Do not delete undated `Sports/*/step8_*.xlsx` (or other undated step artifacts) until there is a **full week of clean dated** `outputs/<YYYY-MM-DD>/<sport>/step8_*_direction_clean*.xlsx` for that sport. Hard rule.
3. **Claude scripts** — Keep Kevin/Claude helpers under a clear prefix in the main tree:
   - `scripts/claude_*.py` (one-offs / studies)
   - `scripts/claude_<sport>/` (e.g. `scripts/claude_nfl/`)
   Do not scatter new Claude scripts into sport roots or repo root. Fold stragglers into this prefix under the same contract; do not rename production step1–8.
4. **Alert watch** — After each change, check the alert / pipeline log for new **missing board** (and related step8-not-found) warnings. Those are the first sign combined/G70 lost a sport board.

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
| **9** | Sport-local tickets (optional) | local only; live card is combined + Goblin-70 |

Optional lettered steps (4b, 6e, …) are inserts. Core numbers stay 1–8.

## Output contract (source of truth)

- **Canonical step8 for combined / Goblin-70 / rankers:**  
  `outputs/<YYYY-MM-DD>/<sport>/step8_<sport>_direction_clean.xlsx`  
  (or dated filename `step8_<sport>_direction_clean_<date>.xlsx` under that tree).
- Undated copies under `Sports/<SPORT>/` may remain as **legacy mirrors** until the clean-run week passes.
- Combined (`scripts/combined_slate_tickets.py`) and Goblin-70 (`scripts/build_goblin70_tickets.py`) must prefer dated outputs. Do not make undated sport-root files the sole input.
- **Railway / live paths stay fixed** while the site depends on them (`ui_runner/templates/tickets_latest.json`, publish scripts). Do not relocate those in the same change as sport step moves.

## Layout (target; migrate slowly)

```text
run_pipeline.ps1                 # orchestrator entry
scripts/                         # cross-sport + claude_* + combined/G70/grader
utils/                           # shared libs
Sports/<SPORT>/scripts/          # sport step1–8 (or scripts/pipeline/ — one style per sport)
outputs/<date>/<sport>/          # canonical step artifacts
ui_runner/  mobile/              # app only
data/reports/  logs/             # reports + alerts
```

- Prefer **alias / thin wrappers** over moving WNBA, MLB, CFB, or CBB scripts.
- **One sport at a time.** Soccer is the cleanest template when a migration is requested.
- Never rename step numbers mid-season without updating `run_pipeline.ps1` and every sport runner in the **same** change.

## Combined / Goblin-70

- One combined engine: `scripts/combined_slate_tickets.py`.
- One Goblin-70 engine: `scripts/build_goblin70_tickets.py --write-web` (then payout capture + `Publish-LiveSite.ps1`).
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
