# NFL season carryover (archive + preseason rebuild)

2026 context: W9 in progress → W9–W11 filter verdict ~late Nov (W12 fallback) → ~6 RS weeks of live use after verdict + playoffs. By W18 expect ~12k graded rows; thin props (kicking_points, Goblin pass) should clear n≥80 and become scannable.

Treat this year’s passing filters as **candidates**, not proof.

---

## At season end (archive — do not overwrite)

Keep immutable copies (date-stamp or `archive/nfl_2026/`):

| Keep | Path / artifact | Why |
|---|---|---|
| Training file | `Sports/NFL/data/nfl_leg_training_rows.csv` | Full-season graded legs + features |
| Filter locks | `Sports/NFL/data/nfl_prop_filter_locks.json` | Promotion rule, W6–8 diagnostics, dropped-leg notes |
| Filter scan script | `Sports/NFL/scripts/scan_nfl_prop_filters.py` | Choose W1–5 / holdout / W9–W11 judge pattern |
| Scan + movement + model reports | `nfl_prop_filter_scan_report.md`, `nfl_line_movement_report.md`, `nfl_leg_model_report.md`, count-model report | Audit trail |
| Line history DB | `data/line_history.db` (NFL rows + events) | Open→close movement; the 2025 backfill hole |
| Graded boards | `outputs/*/graded_nfl_*.xlsx` (main_cp + repo) | Reproducible rebuild |
| Step1 PP pulls | `Sports/NFL/data/step1_pp_nfl_*.csv` + any dated scrapes | Face/line truth |
| Keep-gate module snapshot | `utils/nfl_keep_gates.py` + `Sports/NFL/data/nfl_keep_fade.md` | What was live vs locked |
| O/D / pace / unit rank builds used in 2026 | `nfl_od_rankings_*`, pace/unit rank CSVs | Replay early-season badges |

Also freeze a one-line season summary: weeks covered, row count, which locks passed/failed/extended/dropped.

**Do not** delete or compact `line_history.db` NFL pulls — a full season of saved boards is what early-season backfill needed and did not have.

---

## Each preseason (rebuild — then re-confirm)

| Rebuild from scratch | Source | Note |
|---|---|---|
| Defense tiers (pass / rush / kick / opp rush OFF for tackles) | Prior RS + preseason boxes | Rosters/coaches reset |
| Pace tiers | Prior RS + early schedule totals | Do not copy 2026 labels blindly |
| Offense / OL / RB / WOPR soft stacks | Prior RS + preseason | Soft only until n recovers |
| Snap / injury feeds | Fresh caches | Null wrong-family snaps (tackles/sacks/kick) |
| Boxscore cache currency | ESPN / nightly ingest | Card-window L5 rules unchanged |

| Carry forward as candidates | Action on 2027 W1–5 |
|---|---|
| Any 2026 lock that cleared pooled W9–W11 (or W12) | Re-run `scan_nfl_prop_filters.py` choose on **2027 W1–5**; holdout later weeks; do not auto-live |
| Dropped-leg tracking | Keep in the W9–W11-style report every year |
| Goblin observe list | Still off until that year’s ledger confirms |
| Model / prop_side / count-model code | Re-fit walk-forward; W2–3 still noisy |

Early weeks (W1–3) stay thin — start from the tested candidate list, not an empty slate. Live ticket path stays on the prior-year gate until the new year’s promotion_rule clears.

---

## CFB (this year)

~14-week season, done early December — too late for a separate 2026 filter ledger.

If CFB lines are being scraped now: **keep saving them** into `line_history` (and dated step1). A full season of boards is the NFL backfill lesson.

---

## Cursor cues

- **Season end:** “Archive 2026 NFL training, locks, reports, and `line_history` NFL pulls under `archive/nfl_2026/`.”
- **Preseason:** “Rebuild NFL O/D + pace from prior RS; keep 2026 passed filters as candidates; re-confirm on 2027 W1–5 before live.”
- **After W11 (this year):** “Run the pooled W9–W11 (or W12) promotion check on `nfl_prop_filter_locks.json` — include dropped-leg HR; do not judge week-by-week.”
