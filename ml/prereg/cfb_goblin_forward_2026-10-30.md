# Pre-registration: CFB Goblin OVER forward freeze

Frozen **2026-10-30**. Machine copy: `cfb_goblin_forward_2026-10-30.json`.
Logger: `utils/cfb_goblin_forward_shadow.py` (track `cfb_goblin_forward`).
Weekly: `scripts/cfb_goblin_forward_weekly.py`.
Nothing here is placed or shown on `/tickets`.

## Why freeze instead of ticket

Ledger gate-test (`data/reports/cfb_ledger_gate_test.json`, ties-as-MISS,
gate-first dedupe) finds **zero** CFB Goblin cells that clear Goblin-2
breakeven (~84.5% at 1.40x). Retro rates sit ~72–82% with Wilson lows
~63–71%. Receiving Yards L5=5+cover is closed at ~72–77% after the DNP /
zero-catch bound (`cfb_rec_gated_voids_check.json`); stop spending on that
cell. The useful move is a clean forward test on the still-interesting arms.

## Retro snapshot (not the prior)

| Arm id | Prop | Gate | HIT/N | Rate | Wilson lo |
|---|---|---|---|---|---|
| `receptions_l5eq5` | Receptions | step8 L5=5 | 48/59 | 81.4% | 69.6% |
| `rush_yds_stack` | Rush Yards | step8 L5=5 + cover + D | 19/23 | 82.6% | 62.9% |
| `pass_yds_l5_cover` | Pass Yards | step8 L5=5 + cover (skip D) | 44/58 | 75.9% | 63.5% |
| `pass_rush_own_l5_cover` | Pass+Rush Yds | **own-L5=5 + cover** (box cache) | **16/17 unique** (Wlo ≈73%); L5=5 alone 18/19 | — | THIN lead (n≈17); still short of 84.5% |

Receiving Yards Goblin OVER L5=5+cover: 166/216 = 76.9% (Wlo 70.8%);
sandwich-9 bound 166/228 = 72.8% (Wlo 66.7%). **Excluded**.

The step8 L5=5+cover Pass+Rush cell (2/3) is **not** this arm. step8 L5 is
blank on most Pass+Rush rows and almost never equals 5.

## Amendment 2026-10-30f — face L5 sample + prior-season fill on logged legs

Dated amendment (same freeze). Store face-window provenance on each logged leg
so early-season pads are recoverable after the board moves.

1. **`_leg_record` stores** `l5_sample_n`, `season_l5_flag`, and
   `prior_season_fill` (true when flag is PRIOR_SEASON_FILL or PRIOR_SEASON_L5)
   from the live board row at log time.
2. **`prior_season_fill` is not “L5 is padded.”** On CFB it tracks the 8-game
   fill that feeds L10. Thin face L5 is `l5_sample_n < 5`. Weekly report splits
   decided hits on that cut. Most 10/31 legs are `l5_sample_n = 5` even when
   the fill flag is set.
3. **Face arms stay comparable to retro** — same face L5 definition. Pass+Rush
   stays on own current-season box L5 (unchanged).
4. **10/31 backfill** is best-effort from PropORACLE step5b (indicative; not
   the live board). Unmatched legs stay null.

### Pass+Rush retro correction (box cache)

Recomputed on the same box definition the logger uses (includes games missing
from some actuals files, e.g. 10/03):

- own-L5=5: **18/19** unique player-games
- own-L5=5 + cover: **16/17** unique (Wilson lo ≈73%)

That replaces the earlier **10/11** (tape/actuals holes). Still too small to
promote — best of ~20 categories tested, well short of the 84.5% bar.

## Amendment 2026-10-30e — completeness guard, slip ids, board stamp, canonical log

Dated amendment (same freeze). Ops fixes after the 10/31 first-pass gap:

1. **Completeness guard.** Cover-gated arms (`rush_yds_stack`, `pass_yds_l5_cover`)
   warn and mark the run `incomplete` when the board has Goblin OVER L5=5
   candidates for that prop but the arm logged zero legs (typical blank
   `edge`/`cover`). Also warn when ≥50% of an arm’s candidates have blank edge
   even if some legs logged. Hook surfaces `incomplete` / `warnings` in
   goblin70 payload + stderr.
2. **Slip ids continue across reruns.** `_next_slip_idx` starts after the
   highest existing `CFBG2-{arm}-{date}-N`. Existing 10/31 collisions
   (`…-1/2/3` duplicated on merge) were renumbered to `…-12/13/14`.
3. **Board version stamp.** Each new leg/slip/run_check prefers the slate’s
   current `freeze_pre_tip_board` `content_sha256` (`board_sha_source=
   freeze_pre_tip_current`), else a face-set digest, plus `logged_at` (UTC).
   The 10/31 batch was stamped with freeze `d9cdfef472a951b5…` **approximate**
   — that freeze’s Receptions L5=5 set is 27 faces (23 overlap the 29 logged;
   6 log-only / 4 freeze-only). Treat it as nearest freeze, not exact selection
   board, until a matching freeze exists. `logged_at` on those 58 legs is the
   repair-rerun time `2026-10-31T13:49:00Z` (~9:49 ET).
4. **Canonical log.** `H:\PropORACLE\data\reports\track_comparison.jsonl` is
   canonical. After writes, CFB-forward rows are mirrored into
   `PropORACLE_main_cp` so weekly reports in either tree see the full set.

## Amendment 2026-10-30d — zero-fill team-scope + blank-team own-L5

1. **Zero-fill requires `(name, board_team)`.** A namesake on another team who
   has a different stat that night no longer triggers zero-fill → MISS. The
   night index stores `player_teams`; `_player_on_board_team` must match.
2. **Own-L5 name-only path refuses blank `team_abbr`.** Mixing blank box
   team_ids with namesakes is treated like multi-team (`own_l5_blank_team`).
   Weekly report prints `team_scoped` / `unscoped` / `blank_team` counts for
   the Pass+Rush arm.

## Amendment 2026-10-30c — grading / own-L5 / one-shot futility

Dated amendment (same freeze). Fixes before the 10/31 slate grades:

1. **Team-scoped grading.** `grade_pending` keys on `(player_fold, team)` with
   `cfb_abbr_lookup_keys` (BSU↔BOIS). Ambiguous name collisions stay ungraded
   (`grade_status=ambiguous_name_team`). No name-only fallback.
2. **Pass+Rush missing component → 0.** If the player is on that night’s
   actuals and both pass and rush yards are carried, a missing component
   counts as 0 (same idea as the master-tape zero-fill). Legs no longer drop
   out of the denominator when a QB has pass yards and no rush row.
3. **Own-L5 = current season only.** Window is the 5 newest box games on/after
   that season’s Aug 1, team-scoped when box `team_id` maps to an abbr.
   Prior-season rows are not used to fill; `own_l5_cross_season` is tagged
   when prior-season history exists but the gate still requires 5 current-
   season games.
4. **Futility one-shot.** Evaluate once at the first run where `n≥50` and once
   where `n≥70`. Write a `futility_checkpoint` log row; kill only if Wilson hi
   `<` BE on that look. No weekly re-tests after the checkpoint is recorded.

## Amendment 2026-10-30b — own-L5, futility, 2027 clock

Dated amendment to the same freeze (not a new pre-registration). Three fixes:

### 1. Pass+Rush uses own-L5 (not step8 L5)

Logger computes Pass+Rush from the box cache (`PASS_YDS + RUSH_YDS`) on the
player’s **5 newest games strictly before** `game_date`. Same definition as
`cfb_master_tape_own_l5.csv`:

- `own_l5_eq5` — all 5 **current-season** prior values `> line`
- `own_l5_cover` — `min(prior − line) >= 15` (cover floor)
- Arm fires only when both are true
- step8 `l5_over` / `edge` are **ignored** for this arm

Arm id renamed `pass_rush_l5_cover` → `pass_rush_own_l5_cover` (0 legs had
been logged under the old id). Box-cache retro lead: **16/17 unique with
cover** (Wlo ≈73%; treat as n≈17, not a priced result). Earlier 10/11 came
from actuals holes.

### 2. Futility checkpoints

At the **first** run where decided `n≥50`, and again at the first run where
`n≥70` (one look each — see amendment c):

- If Wilson 95% **upper** bound `<` the arm’s current breakeven → arm is
  **futility-killed**. Stop logging new legs for that arm.
- At ~75% observed, Wilson hi falls under 84.5% around n=70. At ~80% it does
  not trigger inside n=100.
- A futility kill is an honest early negative, not a promotion.

### 3. Clock runs through 2027 RS

- `game_date` after 2026-10-30 still required.
- Regular season only; bowls / postseason excluded (unchanged).
- **2026 alone cannot hit 100.** Retro unique pg/week (7 of 9 weeks with
  qualifiers, slightly high): Receptions ~9 → ~54 by 12/5; Pass Yards ~8 →
  ~47; Rush stack ~4 → ~26; Pass+Rush own-L5 ~1–2/week when it fires.
- First possible promotion decision is **mid-2027**. 2026 is a partial read
  only (futility may still fire).

### Expected outcome at flat 1.40x

Clearing 84.5% Wilson-lo needs about **92/100** hits. An arm that is truly
80% has Wilson-lo ≈ 71% at n=100. The most likely end state is every arm
**didn’t clear**. That is an acceptable honest negative. A real scraped
Goblin-2 quote well above 1.40x lowers BE toward 71–75% and can put
Receptions / Pass Yards in range — logging the quote at each capture stays
mandatory.

## Spec

| Item | Value |
|---|---|
| Sport | CFB regular season only (`season_class == regular`). CFB1H out. Bowls out. |
| Face | literal Goblin OVER on a board whose step1 stored `pick_type` |
| Side | OVER only |
| Timing | log before kickoff; `game_date` (ET) **after** 2026-10-30; continues through **2027 RS** |
| Dedupe | one leg per arm per (player, prop_canon, game_date); deepest Goblin line that still clears the arm gate |
| Shape | paper 2-leg Power, flat $20; pairs disjoint by player |
| Quote | real scraped N-correct via `utils.scraped_quote`. Flat 1.40x is shown when no scrape exists and does **not** meet the bar |
| Stake | flat $20, `placed=false`, `exclude_from_book=true` |

### Cover floors (frozen; yards / counts)

| prop_canon | floor | Source for cover |
|---|---|---|
| `pass_yds` | 15 | step8 directional `edge` |
| `rush_yds` | 8 | step8 directional `edge` |
| `rec_yds` | 8 | (excluded arm) |
| `rec` / `receptions` | 0.8 | N/A (L5-only arm) |
| `pass_rush_yds` | 15 | **own-L5** `min(prior − line)` |

### D

OVER vs Weak | Below Avg. Avg / unknown fail. **Pass Yards Goblin OVER
skips D**. Rush Yards keeps D. Receptions / Pass+Rush own-L5 do not require D
(D still recorded on the log row).

## Arms (promote independently)

| Arm | Qualifies when |
|---|---|
| `receptions_l5eq5` | prop `rec`, Goblin OVER, **step8** directional L5 = 5 |
| `rush_yds_stack` | prop `rush_yds`, Goblin OVER, step8 L5 = 5, step8 cover, D pass |
| `pass_yds_l5_cover` | prop `pass_yds`, Goblin OVER, step8 L5 = 5, step8 cover, D skipped |
| `pass_rush_own_l5_cover` | prop `pass_rush_yds`, Goblin OVER, **own-L5=5 + own cover** from box prior-5 |

A leg may qualify for at most one arm (prop partitions the set).
Futility-killed arms accept no new legs.

## Bar

Per arm, after 2026-10-30 (through 2027 RS):

1. ≥ **100 decided** legs (HIT / MISS). VOID / NO_ACTUAL / DNP do not count
   either way.
2. Wilson 95% lower bound ≥ breakeven of a **real scraped** all-Goblin 2-leg
   quote. Breakeven = `quote^(-1/2)`.
3. No real scrape → report flat 1.40x / 84.5% and `bar_met = false`.
4. Meeting the bar in one arm does **not** promote the others.
5. **Futility:** one-shot eval at first n≥50 and first n≥70; if Wilson hi
   `<` BE on that look → kill the arm.

## What happens if it clears

Nothing automatic. Weekly report + `scripts/report_track_comparison.py`.
User decides whether that arm becomes a keep-file ticket cell.

## Explicit non-goals

- Do not reopen Receiving Yards Goblin OVER on retro DNP / attach work.
- Do not loosen step8 L5=5 on Receptions / Rush / Pass, or the Pass-Yards skip-D asymmetry.
- Do not mix Standard onto these paper Goblin slips.
- Do not count pre-freeze ledger legs toward the 100.
- Do not treat 2026 partial n as a promotion decision.

## Sandwich reconciliation (Rec closed cell)

10 void pg sandwich rows → **9** unique matchups (Twitty 8/28+8/29). Bound
with 9 sandwich misses: **166/228 ≈ 72.8%, Wlo 66.7%**.

## Plumbing

- Canonical log: `H:\PropORACLE\data\reports\track_comparison.jsonl`
  (`track=cfb_goblin_forward`); mirrored to main_cp after each write
- Hook: `scripts/build_goblin70_tickets.py` after other observe shadows
  (payload includes `incomplete`, `warnings`, `board_sha`)
- Weekly: `py -3.14 scripts/cfb_goblin_forward_weekly.py` (reads tree-local
  log; run from PropORACLE or after mirror)
