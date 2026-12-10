# NBA features cutover definitions (2026-12-10)

Cutover stays **OFF**. Definitions aligned to what the ranker and tickets already read.

## L5 / L10 sample size

| | Live chain (step4 → step5) | Features join (after fix) |
|---|---|---|
| Window | Last N games with minutes > 0 (skip DNP-zero), card window RS+playoffs | Same: filter played first, then last N |
| `l5_n` / `l10_n` | `line_games_played_5` / `line_games_played_10` (incl. pushes) | Same played count |

Root cause of the earlier 93%/92% miss: features used `window_hits(prior.tail(N))` (calendar-then-drop DNP). Step4 walks calendar and skips DNP until N played games.

## Defense rank

| | Live (step3 / ranker / tickets) | Features (after fix) |
|---|---|---|
| Source | `defense_team_summary.csv` → **`OVERALL_DEF_RANK`** + `DEF_TIER` | Same CSV / same column as `opp_def_rank` |
| Not used for cutover | `DEF_RANK` (different composite; ~12% identical to OVERALL) | Day-as-of L10 pts-allowed kept only as `opp_pts_def_rank_l10` |

Decision: **step3 `OVERALL_DEF_RANK` is the correct live source.** The 9.59% match was a wrong compare (L10 pts-allowed vs `DEF_RANK`).

## Parity after alignment (2026-12-10)

All compared columns **100.00%** on rows both fill (n=10,677 for L-windows; n=11,344 for defense). Combo / unmapped props (`join_via=no_prop`, 667 rows) are out of the n-bar until a combo box path exists.

## Combo / no_prop gap (option 2 for first night)

`join_via=no_prop` (~667 rows, ~6%) is **not** Pts+Rebs / Pts+Asts / Pts+Rebs+Asts. Those Points-group props already map (`pr`/`pa`/`pra`) with l5 fill 100%.

`no_prop` is:

- two-player faces: `Points (Combo)`, `Assists (Combo)`, `Rebounds (Combo)`, `3-PT Made (Combo)`
- `Double-Double` / `Triple-Double`

**First-night plan (option 2):** cutover overlays only rows with `join_via` in {id, name} and `l5_n>0`. Combo / DD / TD stay on the old step4–8 chain. Helper: `utils/nba_features_cutover.py` (env `PROPORACLE_NBA_FEATURES_CUTOVER`, default **OFF**). Combo parity is reported under `combo_no_prop_parity` in the parity JSON.

## 11,344 vs 9,695 row count

No missing slate. Same 9,695 `projection_id`s on both sides.

| Frame | Rows | Why |
|---|---:|---|
| step5 / cutover dry-run input | 9,695 | one row per prop face (Goblin/Demon/Standard) |
| features parquet | 11,344 | +1,649 Standard **UNDER** copies (`9,695 + 1,649 = 11,344`) |

Dry-run `overlaid=9,294` / `kept_old=401` is the **OVER** (step5) grain: 9,294 filled + 401 `no_prop` = 9,695. Features also store Standard UNDER for those same Standard faces; cutover matches side when overlaying, so Unders are not dropped — they are just not a second step5 row.

Cutover still waits on tonight’s run.
