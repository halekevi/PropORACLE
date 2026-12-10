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

Cutover still waits on tonight’s run.
