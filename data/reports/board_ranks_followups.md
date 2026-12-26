# Board ranks — settled state + open follow-ups

Updated: 2026-10-31

## Settled (CFB 2026-10-31)

- Canonical freeze: `data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/sha=d9cdfef472a951b5.parquet`
- `current.json` points at that sha (`frozen_at` 2026-10-31T13:39:22Z / 9:39 AM ET).
- Rank + matchup + ypg columns are on the freeze. Player ranks from `cfb_player_volume.csv` (~2117/6349); transfers / kick / fantasy stay blank.
- Rules: `data/reports/board_ranks_rules.md` (`matchup_support`, `matchup_both`, rate columns).
- Labels are **flags only** — not hit rates until graded.

## After tonight’s CFB games (first matchup test)

When CFB games for 2026-10-31 finish:

1. Grade the slate as usual (HIT/MISS/VOID).
2. Keep the pre-tip freeze rank columns on the graded rows (join by player/team/prop/line from `sha=d9cdfef4…`).
3. Report hit rates by `matchup_support` and `matchup_both` (FOR / MIXED / AGAINST), and by `opp_def_ypg_vs_nat` bands if useful.
4. n is small on night one — log only; do not wire into ticket gates.

These are the first graded rows that include the new rank columns.

## Still open (other work)

1. **NBA game-log** — five fixes before any Standard gate search: All-Star, 2025 preseason labels, play-in tag, 25 nameless rows, starter flag from minutes; plus reason for ~128 missing graded player-nights and L5/L10 same-phase rule.
2. **NFL Sunday freeze** — before 1 PM ET; rank columns already on the board path.
3. WNBA / NHL / MLB ranks stay blocked until game-log tables exist.
