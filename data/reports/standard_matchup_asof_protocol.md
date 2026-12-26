# Preregistered: Standard matchup as-of test

**Protocol version:** `1.2`  
**Prior:** `1.1` ran once — **inconclusive** (not a clean zero). Thin cells; almost all NBA points; L5=5 untested (n≈1).  
**Status:** observe-only — do not wire tickets.  
**Locked before looking.** Changing a cutoff after seeing results → new protocol version (another test; bar tightens).

## Idea under test

Whether a **star** (top-5 by as-of volume in that prop) with **recent consistency** against the line, facing a **weak/strong defense**, makes Standard props hit more than the same stars against average defenses.

## Sports / props

| Sport | Prop |
|---|---|
| NBA | Points |
| NFL | Passing Yards / Pass Yards, Rushing Yards / Rush Yards |
| CFB | Pass Yards, Rush Yards |

## Universe (per slate night D)

1. Standard faces for that sport×prop on night D.
2. Rank by as-of average (`game_date < D`); prefer current season, pad if &lt;4; need ≥4 games. Record `asof_games` / `asof_season_n` / `asof_padded`.
3. Top 5 players that night.
4. One leg per player-night × side (hardest line).

## Defense ranks

- Allowed/pg, `game_date < D`. Min games: **NBA 10**, **NFL/CFB 4**.
- Top 5 / bottom 5 / middle 10 (same as 1.1). Early-season stratum if ranked n_teams &lt; 80% of full league.

## Arms

| Side | Matchup | Control |
|---|---|---|
| OVER | bottom-5 D | middle-10 |
| UNDER | top-5 D | middle-10 |

## Consistency gates (co-primary in 1.2)

| Gate | Rule |
|---|---|
| `ungated` | matchup only |
| `l5ge4` | directional L5 ≥ 4 of 5 as-of |
| `l10ge8` | directional L10 ≥ 8 of 10 as-of |

`l5eq5` stays **descriptive only** (known thin). Primary multiplicity: pooled props × side × {ungated, l5ge4, l10ge8}.

## Inference (unchanged from 1.1)

- Coverage first; Wilson 97.5%; night-clustered rates; night-paired Δ with 97.5% bootstrap; lift only if Δ lo &gt; 0.
- Windows: all nights + latest 30% OOS.
- Ticket bar observe-only: n≥100, ≥5 nights, rate lo &gt; 55%, Δ lo &gt; 0. Not wired.

## How to read

- **Inconclusive:** no lift, but test n too small or Δ band too wide to rule out a meaningful effect.
- **Clean zero:** adequate n, Δ lo ≤ 0 and rates near control in both halves.
- **Candidate:** lift in both all + OOS; still needs forward freeze before tickets.
