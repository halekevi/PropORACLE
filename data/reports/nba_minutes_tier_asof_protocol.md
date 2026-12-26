# Preregistered: NBA minutes-tier as-of (Goblin / Standard)

**Protocol version:** `minutes_tier_1.0`  
**Status:** observe-only — no tickets until the bar clears on **forward frozen** nights.  
**Locked before looking.**

## Question

Do **rotation** or **bench** players (by as-of L5 average minutes) hit Goblin Overs / Standard O-U differently than **starters**?

## Universe

- Sport: **NBA** only (full-game).
- Props: **Points**, **Rebounds**, **Assists** (counting props; PRA out of primary — role mix muddies minutes).
- Pick types: **Goblin OVER**, **Standard OVER**, **Standard UNDER**.
- Source: graded_props history + as-of boxes (`game_date < D`).
- **One leg per player × prop × night** (Goblin/Std OVER = hardest line; UNDER = lowest line).
- VOID only with positive DNP evidence (same Overs/Unders). Report void rate by tier separately (voids out of hit-rate n).

## Minutes tiers (as-of L5 mpg)

Mean minutes in the **5 newest boxes strictly before** game date (need ≥5 games with minutes):

| Tier | L5 avg minutes |
|---|---|
| starter | ≥ 28 |
| rotation | ≥ 18 and &lt; 28 |
| bench | &lt; 18 |

Nights with &lt;5 prior boxes for the player are **unranked** (coverage only).

## Cushion (Goblin Overs)

`worst_of_five − line` using the same as-of L5 values for the prop. Bins: `&lt;0`, `0–1`, `1–2`, `≥2` (and report continuous).

## Cells

For each tier × pick family (Goblin OVER / Std OVER / Std UNDER) × prop (and pooled):

- Coverage first: nights, player-nights, legs, void_n, void_rate
- Decided HIT/MISS: n, hits, rate, Wilson **97.5%**, night-clustered **97.5%**
- **Control:** starter tier same pick family / prop. Δ = tier − starter; night-paired Δ 97.5%; **lift** only if Δ lo &gt; 0

## Bar (observe-only)

- Goblin: n≥100, ≥5 nights, Wilson or night lo **&gt; 0.70**
- Standard: n≥100, ≥5 nights, Wilson or night lo **&gt; 0.55**
- Plus Δ lo &gt; 0 vs starters for a “new candidate” claim

## Non-goals

- No matchup / D filter in this protocol.
- No ticket wiring.
- Changing cutoffs after looking → new protocol version.
