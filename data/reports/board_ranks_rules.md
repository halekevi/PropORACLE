# Board rank rules (testable)

Rank direction: **1 = best** (offense = most production; defense allowed = fewest).

## Prop → unit axis (CFB)

| Prop family | Own offense column | Opp defense column |
|---|---|---|
| Rush Yards / Rush Attempts / Longest Rush | `off_rush_rank` | `def_rush_rank` |
| Pass Yards | `off_pass_rank` | `def_pass_rank` |
| Pass TDs | `off_pass_td_rank` | `def_pass_td_rank` |
| Receptions / Receiving Yards | `off_rec_rank` | `def_pass_rank` |
| Rec TDs | `off_rec_td_rank` | `def_rec_td_rank` |
| Kick / FG / PAT | `off_kick_pts_rank` | `def_kick_pts_rank` |
| Other / points | `off_points_rank` | `def_points_rank` |

NFL: rush → rush O/D; pass/rec → pass O / pass D; else points O/D.

## Matchup label (`matchup_support`) — defense only

Band size = `floor(0.40 × n)` where `n` is national size (CFB 137, NFL 32).

- **Elite D** = `opp_def_rank ≤ band` (top 40%, 1 = best).
- **Weak D** = `opp_def_rank > n − band` (bottom 40%).

| Direction | FOR | AGAINST | MIXED |
|---|---|---|---|
| OVER | Weak D | Elite D | neither |
| UNDER | Elite D | Weak D | neither |

Own-offense rank is **not** used here.

## Combined matchup flag (`matchup_both`) — offense + defense

Same 40% band. Score each side for the pick direction, then:

- FOR if score ≥ 1
- AGAINST if score ≤ −1
- MIXED otherwise

| Direction | Own O elite | Own O weak | Opp D weak | Opp D elite |
|---|---|---|---|---|
| OVER | +1 | −1 | +1 | −1 |
| UNDER | −1 | +1 | −1 | +1 |

Mid band = 0. Flag only — never drops a leg.

Example: own 46/137 (elite) + opp **70**/137 (mid) on an **OVER** → score +1 → **FOR**.
On an **UNDER** → score −1 → **AGAINST**.

Note: CLEM 51/137 is still inside the elite band (1–54 of 137), so elite O + elite D → **MIXED** for both directions. The “middling” feel of 51th is a rank-stability issue — use `opp_def_ypg_vs_nat` for the steadier read.

## Rate context (steadier than early-season ranks)

| Column | Meaning |
|---|---|
| `own_off_ypg` | Own team category yards/points per game |
| `opp_def_ypg_allowed` | Opponent allowed rate for that category |
| `nat_avg_off_ypg` / `nat_avg_def_ypg_allowed` | National means on the rank file |
| `own_off_ypg_vs_nat` | own − nat avg (positive = above-average offense) |
| `opp_def_ypg_vs_nat` | opp allowed − nat avg (positive = softer than average for overs) |

## Combo rows

A row is a **combo** when any of:

1. `team` contains `/` (e.g. `CAR/GB`), or
2. `prop` contains `combo`, or
3. `player` contains ` + `.

For combos: `own_off_*`, `opp_def_*`, `pts_*`, and `matchup_support` are **blank**.
There is no single team offense or single opponent defense for a two-player slip.
Combos stay **off tickets** (unchanged).

## Player ranks

**NFL:** `nfl_player_prop_share.csv` (+ step8 Team/League Rank when present).

**CFB:** `Sports/CFB/data/reference/cfb_player_volume.csv`

| Prop axis | Volume share used |
|---|---|
| Rush / Rush TD / Longest Rush | `rush_att_share` |
| Pass / Pass TD | `pass_att_share` |
| Rec / Rec TD / Receptions / Receiving Yards | `rec_tgt_share` |

- `player_team_rank` — within team
- `player_conf_rank` — within conference (via unit-rank conference)
- `player_nat_rank` — FBS-wide on that share

Blank for kick / fantasy / other props with no volume share, and for combos.

## Freshness / no lookahead

- CFB: rebuild from ESPN; fail board build if any `updated_at` is older than 3 days.
- NFL: `rank_as_of = board date`; only games with `date < rank_as_of` enter the ranks.
- WNBA / NHL / MLB: stub files only until game-log tables exist — do not use for tickets.
