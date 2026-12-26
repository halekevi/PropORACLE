# NBA Standard gate search (20261031_123038)

- Featured Standard faces matched to game-log: **26660**
- Train nights: **54** (18605 faces) / Holdout nights: **36** (8055 faces)
- Gates tried (direction×combo): **1392**
- Train screen survivors (night_low≥0.55, n≥100): **0**
- Rough expected false winners @5% among sized gates: **39.8**
- Spread/total gates: **deferred**

## HOLDOUT results

| Gate | Dir | Hold n | Rate | Night 95% low | Wilson low | Reg n | Reg rate | Verdict |
|---|---|---:|---:|---:|---:|---:|---:|---|
| _(no train survivors)_ | | | | | | | | |

**Verdict:** On the cleaned same-phase game-log, **no Standard gate** cleared the train screen (night-clustered 95% low ≥ 55% with n≥100 / ≥30 player-nights / ≥15 nights). Holdout was not opened for promotion. This matches the prior “flat Overs / thin Unders” finding — useful as a stop signal until forward tracking or a different feature set.

Closest train UNDER near-misses (sized, night_low just under 55%):

| Gate | n | Rate | Night low |
|---|---:|---:|---:|
| gap_l10>0 & line_above_mean & role_starter | 207 | 63.8% | 54.9% |
| L5≥4 & gap_l10>0 & role_starter | 151 | 62.3% | 54.4% |
| gap_l10>0 & role_starter | 648 | 59.4% | 53.3% |

OVER tops sit ~49% night_low — no edge. `line_above_mean` UNDER alone is only 52.5% (night low 50.2%) on this table — the earlier 58% lead does not reproduce under same-phase L5/L10.

Tried log: `H:\PropORACLE\data\reports\nba_standard_gates_tried_latest.csv`
Holdout: `H:\PropORACLE\data\reports\nba_standard_gates_holdout_latest.csv`
Candidates JSON: `H:\PropORACLE\data\reports\nba_standard_gate_registry_candidates.json`

