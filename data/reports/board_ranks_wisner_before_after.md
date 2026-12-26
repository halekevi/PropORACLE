# CFB rank refresh — Wisner / Geriner / Henry

Source: git `HEAD` file (`updated_at=2026-10-14`, games 5–7) vs live rebuild (`updated_at=2026-10-31`, games 7–9).

## Mapping check (unchanged)

| Player | Prop | Axis | Own offense col | Opp defense col |
|---|---|---|---|---|
| Quintrevion Wisner | Rush Yards | **rush** | `off_rush_rank` | `def_rush_rank` |
| Holden Geriner | Pass TDs | **pass_td** (was incorrectly `pass` before this fix) | `off_pass_td_rank` | `def_pass_td_rank` |
| Malachi Henry | Receptions | **rec** | `off_rec_rank` | `def_pass_rank` |

Rush Yards → rush rank mapping did **not** change.

## Before → after

### Quintrevion Wisner (FSU vs CLEM) — Rush Yards UNDER

| | Own rush O | Opp rush D (CLEM) | CLEM rush allowed YPG | Games (FSU / CLEM) |
|---|---|---|---|---|
| BEFORE | 43/137 | **100/137** | 164.6 | 6 / 5 |
| AFTER | 46/137 | **51/137** | **131.3** | 7 / 7 |

CLEM’s allowed rush YPG fell ~33 yards with two more games. That is a real rate move, not a category remap. Matchup UNDER into opp D 100 → AGAINST (elite under old thirds rule); into 51/137 → MIXED under the written 40% band (elite = ranks 1–54).

### Holden Geriner (PITT vs GT) — Pass TDs UNDER

| | Own pass O (yards axis, old) | Opp pass D | Own pass_td O | Opp pass_td D | Games |
|---|---|---|---|---|---|
| BEFORE | 16/137 | 66/137 | 9/137 | 73/137 | 6 / 5 |
| AFTER | 12/137 | 41/137 | 15/137 | 87/137 | 8 / 7 |

Boards now use the **pass_td** columns for Pass TDs (fix). Prior attach used pass-yards D.

### Malachi Henry (CIN vs UTAH) — Receptions UNDER

| | Own rec O | Opp pass D (UTAH) | Own rec YPG | Opp pass allowed YPG | Games |
|---|---|---|---|---|---|
| BEFORE | 98/137 | 67/137 | 196.8 | 206.2 | 5 / 5 |
| AFTER | 77/137 | 92/137 | 220.7 | 224.1 | 7 / 7 |
