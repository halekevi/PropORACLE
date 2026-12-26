# Standard matchup as-of (protocol 1.2)

Generated: 2026-10-31T01:45:58.308199+00:00

Observe-only. **Primary = pooled** × {ungated, l5ge4, l10ge8}. l5eq5 descriptive only. Lift only if Δ 97.5% lo > 0. Tickets not wired.

## Plain-language (what we tested)

Whether a **star** with **recent consistency** vs a **weak/strong defense** makes Standards hit more than the same stars vs average D. v1.1 was **inconclusive** (almost all NBA points; football thin; L5=5 n≈1). v1.2 loosens consistency to L5≥4 and L10≥8 so that idea can actually be tested.

## Window: `all`

### Coverage (print first)

- nights=93  player_nights=231  legs=234

| Family | Nights | Player-nights | Legs | Top5 PN | Padded | Early-def legs |
|---|---:|---:|---:|---:|---:|---:|
| CFB|pass yards | 6 | 8 | 8 | 8 | 8 | 0 |
| CFB|rush yards | 3 | 3 | 3 | 3 | 3 | 0 |
| NBA|points | 83 | 207 | 207 | 207 | 6 | 0 |
| NFL|passing yards | 3 | 6 | 6 | 6 | 6 | 0 |
| NFL|rushing yards | 4 | 7 | 10 | 7 | 10 | 0 |

### Primary pooled

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| primary_pooled | ALL | ALL | ungated | OVER | 27/21 | 79 | 48.1% | 38.0% | 10.2% | 10.0% | -20.0% | no | no |
| primary_pooled | ALL | ALL | ungated | UNDER | 55/37 | 73 | 52.7% | 61.6% | -8.9% | -7.0% | -33.3% | no | no |
| primary_pooled | ALL | ALL | l5ge4 | OVER | 5/5 | 17 | 60.0% | 41.2% | 18.8% | 0.0% | 0.0% | no | no |
| primary_pooled | ALL | ALL | l5ge4 | UNDER | 10/10 | 29 | 70.0% | 72.4% | -2.4% | — | — | no | no |
| primary_pooled | ALL | ALL | l10ge8 | OVER | 2/2 | 6 | 100.0% | 33.3% | 66.7% | — | — | no | no |
| primary_pooled | ALL | ALL | l10ge8 | UNDER | 1/1 | 13 | 100.0% | 84.6% | 15.4% | — | — | no | no |

### Secondary (per sport/prop)

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| secondary | CFB | pass yards | ungated | OVER | 5/5 | 1 | 80.0% | 100.0% | -20.0% | 0.0% | 0.0% | no | no |
| secondary | CFB | pass yards | ungated | UNDER | 0/0 | 2 | — | 50.0% | — | — | — | no | no |
| secondary | CFB | pass yards | l5ge4 | OVER | 2/2 | 0 | 100.0% | — | — | — | — | no | no |
| secondary | CFB | pass yards | l5ge4 | UNDER | 0/0 | 2 | — | 50.0% | — | — | — | no | no |
| secondary | CFB | pass yards | l10ge8 | OVER | 1/1 | 0 | 100.0% | — | — | — | — | no | no |
| secondary | CFB | rush yards | ungated | OVER | 1/1 | 2 | 0.0% | 50.0% | -50.0% | — | — | no | no |
| secondary | CFB | rush yards | l5ge4 | OVER | 0/0 | 1 | — | 100.0% | — | — | — | no | no |
| secondary | NBA | points | ungated | OVER | 21/15 | 68 | 42.9% | 36.8% | 6.1% | 14.3% | -28.6% | no | no |
| secondary | NBA | points | ungated | UNDER | 52/34 | 66 | 51.9% | 62.1% | -10.2% | -4.9% | -33.3% | no | no |
| secondary | NBA | points | l5ge4 | OVER | 3/3 | 16 | 33.3% | 37.5% | -4.2% | — | — | no | no |
| secondary | NBA | points | l5ge4 | UNDER | 9/9 | 26 | 66.7% | 73.1% | -6.4% | — | — | no | no |
| secondary | NBA | points | l10ge8 | OVER | 1/1 | 6 | 100.0% | 33.3% | 66.7% | — | — | no | no |
| secondary | NBA | points | l10ge8 | UNDER | 0/0 | 12 | — | 83.3% | — | — | — | no | no |
| secondary | NFL | passing yards | ungated | OVER | 0/0 | 4 | — | 25.0% | — | — | — | no | no |
| secondary | NFL | passing yards | ungated | UNDER | 1/1 | 1 | 0.0% | 100.0% | -100.0% | — | — | no | no |
| secondary | NFL | passing yards | l5ge4 | UNDER | 0/0 | 1 | — | 100.0% | — | — | — | no | no |
| secondary | NFL | rushing yards | ungated | OVER | 0/0 | 4 | — | 50.0% | — | — | — | no | no |
| secondary | NFL | rushing yards | ungated | UNDER | 2/2 | 4 | 100.0% | 50.0% | 50.0% | — | — | no | no |
| secondary | NFL | rushing yards | l5ge4 | UNDER | 1/1 | 0 | 100.0% | — | — | — | — | no | no |
| secondary | NFL | rushing yards | l10ge8 | UNDER | 1/1 | 1 | 100.0% | 100.0% | 0.0% | — | — | no | no |

### Descriptive only (l5eq5)

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| descriptive_l5eq5 | ALL | ALL | l5eq5 | OVER | 1/1 | 3 | 100.0% | 66.7% | 33.3% | — | — | no | no |
| descriptive_l5eq5 | ALL | ALL | l5eq5 | UNDER | 1/1 | 2 | 100.0% | 100.0% | 0.0% | — | — | no | no |

## Window: `oos_latest_30pct`

### Coverage (print first)

- nights=28  player_nights=58  legs=61

| Family | Nights | Player-nights | Legs | Top5 PN | Padded | Early-def legs |
|---|---:|---:|---:|---:|---:|---:|
| CFB|pass yards | 6 | 8 | 8 | 8 | 8 | 0 |
| CFB|rush yards | 3 | 3 | 3 | 3 | 3 | 0 |
| NBA|points | 18 | 34 | 34 | 34 | 6 | 0 |
| NFL|passing yards | 3 | 6 | 6 | 6 | 6 | 0 |
| NFL|rushing yards | 4 | 7 | 10 | 7 | 10 | 0 |

### Primary pooled

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| primary_pooled | ALL | ALL | ungated | OVER | 7/7 | 15 | 71.4% | 40.0% | 31.4% | 0.0% | 0.0% | no | no |
| primary_pooled | ALL | ALL | ungated | UNDER | 26/18 | 13 | 50.0% | 61.5% | -11.5% | -30.0% | -80.0% | no | no |
| primary_pooled | ALL | ALL | l5ge4 | OVER | 2/2 | 2 | 100.0% | 50.0% | 50.0% | 0.0% | 0.0% | no | no |
| primary_pooled | ALL | ALL | l5ge4 | UNDER | 5/5 | 5 | 60.0% | 80.0% | -20.0% | — | — | no | no |
| primary_pooled | ALL | ALL | l10ge8 | OVER | 1/1 | 0 | 100.0% | — | — | — | — | no | no |
| primary_pooled | ALL | ALL | l10ge8 | UNDER | 1/1 | 1 | 100.0% | 100.0% | 0.0% | — | — | no | no |

### Secondary (per sport/prop)

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| secondary | CFB | pass yards | ungated | OVER | 5/5 | 1 | 80.0% | 100.0% | -20.0% | 0.0% | 0.0% | no | no |
| secondary | CFB | pass yards | ungated | UNDER | 0/0 | 2 | — | 50.0% | — | — | — | no | no |
| secondary | CFB | pass yards | l5ge4 | OVER | 2/2 | 0 | 100.0% | — | — | — | — | no | no |
| secondary | CFB | pass yards | l5ge4 | UNDER | 0/0 | 2 | — | 50.0% | — | — | — | no | no |
| secondary | CFB | pass yards | l10ge8 | OVER | 1/1 | 0 | 100.0% | — | — | — | — | no | no |
| secondary | CFB | rush yards | ungated | OVER | 1/1 | 2 | 0.0% | 50.0% | -50.0% | — | — | no | no |
| secondary | CFB | rush yards | l5ge4 | OVER | 0/0 | 1 | — | 100.0% | — | — | — | no | no |
| secondary | NBA | points | ungated | OVER | 1/1 | 4 | 100.0% | 25.0% | 75.0% | — | — | no | no |
| secondary | NBA | points | ungated | UNDER | 23/15 | 6 | 47.8% | 66.7% | -18.8% | -33.3% | -100.0% | no | no |
| secondary | NBA | points | l5ge4 | OVER | 0/0 | 1 | — | 0.0% | — | — | — | no | no |
| secondary | NBA | points | l5ge4 | UNDER | 4/4 | 2 | 50.0% | 100.0% | -50.0% | — | — | no | no |
| secondary | NFL | passing yards | ungated | OVER | 0/0 | 4 | — | 25.0% | — | — | — | no | no |
| secondary | NFL | passing yards | ungated | UNDER | 1/1 | 1 | 0.0% | 100.0% | -100.0% | — | — | no | no |
| secondary | NFL | passing yards | l5ge4 | UNDER | 0/0 | 1 | — | 100.0% | — | — | — | no | no |
| secondary | NFL | rushing yards | ungated | OVER | 0/0 | 4 | — | 50.0% | — | — | — | no | no |
| secondary | NFL | rushing yards | ungated | UNDER | 2/2 | 4 | 100.0% | 50.0% | 50.0% | — | — | no | no |
| secondary | NFL | rushing yards | l5ge4 | UNDER | 1/1 | 0 | 100.0% | — | — | — | — | no | no |
| secondary | NFL | rushing yards | l10ge8 | UNDER | 1/1 | 1 | 100.0% | 100.0% | 0.0% | — | — | no | no |

### Descriptive only (l5eq5)

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| descriptive_l5eq5 | ALL | ALL | l5eq5 | OVER | 0/0 | 0 | — | — | — | — | — | no | no |
| descriptive_l5eq5 | ALL | ALL | l5eq5 | UNDER | 1/1 | 0 | 100.0% | — | — | — | — | no | no |

## Window: `mature_def`

### Coverage (print first)

- nights=93  player_nights=231  legs=234

| Family | Nights | Player-nights | Legs | Top5 PN | Padded | Early-def legs |
|---|---:|---:|---:|---:|---:|---:|
| CFB|pass yards | 6 | 8 | 8 | 8 | 8 | 0 |
| CFB|rush yards | 3 | 3 | 3 | 3 | 3 | 0 |
| NBA|points | 83 | 207 | 207 | 207 | 6 | 0 |
| NFL|passing yards | 3 | 6 | 6 | 6 | 6 | 0 |
| NFL|rushing yards | 4 | 7 | 10 | 7 | 10 | 0 |

### Primary pooled

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| primary_pooled | ALL | ALL | ungated | OVER | 27/21 | 79 | 48.1% | 38.0% | 10.2% | 10.0% | -20.0% | no | no |
| primary_pooled | ALL | ALL | ungated | UNDER | 55/37 | 73 | 52.7% | 61.6% | -8.9% | -7.0% | -33.3% | no | no |
| primary_pooled | ALL | ALL | l5ge4 | OVER | 5/5 | 17 | 60.0% | 41.2% | 18.8% | 0.0% | 0.0% | no | no |
| primary_pooled | ALL | ALL | l5ge4 | UNDER | 10/10 | 29 | 70.0% | 72.4% | -2.4% | — | — | no | no |
| primary_pooled | ALL | ALL | l10ge8 | OVER | 2/2 | 6 | 100.0% | 33.3% | 66.7% | — | — | no | no |
| primary_pooled | ALL | ALL | l10ge8 | UNDER | 1/1 | 13 | 100.0% | 84.6% | 15.4% | — | — | no | no |

### Secondary (per sport/prop)

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| secondary | CFB | pass yards | ungated | OVER | 5/5 | 1 | 80.0% | 100.0% | -20.0% | 0.0% | 0.0% | no | no |
| secondary | CFB | pass yards | ungated | UNDER | 0/0 | 2 | — | 50.0% | — | — | — | no | no |
| secondary | CFB | pass yards | l5ge4 | OVER | 2/2 | 0 | 100.0% | — | — | — | — | no | no |
| secondary | CFB | pass yards | l5ge4 | UNDER | 0/0 | 2 | — | 50.0% | — | — | — | no | no |
| secondary | CFB | pass yards | l10ge8 | OVER | 1/1 | 0 | 100.0% | — | — | — | — | no | no |
| secondary | CFB | rush yards | ungated | OVER | 1/1 | 2 | 0.0% | 50.0% | -50.0% | — | — | no | no |
| secondary | CFB | rush yards | l5ge4 | OVER | 0/0 | 1 | — | 100.0% | — | — | — | no | no |
| secondary | NBA | points | ungated | OVER | 21/15 | 68 | 42.9% | 36.8% | 6.1% | 14.3% | -28.6% | no | no |
| secondary | NBA | points | ungated | UNDER | 52/34 | 66 | 51.9% | 62.1% | -10.2% | -4.9% | -33.3% | no | no |
| secondary | NBA | points | l5ge4 | OVER | 3/3 | 16 | 33.3% | 37.5% | -4.2% | — | — | no | no |
| secondary | NBA | points | l5ge4 | UNDER | 9/9 | 26 | 66.7% | 73.1% | -6.4% | — | — | no | no |
| secondary | NBA | points | l10ge8 | OVER | 1/1 | 6 | 100.0% | 33.3% | 66.7% | — | — | no | no |
| secondary | NBA | points | l10ge8 | UNDER | 0/0 | 12 | — | 83.3% | — | — | — | no | no |
| secondary | NFL | passing yards | ungated | OVER | 0/0 | 4 | — | 25.0% | — | — | — | no | no |
| secondary | NFL | passing yards | ungated | UNDER | 1/1 | 1 | 0.0% | 100.0% | -100.0% | — | — | no | no |
| secondary | NFL | passing yards | l5ge4 | UNDER | 0/0 | 1 | — | 100.0% | — | — | — | no | no |
| secondary | NFL | rushing yards | ungated | OVER | 0/0 | 4 | — | 50.0% | — | — | — | no | no |
| secondary | NFL | rushing yards | ungated | UNDER | 2/2 | 4 | 100.0% | 50.0% | 50.0% | — | — | no | no |
| secondary | NFL | rushing yards | l5ge4 | UNDER | 1/1 | 0 | 100.0% | — | — | — | — | no | no |
| secondary | NFL | rushing yards | l10ge8 | UNDER | 1/1 | 1 | 100.0% | 100.0% | 0.0% | — | — | no | no |

### Descriptive only (l5eq5)

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| descriptive_l5eq5 | ALL | ALL | l5eq5 | OVER | 1/1 | 3 | 100.0% | 66.7% | 33.3% | — | — | no | no |
| descriptive_l5eq5 | ALL | ALL | l5eq5 | UNDER | 1/1 | 2 | 100.0% | 100.0% | 0.0% | — | — | no | no |

## Window: `early_def`

### Coverage (print first)

- nights=0  player_nights=0  legs=0

| Family | Nights | Player-nights | Legs | Top5 PN | Padded | Early-def legs |
|---|---:|---:|---:|---:|---:|---:|
| CFB|pass yards | 0 | 0 | 0 | 0 | 0 | 0 |
| CFB|rush yards | 0 | 0 | 0 | 0 | 0 | 0 |
| NBA|points | 0 | 0 | 0 | 0 | 0 | 0 |
| NFL|passing yards | 0 | 0 | 0 | 0 | 0 | 0 |
| NFL|rushing yards | 0 | 0 | 0 | 0 | 0 | 0 |

### Primary pooled

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| primary_pooled | ALL | ALL | ungated | OVER | 0/0 | 0 | — | — | — | — | — | no | no |
| primary_pooled | ALL | ALL | ungated | UNDER | 0/0 | 0 | — | — | — | — | — | no | no |
| primary_pooled | ALL | ALL | l5ge4 | OVER | 0/0 | 0 | — | — | — | — | — | no | no |
| primary_pooled | ALL | ALL | l5ge4 | UNDER | 0/0 | 0 | — | — | — | — | — | no | no |
| primary_pooled | ALL | ALL | l10ge8 | OVER | 0/0 | 0 | — | — | — | — | — | no | no |
| primary_pooled | ALL | ALL | l10ge8 | UNDER | 0/0 | 0 | — | — | — | — | — | no | no |

### Secondary (per sport/prop)

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|

### Descriptive only (l5eq5)

| Level | Sport | Prop | Gate | Side | Test n/nights | Ctrl n | Test | Ctrl | Δ pooled | Δ night mean | Δ 97.5 lo | Lift | Interesting |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| descriptive_l5eq5 | ALL | ALL | l5eq5 | OVER | 0/0 | 0 | — | — | — | — | — | no | no |
| descriptive_l5eq5 | ALL | ALL | l5eq5 | UNDER | 0/0 | 0 | — | — | — | — | — | no | no |

## Audits

```json
{
  "kept": 5050,
  "skip_result": 1890,
  "nights_scored": 115,
  "top5_faces": 574,
  "matchup_banded": 234,
  "oos_nights": 28,
  "ungated_n": 234,
  "l5eq5_n": 7,
  "l5ge4_n": 61,
  "l10ge8_n": 22,
  "padded_n": 33,
  "early_def_n": 0
}
```

## Read guide

- Clean zero / Δ lo ≤ 0 in both all + OOS → matchup Standard idea closed.
- Lift (Δ lo > 0) in both halves → candidate only; still needs forward freeze; tickets off.
- Lift in one half only → noise.
