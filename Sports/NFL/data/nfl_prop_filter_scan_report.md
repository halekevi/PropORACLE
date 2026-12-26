# NFL prop filter scan (fixed training file)

Choose filters on **W1–5**; check on **W6–8**. **Pooled W9–W11** is the promotion window — never week-by-week, never from W6–8 alone.

**Promotion rule** (in `nfl_prop_filter_locks.json`):
- Turn a lock on only if filtered legs beat the parent gate by **≥3pp** on **W9–W11 pooled**, with **≥30** filtered legs.
- Also require **dropped-legs HR** (gate legs the filter cuts) to be clearly worse than kept.
- If filtered n **< 30 at W11**, extend the window to **W12** and do not decide.
- Else leave off and drop it.

Training rows: 6032. Min prop n: 80.

## Locked filters (pending W9–W11, not live)

| Prop | Side | Pick | Filter | Gate | Filter | Lift vs gate | Dropped | Held? |
|---|---|---|---|---|---|---:|---|---|
| receiving_yards | UNDER | Standard | L10>=9 | 39/44 = 89% | 32/35 = 91% | 2.8 | 7/9 = 78% | yes |
| receptions | UNDER | Standard | L10>=9 | 26/33 = 79% | 23/28 = 82% | 3.4 | 3/5 = 60% | yes |
| tackles_ast | UNDER | Standard | cover>=0.30 | 28/35 = 80% | 26/30 = 87% | 6.7 | 2/5 = 40% | yes |

## Observe only — lift is **vs gate**, not ungated base

| Prop | Side | Pick | Filter | Gate holdout | Filter holdout | Lift vs gate | vs gate |
|---|---|---|---|---|---|---:|---|
| receiving_yards | OVER | Goblin | L5=5 | 10/12 = 83% | 19/26 = 73% | **-10.0** | worse |
| receptions | OVER | Goblin | cover>=0.20 | 11/14 = 79% | 11/13 = 85% | +6.0 | better_thin |
| rushing_yards | OVER | Goblin | L5=5 | 6/8 = 75% | 7/10 = 70% | **-5.0** | worse |
| receiving_yards | OVER | Standard | cover>=0.20 | 9/13 = 69% | 8/11 = 73% | +3.5 | better_thin |

Negative lift_vs_gate means the filter is **worse than the gate** — not a win. Old “lift vs base” figures are retired.

Live tickets still use the existing keep gates. After W11, check each lock once against `promotion_rule` (extend to W12 if n<30); do not turn filters on from the ~+3pp W6–8 lifts. Sacks UNDER: no change.

## Scan results

### receiving_yards UNDER Standard (n=262)

- Base choose / holdout: 106/163 = 65% / 80/98 = 82%
- Parent gate (L10>=8 (live keep; skips L5=5)): 57/70 = 81% / 39/44 = 89%
- Best: **L5=5 + L10>=9** → choose 35/38 = 92%, holdout 27/29 = 93% (lift 4.5pp) [HELD]
- Other held: L5=5 + L10>=9 (27/29 = 93%), L10>=9 (32/35 = 91%), L5=5 (29/32 = 91%), cover>=0.30 (33/37 = 89%)

### receptions UNDER Standard (n=213)

- Base choose / holdout: 93/126 = 74% / 63/86 = 73%
- Parent gate (L10>=8 (live keep; skips L5=5)): 52/63 = 83% / 26/33 = 79%
- Best: **L10>=9** → choose 39/44 = 89%, holdout 23/28 = 82% (lift 3.4pp) [HELD]
- Other held: L10>=9 (23/28 = 82%), cover>=0.30 (20/25 = 80%), L5=5 (19/24 = 79%)

### rushing_yards UNDER Standard (n=127)

- Base choose / holdout: 53/74 = 72% / 38/51 = 75%
- Parent gate (L5=5 + L10>=8): 23/23 = 100% / 7/10 = 70%
- No tighter filter lifted the choose set (≥1pp, enough volume).

### tackles_ast UNDER Standard (n=155)

- Base choose / holdout: 35/45 = 78% / 77/109 = 71%
- Parent gate (L5=5 + L10>=8): 22/26 = 85% / 28/35 = 80%
- Best: **cover>=0.30** → choose 19/21 = 90%, holdout 26/30 = 87% (lift 6.7pp) [HELD]
- Other held: cover>=0.30 (26/30 = 87%)

### sacks UNDER Standard (n=218)

- Base choose / holdout: 99/109 = 91% / 87/109 = 80%
- Parent gate (L5=5 + L10>=8): 90/99 = 91% / 71/88 = 81%
- Best: **cover>=0.30** → choose 58/59 = 98%, holdout 48/55 = 87% (lift 6.6pp) [HELD]
- Other held: cover>=0.30 (48/55 = 87%)

### receiving_yards OVER Goblin (n=270)

- Base choose / holdout: 114/166 = 69% / 64/98 = 65%
- Parent gate (L5=5 + L10>=8): 25/34 = 74% / 10/12 = 83%
- Best: **L5=5** → choose 32/43 = 74%, holdout 19/26 = 73% (lift 7.8pp) [HELD]
- Other held: L5=5 (19/26 = 73%)

### receptions OVER Goblin (n=292)

- Base choose / holdout: 118/174 = 68% / 72/111 = 65%
- Parent gate (L5=5 + L10>=8): 18/22 = 82% / 11/14 = 79%
- Best: **cover>=0.20** → choose 18/21 = 86%, holdout 11/13 = 85% (lift 6.0pp) [HELD]
- Other held: cover>=0.20 (11/13 = 85%), L10>=9 (10/12 = 83%), L5=5 + L10>=9 (10/12 = 83%), L5=5 (22/27 = 81%)

### rush_attempts OVER Goblin (n=87)

- Base choose / holdout: 34/58 = 59% / 14/28 = 50%
- Parent gate (L5=5 + L10>=8): 8/10 = 80% / 0/0
- No tighter filter lifted the choose set (≥1pp, enough volume).

### rush_attempts OVER Standard (n=127)

- Base choose / holdout: 29/63 = 46% / 31/63 = 49%
- Parent gate (L5=5 + L10>=8): 1/1 = 100% / 0/0
- No tighter filter lifted the choose set (≥1pp, enough volume).

### rushing_yards OVER Goblin (n=129)

- Base choose / holdout: 53/85 = 62% / 28/43 = 65%
- Parent gate (L5=5 + L10>=8): 18/21 = 86% / 6/8 = 75%
- Best: **L5=5** → choose 21/26 = 81%, holdout 7/10 = 70% (lift 4.9pp) [HELD]
- Other held: L5=5 (7/10 = 70%)

### rushing_yards OVER Standard (n=171)

- Base choose / holdout: 46/111 = 41% / 36/60 = 60%
- Parent gate (L5=5 + L10>=8): 1/1 = 100% / 2/4 = 50%
- No tighter filter lifted the choose set (≥1pp, enough volume).

### tackles_ast OVER Goblin (n=216)

- Base choose / holdout: 41/65 = 63% / 94/143 = 66%
- Parent gate (L5=5 + L10>=8): 3/6 = 50% / 15/17 = 88%
- No tighter filter lifted the choose set (≥1pp, enough volume).

### tackles_ast OVER Standard (n=144)

- Base choose / holdout: 26/53 = 49% / 53/90 = 59%
- Parent gate (L5=5 + L10>=8): 5/7 = 71% / 5/6 = 83%
- No tighter filter lifted the choose set (≥1pp, enough volume).

### sacks OVER Standard (n=80)

- Base choose / holdout: 6/49 = 12% / 5/31 = 16%
- Parent gate (L5=5 + L10>=8): 1/1 = 100% / 0/0
- No tighter filter lifted the choose set (≥1pp, enough volume).

### receiving_yards OVER Standard (n=417)

- Base choose / holdout: 104/234 = 44% / 100/176 = 57%
- Parent gate (L5=5 + L10>=8): 12/23 = 52% / 9/13 = 69%
- Best: **cover>=0.20** → choose 12/22 = 55%, holdout 8/11 = 73% (lift 3.5pp) [HELD]
- Other held: cover>=0.20 (8/11 = 73%), cover>=0.30 (8/11 = 73%)

### receptions OVER Standard (n=262)

- Base choose / holdout: 70/153 = 46% / 66/108 = 61%
- Parent gate (L5=5 + L10>=8): 8/17 = 47% / 9/11 = 82%
- No tighter filter lifted the choose set (≥1pp, enough volume).

## Thin / watch (not locked)

Props under 80 rows stay off the scan. Closest: kicking_points UNDER, fg_made / passing_yards / passing_tds Goblin OVER — re-scan at n≥80 (~W10–11). See `nfl_prop_backfill_inventory.md`.

