# NFL count model (Poisson) — chip props

Props: fg_made, receptions, sacks, tackles_ast. Models actual count, then P(hit) at the posted line. Decision slice W4+.

Sacks use half-sack units (actual×2) so 0.5 lines stay integer.

## W4+ headline

| Rule | hits | n | HR |
|---|---:|---:|---:|
| Gate L5=5+L10≥8 | 215 | 264 | 81.4% |
| Count p≥0.75 | 178 | 238 | 74.8% |
| All count-prop legs | 664 | 1037 | 64.0% |

AUC count: **0.619**
AUC prop×side: **0.624**
Beat prop×side: **FAIL**
Ticketed cal: mean p **0.837** vs actual **0.748** (gap **8.9** pp).

## vs logistic (same chip legs, W4+)

Joined n=1037
AUC count: **0.619**
AUC logistic: **0.686**
Count beats logistic: **NO**

## By prop (W4+)

| Prop | n | Count p≥0.75 HR | Gate HR | AUC count |
|---|---:|---|---|---:|
| fg_made | 52 | 10/15 = 66.7% | 0/0 | 0.774 |
| receptions | 405 | 87/110 = 79.1% | 49/66 = 74.2% | 0.644 |
| sacks | 207 | 9/13 = 69.2% | 109/128 = 85.2% | 0.691 |
| tackles_ast | 373 | 72/100 = 72.0% | 57/70 = 81.4% | 0.526 |

## Notes

- Observe-only until W9+ and until this clears the same bars as the logistic (ticketed cal, beat gate+volume, beat prop×side AUC).
- Snaps / targets / pace / D are still thin — this pass uses the training file features already present. Re-run after injury/snap joins improve.

