# NFL leg probability model - walk-forward report

Model: logistic regression with `prop_side` interaction.
Train weeks 1..N, score week N+1 only.
Ticket threshold: p >= 0.75. Demons excluded from training.

## Decision rules (fixed before results)

- Score / decide on **W4+** OOS only (W2-3 is early-week noise).
- Calibration on the **ticketed set** (p>=0.75): |mean p − actual HR| ≤ 5pp, n≥30.
- Replace gate only if OOS hit rate ≥ gate **and** volume ≥ 70% of gate.
- Must beat prop×side baseline AUC on the same W4+ OOS.
- W4+ clear is **provisional** until W9+ confirms (do not act on a post-hoc early split alone).
- If bars still fail by W10, **shelve** the model.
- Bins with n < 30 flagged thin (diagnostic only).

## Early vs W4+ (diagnostic)

| Slice | n | Model p≥0.75 | Mean p (ticketed) | Gate | AUC model | AUC prop×side |
|---|---:|---|---:|---|---:|---:|
| W2-3 | 3360 | 396/561 = 70.6% | 0.8759 | 372/551 = 67.5% | 0.624 | 0.585 |
| W4+ | 2450 | 386/483 = 79.9% | 0.8342 | 324/410 = 79.0% | 0.702 | 0.677 |
| all | 5810 | 782/1044 = 74.9% | 0.8566 | 696/961 = 72.4% | 0.653 | 0.622 |

## Decision slice: W4+ (n=2450, max test week=8)

### Ticketed calibration (p≥0.75)

n=483: mean predicted **0.8342** vs actual **0.7992** (gap **3.5** pp). **PASS**

### Bin calibration (diagnostic)

| Bin | n | Mean predicted | Actual HR | gap pp | Flag |
|---|---:|---:|---:|---:|---|
| 50-60 | 332 | 0.55 | 0.5482 | 0.18 | ok |
| 60-70 | 403 | 0.6556 | 0.6476 | 0.79 | ok |
| 70-80 | 422 | 0.7475 | 0.7299 | 1.76 | ok |
| 80+ | 283 | 0.877 | 0.8233 | 5.37 | ok |

### Model vs gate vs prop×side

| Rule | hits | n | HR |
|---|---:|---:|---:|
| Gate (L5=5 + L10≥8) | 324 | 410 | 79.0% |
| Model p≥0.75 | 386 | 483 | 79.9% |

Volume ratio (model/gate): **117.8%**
HR+volume bar: **PASS**
AUC model: **0.702**
AUC prop×side baseline: **0.677**
Beat prop×side AUC: **PASS**
Replace gate?: **PROVISIONAL PASS on W4+ — keep gate; do not act until W9+ confirms (max test week=8)**
Bars clear (cal + HR/vol + AUC): **PASS**

## By prop family (W4+)

| Family | All hits/n (HR) | Gate hits/n (HR) | Model p≥0.75 hits/n (HR) |
|---|---|---|---|
| pass | 75/145 (51.7%) | 7/17 (41.2% thin) | 5/7 (71.4% thin) |
| rush | 174/302 (57.6%) | 22/29 (75.9% thin) | 31/41 (75.6%) |
| receiving | 614/1001 (61.3%) | 109/139 (78.4%) | 132/171 (77.2%) |
| sacks | 139/207 (67.1%) | 109/128 (85.2%) | 119/136 (87.5%) |
| tds | 54/250 (21.6%) | 4/5 (80.0% thin) | 6/7 (85.7% thin) |
| tackles | 244/373 (65.4%) | 57/70 (81.4%) | 68/86 (79.1%) |
| kicking | 88/147 (59.9%) | 12/17 (70.6% thin) | 20/29 (69.0% thin) |
| turnovers | 13/25 (52.0% thin) | 4/5 (80.0% thin) | 5/6 (83.3% thin) |

## Direction accuracy (W4+)

Higher-p side matched the unique hitting side on **67/99** = **67.7%**.

## Fold sizes (all OOS)

| Test week | n |
|---:|---:|
| 2 | 746 |
| 3 | 2614 |
| 4 | 269 |
| 5 | 187 |
| 6 | 454 |
| 7 | 515 |
| 8 | 1025 |

## Feature notes

- `cover_pct` / `min_m_pct` from as-of L5 box window only — no projection fallback (fake 0.0 covers removed).
- `snap_l3` null for tackles/sacks/kicking and for cache zeros.
- `prop_family` is explicit (sacks / tds / receiving / …) — no pass fallthrough.
- `prop_side` one-hot is the interaction term.
- No implied totals / Odds API features yet.
- Gate proxy: directional L5=5 + L10≥8.

