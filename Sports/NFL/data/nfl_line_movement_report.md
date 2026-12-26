# NFL PrizePicks line movement vs hit rate

Open = earliest `line_history` scrape for player/prop/pick/game_date; close = latest scrape before tip. Adverse = line moved against the side (OVER: up; UNDER: down).

Training legs: 5980. With ≥2 pulls: 942.
History match rate (n_pulls≥1 from archive, not fill): 2990/5980.

## Hit rate by move (n_pulls ≥ 2)

| Bucket | hits/n (HR) |
|---|---|
| No move | 300/541 = 55.5% |
| Favorable | 192/309 = 62.1% |
| Adverse | 50/92 = 54.3% |
| Any move | 242/401 = 60.3% |

## Gate legs only (L5=5 + L10≥8, n_pulls ≥ 2)

| Bucket | hits/n (HR) |
|---|---|
| No move | 36/49 = 73.5% |
| Favorable | 23/33 = 69.7% |
| Adverse | 5/6 = 83.3% |

## Adverse vs rest by family (n_pulls ≥ 2)

| Family | Adverse HR | Rest HR | Δ pp | n adverse |
|---|---|---|---:|---:|
| kicking | 2/2 = 100.0% | 53/82 = 64.6% | +35.4 | 2 |
| pass | 6/15 = 40.0% | 54/97 = 55.7% | -15.7 | 15 |
| receiving | 30/51 = 58.8% | 272/463 = 58.7% | +0.1 | 51 |
| rush | 11/23 = 47.8% | 82/151 = 54.3% | -6.5 | 23 |
| sacks | 0/0 | 3/5 = 60.0% | n/a | 0 |
| tackles | 1/1 = 100.0% | 10/16 = 62.5% | +37.5 | 1 |
| tds | 0/0 | 15/27 = 55.6% | n/a | 0 |
| turnovers | 0/0 | 3/9 = 33.3% | n/a | 0 |

## Coverage note

NFL step1 already archives every pull into `data/line_history.db`. Tue / Wed / Sat / Sun rescrapes thicken open→close paths — no new scrape job required beyond the existing cadence. Blank `game_date` rows were backfilled from `start_time` (ET).

