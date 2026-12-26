# L5 PRE-PATCH + PrizePicks card check — 2026-10-31

Do NOT treat post-patch board-vs-log as a pass (circular). PRE-PATCH counts below are the real mismatch audit. Independent check = log L5 vs PrizePicks card last-5 (screenshots).

## PRE-PATCH board vs game log (real check)

| Sport | Compared | Mismatch | Rate | PASS? |
| --- | ---: | ---: | ---: | --- |
| NHL | 147 | 100 | 68.0% | FAIL |
| NFL | 4 | 1 | 25.0% | FAIL |
| TENNIS | 296 | 233 | 78.7% | FAIL |
| SOCCER | 30 | 23 | 76.7% | FAIL |
| GOLF | 30 | 24 | 80.0% | FAIL |

## Historical (before log/board work)

- Tennis (aces/DF map only): **4/5** mismatch (80%)
- NFL (stale CSV log): **3/3** mismatch
- Golf: **24/31** mismatch
- Soccer: **0** comparable until `sh`→shots mapped

## Independent check — PrizePicks card last-5 (PENDING)

For each sport below: fill `prizepicks_card_l5` / values from screenshots, set `match_log_vs_pp` true/false. Claude/user supplies screenshots.

### NHL (10 picks)

- Jacob Trouba | UNDER shots_on_goal 1.5 · log L5=5/5 · PP card L5=**TBD**
- Easton Cowan | OVER points 0.5 · log L5=5/5 · PP card L5=**TBD**
- Jake DeBrusk | UNDER shots_on_goal 2.5 · log L5=4/5 · PP card L5=**TBD**
- Kirill Marchenko | OVER points 0.5 · log L5=4/5 · PP card L5=**TBD**
- Matthew Knies | UNDER points 0.5 · log L5=4/5 · PP card L5=**TBD**
- Quinton Byfield | UNDER points 0.5 · log L5=4/5 · PP card L5=**TBD**
- Anton Frondell | UNDER shots_on_goal 1.5 · log L5=4/5 · PP card L5=**TBD**
- Brandt Clarke | UNDER shots_on_goal 1.5 · log L5=4/5 · PP card L5=**TBD**
- Connor McDavid | OVER points 1.5 · log L5=4/5 · PP card L5=**TBD**
- Jean-Gabriel Pageau | OVER faceoffs_won 10.0 · log L5=4/5 · PP card L5=**TBD**

### NFL (6 picks)

- John Metchie III | OVER receptions 1.5 · log L5=5/5 · PP card L5=**TBD**
- Elic Ayomanor | UNDER receptions 1.5 · log L5=4/5 · PP card L5=**TBD**
- Jahmyr Gibbs | OVER receptions 4.5 · log L5=4/5 · PP card L5=**TBD**
- Matthew Golden | OVER receptions 4.5 · log L5=4/5 · PP card L5=**TBD**
- Tucker Kraft | OVER receptions 4.5 · log L5=4/5 · PP card L5=**TBD**
- Carnell Tate | OVER receptions 4.5 · log L5=4/5 · PP card L5=**TBD**

### TENNIS (10 picks)

- Adam Walton | UNDER Total Games Won 20.5 · log L5=5/5 · PP card L5=**TBD**
- Adolfo Daniel Vallejo | UNDER Total Games Won 19.5 · log L5=5/5 · PP card L5=**TBD**
- Adrian Mannarino | UNDER Total Games Won 18.5 · log L5=5/5 · PP card L5=**TBD**
- Aleksandar Vukic | UNDER Total Games Won 19.5 · log L5=5/5 · PP card L5=**TBD**
- Alex Molcan | UNDER Total Games Won 18.5 · log L5=5/5 · PP card L5=**TBD**
- Alexander Blockx | UNDER Total Games Won 19.5 · log L5=5/5 · PP card L5=**TBD**
- Alexander Zverev | UNDER Total Games Won 19.5 · log L5=5/5 · PP card L5=**TBD**
- Alexandra Eala | OVER Total Games 20.5 · log L5=5/5 · PP card L5=**TBD**
- Alina Korneeva | UNDER Total Games Won 9.5 · log L5=5/5 · PP card L5=**TBD**
- Amanda Anisimova | OVER Total Games 19.5 · log L5=5/5 · PP card L5=**TBD**

### SOCCER (3 picks)

- Nicolás Ibáñez | UNDER Shots 3.5 · log L5=5/5 · PP card L5=**TBD**
- Carlos Romero | OVER Shots 0.5 · log L5=4/5 · PP card L5=**TBD**
- Rúben Neves | UNDER Shots 1.5 · log L5=4/5 · PP card L5=**TBD**

### GOLF (7 picks)

- Ben Griffin | OVER Strokes 67.5 · log L5=5/5 · PP card L5=**TBD**
- Trace Crowe | UNDER Strokes 68.5 · log L5=5/5 · PP card L5=**TBD**
- Tom Kim | OVER Strokes 67.5 · log L5=4/5 · PP card L5=**TBD**
- Neal Shipley | UNDER Strokes 68.5 · log L5=4/5 · PP card L5=**TBD**
- Hayden Springer | UNDER Strokes 68.5 · log L5=4/5 · PP card L5=**TBD**
- Kihei Akina | UNDER Strokes 68.5 · log L5=4/5 · PP card L5=**TBD**
- Doug Ghim | OVER Strokes 67.5 · log L5=4/5 · PP card L5=**TBD**
