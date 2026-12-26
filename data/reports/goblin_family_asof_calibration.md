# As-of Goblin OVER calibration by family

Zero-fill kept. One leg per player × prop × night. L5=5 Goblin OVER only.
Broken attach / no-player-match / absent-stat excluded from primary.

| Sport | Family | n | Hits | Rate (hardest) | Wilson lo | Deepest rate | Nights | ZF n |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| CFB | pass_yds | 58 | 44 | 75.9% | 63.5% | 77.6% | 10 | 0 |
| CFB | rush_yds | 138 | 99 | 71.7% | 63.7% | 78.3% | 14 | 0 |
| CFB | rec_yds | 218 | 162 | 74.3% | 68.1% | 83.5% | 13 | 0 |
| NFL | passing_yards | 2 | 2 | 100.0% | 34.2% | 100.0% | 1 | 0 |
| NFL | passing_yards_ungated | 14 | 10 | 71.4% | 45.4% | 85.7% | 1 | 0 |

## Read

- Primary column uses the **hardest** L5=5 Goblin line per player-prop-night.
- Deepest-discount PPN is what a ticket packer grabs and **inflates** the rate (CFB rec_yds ~83% deepest vs ~74% hardest here).
- CFB receiving yards is still the undecided cell — need real ladder BE, not Power floors.
- CFB pass / rush yards: no clean ticket cell yet; observe through Sat proof.
- NFL passing yards: observe-only (`NFL_GOBLIN_TICKETS_ENABLED=False` after zero-fill).
- No bets from these lists. Any CFB Goblin GO needs open-slip Flex ladder + calculator +5%.

## Proof freezes

- CFB Sat 2026-10-31: `data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/` (all faces)
- NFL Sun tips: `data/ledger/pre_tip/slate_date=2026-10-29/sport=NFL/` (tip-date filtered to 2026-11-01)
- Re-freeze CFB before noon ET Sat and NFL before 1 PM ET Sun if boards move.
- Grade next day with zero-fill + broken-box-section check.

