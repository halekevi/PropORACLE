# Features join pass 2026-12-10

Cutover **OFF**. Side path only. Esports boards skipped (storage-only).

| Sport | Rows | Overlaid / kept-old | Worst parity | Runtime new (s) | Kept-old why |
|---|---:|---:|---|---:|---|
| NFL | 8428 | 4108 / 674 | l5_avg 99.38% (pass) | 18.69 | Pass Attempts/Completions on old chain (l10_n stub quirk); unmapped/no_prop/id-empty |
| NHL | 2762 | 2246 / 267 | l10_hits 99.96% (pass) | 9.52 | Hits on old chain (live L10 n = hit-sum; features played-count often +1..4) |
| CBB | 434 | 0 / 378 | l10_n 14.83% (under 99) | 15.46 | systemic L10 n/hits vs live hit-sum (features 9 vs old 10 across almost all props) — full slate kept_old |
| WCBB | 53 | 3 / 34 | l5_hits 100.0% (pass) | 11.51 | Points on old chain (thin slate L5 avg/hits/minutes mismatch) |
| CFB | 1188 | 954 / 99 | l5_hits 100.0% (pass) | 30.71 | unmapped/no_prop only |
| TENNIS | 28 | 0 / 20 | no boxes | 0.07 | no box log — features empty (all no_prop); kept_old |
| GOLF | 0 | 0 / None | skipped | None | skipped — ID map empty |
| WNBA | 172 | 0 / 151 | l5_avg 3.01% (under 99) | 1.42 | systemic L5 avg/hits vs Sports step5 (May board leftover; not a small prop group) — full kept_old |
| MLB | 586 | 0 / 558 | l5_avg 26.83% (under 99) | 8.62 | systemic L5 avg/hits vs 2026-10-28 step5 (features built from that slate; not isolatable) — full kept_old |

## NFL Pass-Att stub QB report (live chain unchanged)
- QBs whose L5/L10 avg move when 0-attempt stubs removed: **15**
- Median |Δ| L5 avg: **41.2**; L10 avg: **54.1**
- Detail: `data/reports/nfl_pass_att_stub_qb_report_2026-12-10.json`

## Bar check
- Clear ≥99% (overlay-ready, still OFF): NFL, NHL, WCBB, CFB
- Under bar / kept_old full: CBB (L10), WNBA (L5), MLB (L5), Tennis (no boxes), Golf (no ID map)
