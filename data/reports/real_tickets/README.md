# Real-ticket log

Lightweight PrizePicks slip logger. Same spirit as the paper track, **separate tag** so it never mixes into Card / Manual / Paper Income.

## Files

- `slips.jsonl` — append-only slips (source of truth)
- `running_log.csv` — daily rollup
- `summary_latest.json` / `summary_latest.md` — EV/ROI check-in

## Schema (slip)

- `date`, `sport`, `slip_length`, `power_or_flex`, `stake`
- `exact_quoted_payout` — real PrizePicks quote only (`payout_assumed` is always false)
- `result`, `returned_amount`
- `face_block` — `Standard` | `Goblin` | `Demon` | `mixed_faces` (never combined)
- `break_even_leg_hit_rate` — Power only: `(1 / quoted)^(1/n)`
- `flags` — `mixed_sport`, `duplicate_player_same_date`, `mixed_face_unquoted`

## Legs

`player`, `prop_type`, `pick_type`, `line`, `standard_line`, `direction`, `result`,
plus pick basis: `season_hit_rate`, `l5_gap` / `l10_gap`, `def_tier` / ranks.

## Commands

```powershell
py -3.14 scripts/log_real_ticket.py --json path\to\slip.json --enrich-slate --summarize
py -3.14 scripts/summarize_real_tickets.py
py -3.14 scripts/import_pp_slips_to_real_log.py --json logs\_pp_slips_parsed.json --summarize
```

Re-run the summary after **~30 logged slips** (sample-size trigger, not a calendar date).
