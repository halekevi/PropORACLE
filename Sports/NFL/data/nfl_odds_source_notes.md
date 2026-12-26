# NFL prop-odds source notes (2026-11-01)

The Odds API (`ODDS_API_KEY`) returns `OUT_OF_USAGE_CREDITS` — game totals and sharp prop lines are blocked until quota resets or the plan upgrades. step6b already falls back to ESPN scoreboard totals (no book prices).

## Cheap / free alternatives to trial

| Source | Why it fits | Catch |
|---|---|---|
| **ParlayAPI** (parlay-api.com) | Free 1k credits/mo; one 3-credit call returns all NFL props + books; Odds-API-like market keys (`player_pass_yds`, …); includes PrizePicks as a source for PP-vs-sharp diffs | New vendor; need API key + small adapter beside `utils/line_movement.py` |
| **EndzoneAPI** | Free 500 credits/mo; NFL-only; player props + prop history | Props cost ~10–20 credits/game — slate burns free tier fast |
| **Playbook API** | Free 500 req/mo; NFL props + injuries in one vendor | Paid from ~$40/mo; per-game props |

## Recommendation

Trial **ParlayAPI** free tier first for (a) implied totals / spreads and (b) sharp main-line props vs PrizePicks. Keep The Odds API as primary if credits return — existing `utils/line_movement.py` + step6b already speak that shape.

Do not spend engineering on a second odds client until a key is in `.env` and a one-slate dry pull succeeds.
