# Golf results source (side research, no build yet)

Date: 2026-12-10

## Finding

The usable results source is already in-repo:

- **ESPN PGA scoreboard API** via `Sports/Golf/scripts/step4_attach_player_stats_golf.py`
- URL: `https://site.api.espn.com/apis/site/v2/sports/golf/pga/scoreboard`
- Cache target: `Sports/Golf/cache/golf_round_cache.csv`
- Fields already scraped into the cache schema: `strokes`, `birdies`, `bogeys`, `pars`, `birdies_or_better`, `bogeys_or_worse`, `holes_played`, per round, keyed by `espn_id` / player name / tournament_date

## What it grades today

Round props that map to those cache columns (strokes / birdies / bogeys family). GIR and fairways are explicitly skipped in step4 (`prop_stat_key` returns None).

## Gaps before a master

1. PP→ESPN id map for golf is empty (`Sports/Golf/data/reference/pp_to_espn_id_map_golf.csv`, 0 rows; board match rate 0%).
2. Confirm cache coverage vs recent golf boards (which tournaments / rounds landed).
3. No `master_graded_GOLF` rebuild from this cache yet (per instructions: report only, do not build).

## Recommendation

Use ESPN PGA scoreboard + the existing step4 cache as the results source when golf grading is scheduled. Do not introduce a third-party API until id-map coverage and cache fill are measured on a live board.
