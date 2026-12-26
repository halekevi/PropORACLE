# NFL L5 mismatch cause — 2026-10-31

Game-log cache (Sports/NFL/data/cache/nfl_boxscore_cache.csv) is incomplete for 2026 RS weeks. Example Christian Watson receptions OVER 4.5: board L5=3 but log last-5 rec=[3,2,5,3,6] → only 2 overs. Board step4 sees games the cache never ingested after ~2026-09-18. Refresh NFL boxscores, rebuild nfl_player_games.parquet, then re-audit. Soft-PASS removed — 3/3 is FAIL.
