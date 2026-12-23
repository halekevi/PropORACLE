# PrizePicks fetch standard

PURPOSE
PrizePicks fetching is the only step PrizePicks can see. Be slow and careful there; be fast
everywhere else.

THREE PHASES (every run)
1. FETCH  - sequential, HTTP only, paced. Only this phase talks to PrizePicks.
2. SCORE  - Steps 2-8 with --skip-fetch, 3-4 sports in parallel, zero PrizePicks calls.
3. PUBLISH - tickets + card from today's dated files only.

FETCH RULES
- One board at a time. Never parallel. Never two runs at once (lock).
- 60s gap between boards.
- curl_cffi (chrome131), one shared session per run.
- Timeout 12s, 2 retries with backoff.
- 403: stop ALL PrizePicks requests, write cooldown, no CDP, no retries during cooldown.
- 429: wait Retry-After; skip optional/empty boards.
- Board fetch stays HTTP. A timeout or miss does not open Chrome, CDP, or Playwright.
- Skip in_game=true on future slates.
- Only enabled, in-season boards (board config + season windows). Seasonal boards are separate
  requests, never bundled into a main board.
- No manual fetch while a scheduled run is active.

ORDER
Full-game first (NFL, NBA, CBB, NHL, CFB, WCBB, Golf), then period boards
(NFL1Q, NFL1H, NFL2H, NFL4Q, NHL1P, NHL2P, NHL3P, CFB1H, CFB2H, CFB4Q, CBB1H, CBB2H, WCBB2H, NBA1Q, NBA1H, NBA2H, NBA4Q, SOCCER1H, SOCCER2H), then Soccer and Tennis last. NBA1Q/NBA1H/NBA2H/NBA4Q never in the 1 AM run.

BOARD CONFIG (utils/pp_boards.py is the single source of truth)
- Every board: sport, board, league_id, enabled, season window, output folder, period flag.
- Each board writes its own folder/CSV. Period boards never merge into full-game files.
- Auto-enable only inside its season window AND with a real board (not 1-5 stray props).
- 2H/4Q/2P/3P boards are live-only (they post after tip-off) and are not fetched in pregame windows; 1Q/1H/1P boards fetch on their own league ids. Season-long boards stay off pregame.
- New sport/board = add it to the config only; it inherits these rules automatically.

DATA INTEGRITY
- line_events keyed by board/league_id, never by sport family.
- Period boards held from tickets until period L5/projections exist.
- Keep the on-disk Standard/Goblin/Demon re-read check (separate counts, never combined).
- Publish uses dated outputs only; missing sport = skip, never fall back to old files.

OUTPUT
- ASCII only. One summary block per board, one table per run:
  Sport | Board | Fetch | Pipeline | Eligible | Card | Status
- logs\run_summary_<date>.json every run.

CHANGES TO THIS STANDARD
Only with Kevin's approval. Any code change that breaks a rule must fail the test above.
