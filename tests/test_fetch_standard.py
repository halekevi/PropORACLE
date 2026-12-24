"""PrizePicks fetch standard: sequential HTTP, no 403 retries, short timeouts."""

from __future__ import annotations

import ast
import re
from pathlib import Path

from utils.pp_boards import (
    HTTP_REQUEST_TIMEOUT_MAX_SEC,
    HTTP_REQUEST_TIMEOUT_SEC,
    SKIP_1AM_BOARDS,
    BoardFetchBlocked,
    boards_for_run,
    board_by_id,
    filter_allowed_boards,
    league_fetch_skip_reason,
    require_league_fetch_allowed,
)

ROOT = Path(__file__).resolve().parents[1]

FETCH_PY = (
    "Sports/NBA/scripts/step1_fetch_prizepicks_api.py",
    "Sports/NFL/scripts/step1_fetch_prizepicks_nfl.py",
    "Sports/NHL/scripts/step1_fetch_prizepicks_nhl.py",
    "Sports/Soccer/scripts/step1_fetch_prizepicks_soccer.py",
    "Sports/Tennis/scripts/step1_fetch_prizepicks_tennis.py",
    "Sports/Golf/scripts/step1_fetch_prizepicks_golf.py",
    "Sports/WNBA/step1_fetch_prizepicks.py",
    "Sports/MLB/scripts/step1_fetch_prizepicks_mlb.py",
    "Sports/CFB/scripts/pipeline/step1_pp_cfb_scraper.py",
    "Sports/CBB/scripts/pipeline/step1_pp_cbb_scraper.py",
    "utils/prizepicks_cdp.py",
    "utils/prizepicks_http.py",
)

SCHEDULED_PS1 = (
    "run_pipeline.ps1",
    "scripts/run_daily.ps1",
    "scripts/run_nba_late_fetch.ps1",
    "scripts/run_nfl_pipeline.ps1",
    "scripts/prizepicks_step1_cascade.ps1",
    "scripts/run_daily_day_ahead.ps1",
    "scripts/run_scheduled_pp_http.ps1",
    "scripts/pp_manual_step1.ps1",
)

_TIMEOUT_CALL = re.compile(
    r"""(?x)
    (?:session\.get|requests\.get|urlopen)\([^)]*timeout\s*=\s*
    (?:
        \(\s*([0-9]+(?:\.[0-9]+)?)\s*,\s*([0-9]+(?:\.[0-9]+)?)\s*\)
        |
        ([0-9]+(?:\.[0-9]+)?)
    )
    """
)


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def test_standard_doc_and_cursor_rule_exist():
    doc = _read("docs/FETCH_STANDARD.md")
    rule = _read(".cursor/rules/prizepicks-fetch.mdc")
    assert "utils/pp_boards.py is the single source of truth" in doc
    assert "NBA1Q/NBA1H/NBA2H/NBA4Q never in the 1 AM run" in doc
    assert "docs/FETCH_STANDARD.md" in rule
    assert "alwaysApply: true" in rule


def test_board_config_fields_and_period_folders():
    nba = board_by_id("NBA")
    nba1q = board_by_id("NBA1Q")
    nflszn = board_by_id("NFLSZN")
    assert nba is not None and nba1q is not None and nflszn is not None
    assert nba.output_folder != nba1q.output_folder
    assert nba1q.period is True
    assert nflszn.enabled is False
    assert HTTP_REQUEST_TIMEOUT_SEC <= HTTP_REQUEST_TIMEOUT_MAX_SEC


def test_soccer_and_tennis_fetch_after_period_boards():
    boards = [item.board for item in boards_for_run("2026-12-20")]
    assert boards[-2:] == ["SOCCER", "TENNIS"]
    assert boards.index("GOLF") < boards.index("NFL1Q")
    assert boards.index("SOCCER1H") < boards.index("SOCCER")
    one_am = [item.board for item in boards_for_run("2026-12-20", window="1AM")]
    assert one_am[-2:] == ["SOCCER", "TENNIS"]
    assert "NBA1Q" not in one_am and "NBA1H" not in one_am


def test_december_run_skips_disabled_and_out_of_season_boards():
    boards = {item.board for item in boards_for_run("2026-12-20")}
    assert "NBA" in boards and "NFL" in boards and "NHL" in boards
    for wanted in (
        "NFL1Q",
        "NFL1H",
        "NBA1Q",
        "NBA1H",
        "NHL1P",
        "CFB1H",
        "CBB1H",
        "SOCCER1H",
    ):
        assert wanted in boards
    for banned in (
        "NFL2H",
        "NFL4Q",
        "NBA2H",
        "NBA4Q",
        "NHL2P",
        "NHL3P",
        "CFB2H",
        "CFB4Q",
        "CBB2H",
        "WCBB2H",
        "SOCCER2H",
        "MLB",
        "WNBA",
        "WNBA1H",
        "WNBA1Q",
        "WNBA2H",
        "WNBA4Q",
        "NFLSZN",
        "NFLP",
        "NBAP",
        "NBASZN",
        "SOCCERSZN",
        "WORLDCUP",
        "EUROGOLF",
    ):
        assert banned not in boards


def test_live_only_boards_never_fetch_pregame():
    for name, lid in (("NBA4Q", "149"), ("NFL4Q", "152"), ("NHL3P", "226"), ("WNBA2H", "194")):
        board = board_by_id(name)
        assert board is not None and board.live_only is True
        assert "live-only" in (league_fetch_skip_reason(lid, "2026-12-20") or "")
    for name in ("CBB1H", "SOCCER1H", "NBA1H", "NFL1Q"):
        board = board_by_id(name)
        assert board is not None and board.live_only is False


def test_wnba_window_covers_finals():
    finals = {item.board for item in boards_for_run("2026-10-31")}
    assert {"WNBA", "WNBA1Q", "WNBA1H"} <= finals
    assert "WNBA" not in {item.board for item in boards_for_run("2026-11-01")}


def test_1am_never_fetches_nba_period_boards():
    boards = {item.board for item in boards_for_run("2026-12-20", window="1AM")}
    assert SKIP_1AM_BOARDS.isdisjoint(boards)
    assert "NBA2H" not in boards and "NBA4Q" not in boards
    late = _read("scripts/run_nba_late_fetch.ps1")
    assert 'NBA1H/NBA1Q SKIP -- 1AM leaves period boards' in late


def test_scheduled_fetch_is_serialized_not_parallel_boards():
    cascade = _read("scripts/prizepicks_step1_cascade.ps1")
    late = _read("scripts/run_nba_late_fetch.ps1")
    pipe = _read("run_pipeline.ps1")
    assert "Enter-PropOraclePpFetchSlot" in cascade
    assert "Start-Job" not in late
    # Parallel sport jobs may score, but step1 still takes the single PP fetch slot.
    assert "Invoke-PrizePicksStep1Cascade" in pipe
    assert "PP fetch slot acquired" in cascade


def test_scheduled_http_pass_does_not_open_cdp_early():
    daily = _read("scripts/run_daily.ps1")
    late = _read("scripts/run_nba_late_fetch.ps1")
    cascade = _read("scripts/prizepicks_step1_cascade.ps1")
    pipe = _read("run_pipeline.ps1")
    runner = _read("scripts/run_scheduled_pp_http.ps1")
    doc = _read("docs/FETCH_STANDARD.md")
    assert "Board fetch stays HTTP" in doc
    assert "Chrome stays closed" in cascade
    assert "HTTP miss -- Chrome stays closed" in cascade
    board_cdp = re.compile(r"--cdp(?!-url)")
    assert board_cdp.search(cascade) is None
    assert "--playwright" not in cascade
    assert "Add-PrizePicksDeferredCdp" not in runner
    assert "queued for CDP" not in runner
    assert "queued for CDP" not in late
    assert board_cdp.search(late) is None
    assert "deferred CDP batch" not in daily
    assert board_cdp.search(daily) is None
    assert board_cdp.search(pipe) is None
    assert "--playwright" not in pipe
    assert "queued for CDP" not in pipe
    period = pipe.split("NBA PERIOD PIPELINE", 1)[1][:2500]
    assert 'BeginConnect("127.0.0.1", 9222' not in period
    assert "Fetch PrizePicks (HTTP first)" in period


def test_board_fetchers_ignore_cdp_and_playwright():
    for rel in FETCH_PY:
        if rel.startswith("utils/"):
            continue
        text = _read(rel)
        assert "force_http_board_fetch" in text, rel


def test_fetch_http_timeouts_are_at_most_15s():
    too_long: list[str] = []
    for rel in FETCH_PY:
        text = _read(rel)
        for match in _TIMEOUT_CALL.finditer(text):
            values = [float(v) for v in match.groups() if v]
            worst = max(values) if values else 0.0
            if worst > HTTP_REQUEST_TIMEOUT_MAX_SEC:
                line = text[: match.start()].count("\n") + 1
                too_long.append(f"{rel}:{line} timeout={worst}")
        tree = ast.parse(text)
        for node in ast.walk(tree):
            if isinstance(node, ast.keyword) and node.arg == "timeout":
                raw = ast.literal_eval(node.value) if isinstance(node.value, (ast.Constant, ast.Tuple)) else None
                if isinstance(raw, tuple):
                    worst = max(float(x) for x in raw)
                elif isinstance(raw, (int, float)):
                    worst = float(raw)
                else:
                    continue
                # Playwright uses milliseconds; HTTP request timeouts stay in seconds.
                if worst > 1000:
                    continue
                if worst > HTTP_REQUEST_TIMEOUT_MAX_SEC:
                    too_long.append(f"{rel}:{getattr(node, 'lineno', '?')} timeout={worst}")
    assert too_long == [], "HTTP request timeout > 15s:\n" + "\n".join(too_long)


def test_fetchers_do_not_retry_after_403():
    offenders: list[str] = []
    retry_tokens = ("continue", "Backing off", "rotate", "retrying")
    for rel in FETCH_PY:
        text = _read(rel)
        lines = text.splitlines()
        for idx, line in enumerate(lines):
            if "status_code == 403" not in line and "status_code==403" not in line:
                continue
            window = "\n".join(lines[idx : idx + 12])
            if "fail_fast" in window and "if r.status_code == 403 and fail_fast" in window:
                # A fail-fast-only stop still retries when fail_fast is off.
                offenders.append(f"{rel}:{idx+1} 403 stop is fail-fast only")
                continue
            if any(token in window for token in retry_tokens) and "no retries" not in window.lower() and "not retrying" not in window.lower() and "stopping immediately" not in window.lower() and "stop immediately" not in window.lower():
                offenders.append(f"{rel}:{idx+1} retries after 403")
    # CBB/CFB stop on the shared NBA client, which raises after the first 403.
    for rel in (
        "Sports/CBB/scripts/pipeline/step1_pp_cbb_scraper.py",
        "Sports/CFB/scripts/pipeline/step1_pp_cfb_scraper.py",
    ):
        text = _read(rel)
        if "fetch_pp_board_pages" not in text or "stop immediately" not in text:
            offenders.append(f"{rel} missing shared-client 403 stop")
        if "requests.Session()" in text:
            offenders.append(f"{rel} still uses requests.Session")
    http = _read("utils/prizepicks_http.py")
    if "fail_fast=True" not in http or "forbid_max_cooldown_windows=0" not in http:
        offenders.append("utils/prizepicks_http.py shared board fetch is not fail-fast")
    cfb = _read("Sports/CFB/scripts/pipeline/step1_pp_cfb_scraper.py")
    if "status_code == 403 and fail_fast" in cfb:
        offenders.append("Sports/CFB/scripts/pipeline/step1_pp_cfb_scraper.py retries 403 unless fail-fast")
    assert offenders == [], "403 retry / missing stop:\n" + "\n".join(offenders)


def test_1am_runs_the_same_daily_path_as_5am():
    one = _read("scripts/run_daily_1am.ps1")
    five = _read("scripts/run_daily_5am.ps1")
    assert "scripts\\run_daily.ps1" in one or "scripts/run_daily.ps1" in one
    assert "run_nba_late_fetch.ps1" not in one
    assert 'PROPORACLE_BET_WINDOW = "1AM"' in one
    assert "-SkipGrader" in one
    assert "Set-SoftPullFetchPlan" not in one
    assert "Set-PaceDailyReuse" not in one
    assert "Set-SoftPullFetchPlan" not in five
    assert "scripts\\run_daily.ps1" in five or "scripts/run_daily.ps1" in five
    day = _read("scripts/run_daily_day_ahead.ps1")
    assert "Set-SoftPullFetchPlan" not in day
    window = _read("scripts/run_daily_window.ps1")
    assert "run_daily.ps1" in window
    daily = _read("scripts/run_daily.ps1")
    assert 'PROPORACLE_PP_FETCH_SPORTS = ""' in daily
    helper = _read("scripts/Publish-WindowLiveSite.ps1")
    assert "--write-slate-web-only" in helper
    assert "Publish-LiveSite.ps1" in helper
    for rel in (
        "scripts/run_daily_window.ps1",
        "scripts/run_daily_1am.ps1",
        "scripts/run_daily_5am.ps1",
    ):
        text = _read(rel)
        assert "Publish-WindowLiveSite.ps1" in text
        fail_at = text.find("run_daily failed")
        pub_at = text.find("Publish-WindowLiveSite.ps1")
        assert pub_at != -1 and fail_at != -1 and pub_at < fail_at
    day_pub = _read("scripts/run_daily_day_ahead.ps1")
    assert "Publish-WindowLiveSite.ps1" in day_pub
    assert "publish_failed" in day_pub


def test_scheduled_http_uses_manual_commands_sequentially():
    daily = _read("scripts/run_daily.ps1")
    late = _read("scripts/run_nba_late_fetch.ps1")
    runner = _read("scripts/run_scheduled_pp_http.ps1")
    manual = _read("scripts/pp_manual_step1.ps1")
    assert "run_scheduled_pp_http.ps1" in daily
    assert "run_scheduled_pp_http.ps1" in late
    assert "boards_for_run" in runner
    assert "Start-Sleep" in runner
    assert "$gap = 60" in runner
    assert "Get-Random -Minimum 20" not in runner
    assert "Test-PrizePicksHttpBlockedText" in runner
    assert "60s gap between boards" in _read("docs/FETCH_STANDARD.md")
    assert "--fail-fast" in manual
    assert '"--retries", "2"' in manual
    assert '"--max_pages", "20"' in manual
    assert '"--max-pages", "20"' in manual
    assert "Get-PpManualStep1Launch" in manual
    assert "Get-LateFetchManualPyArgs" in late
    assert "--no-preseason" in manual
    assert "--no-season" in manual
    cbb = _read("Sports/CBB/scripts/pipeline/step1_pp_cbb_scraper.py")
    cfb = _read("Sports/CFB/scripts/pipeline/step1_pp_cfb_scraper.py")
    assert "fetch_pp_board_pages" in cbb and "fetch_pp_board_pages" in cfb
    assert 'default="prizepools"' not in cbb and 'default="prizepools"' not in cfb
    assert "max_pages = 4" not in cbb and "max_pages = 4" not in cfb
    assert "NFLSZN" not in runner
    assert "163" not in manual


def test_seasonal_boards_are_not_bundled_into_main_fetches():
    nfl = _read("scripts/run_nfl_pipeline.ps1")
    late = _read("scripts/run_nba_late_fetch.ps1")
    pipe = _read("run_pipeline.ps1")
    assert '"--no-season"' in nfl
    assert '"--no-season"' in late or '"--no-season"' in _read("scripts/pp_manual_step1.ps1")
    assert '"--no-preseason"' in pipe
    cascade_call = nfl.split("Invoke-PrizePicksStep1Cascade", 1)[1][:500]
    assert "--league_id" in cascade_call or "--no-season" in nfl
    assert "163" not in cascade_call


def test_fetch_code_consults_board_config():
    missing = [rel for rel in FETCH_PY if "pp_boards" not in _read(rel)]
    # Shared HTTP helper delegates to the NBA fetcher, which is gated.
    missing = [rel for rel in missing if rel != "utils/prizepicks_http.py"]
    assert missing == [], "fetch code does not consult utils/pp_boards.py:\n" + "\n".join(missing)


def test_disabled_and_out_of_season_boards_are_blocked_without_network():
    assert league_fetch_skip_reason("163", "2026-12-20")
    assert league_fetch_skip_reason("237", "2026-12-20")
    assert league_fetch_skip_reason("44", "2026-12-20")
    assert league_fetch_skip_reason("2", "2026-12-20")
    assert league_fetch_skip_reason("3", "2026-12-20")
    assert league_fetch_skip_reason("131", "2026-12-20")
    assert league_fetch_skip_reason("241", "2026-12-20")
    assert league_fetch_skip_reason("7", "2026-12-20") is None
    assert league_fetch_skip_reason("25", "2026-12-20")
    assert league_fetch_skip_reason("80", "2026-12-20")
    assert league_fetch_skip_reason("242", "2026-12-20") is None
    assert league_fetch_skip_reason("290", "2026-12-20") is None
    assert league_fetch_skip_reason("192", "2026-12-20", window="1AM")
    assert league_fetch_skip_reason("80", "2026-12-20", window="1AM")
    assert league_fetch_skip_reason("194", "2026-12-20")
    try:
        require_league_fetch_allowed("163", "2026-12-20")
        raise AssertionError("NFLSZN should be blocked")
    except BoardFetchBlocked:
        pass
    kept = filter_allowed_boards({"7": "NBA", "237": "NBAP"}, "2026-12-20")
    assert kept == {"7": "NBA"}


def test_nfl_403_is_not_swallowed_by_generic_retry():
    nfl = _read("Sports/NFL/scripts/step1_fetch_prizepicks_nfl.py")
    assert "except RuntimeError:" in nfl
    assert "stop immediately" in nfl
    nba = _read("Sports/NBA/scripts/step1_fetch_prizepicks_api.py")
    partner = nba.split("Trying partner-api.prizepicks.com", 1)[1]
    fallback = partner.split("falling back to api.prizepicks.com", 1)[0]
    assert "raise" in fallback
    assert "403" in fallback


def test_partner_429_does_not_fall_back_to_api_host():
    for rel in (
        "utils/prizepicks_http.py",
        "Sports/NBA/scripts/step1_fetch_prizepicks_api.py",
        "Sports/NFL/scripts/step1_fetch_prizepicks_nfl.py",
    ):
        src = _read(rel)
        before = src.split("falling back to api.prizepicks.com", 1)[0]
        guard = before[before.rfind("BOARD_FETCH"):]
        assert '"429" in msg' in guard and "raise" in guard, rel


def test_nfl_429_fails_fast_without_sleeping():
    nfl = _read("Sports/NFL/scripts/step1_fetch_prizepicks_nfl.py")
    block = nfl.split("if r.status_code == 429:", 1)[1].split("if r.status_code == 403:", 1)[0]
    assert "HTTP_429_FAIL_FAST" in block
    assert "time.sleep" not in block


def test_board_fetch_does_not_send_live_in_game_follow_up():
    from utils.pp_boards import skip_in_game_supplement

    assert skip_in_game_supplement(window="5AM") is True
    assert skip_in_game_supplement(window="9AM") is True
    assert skip_in_game_supplement(window="1PM") is True
    for rel in (
        "utils/prizepicks_http.py",
        "Sports/NBA/scripts/step1_fetch_prizepicks_api.py",
        "Sports/Soccer/scripts/step1_fetch_prizepicks_soccer.py",
        "utils/prizepicks_cdp.py",
        "Sports/WNBA/step1_fetch_prizepicks.py",
    ):
        src = _read(rel)
        assert 'in_game"] = "true"' not in src
        assert "&in_game=true" not in src
        assert 'flags = ["false", "true"]' not in src
        assert '["false", "true"]' not in src
    soccer = _read("Sports/Soccer/scripts/step1_fetch_prizepicks_soccer.py")
    assert "api.prizepicks.com/projections" not in soccer.split("def fetch_board", 1)[1].split("def fetch_boards_via_cdp", 1)[0]


def test_soccer_empty_board_exits_as_no_slate():
    soccer = _read("Sports/Soccer/scripts/step1_fetch_prizepicks_soccer.py")
    empty = soccer.split("if not all_rows:", 1)[1].split("df = pd.DataFrame(all_rows)", 1)[0]
    assert "no slate" in empty
    assert "sys.exit(0)" in empty
    assert "sys.exit(1)" not in empty
    fetch = soccer.split("def fetch_board", 1)[1].split("def fetch_boards_via_cdp", 1)[0]
    assert "raise" in fetch
    assert "HTTP fetch failed" in fetch


def test_empty_successful_board_exits_as_no_slate_on_every_fetcher():
    """A successful 0-projection response is no slate. Fetch failures still exit nonzero."""
    nba = _read("Sports/NBA/scripts/step1_fetch_prizepicks_api.py")
    nba_empty = nba.split("if not all_rows:", 1)[1].split("# Optional raw JSON", 1)[0]
    assert "no slate" in nba_empty
    assert "_write_empty_and_exit(0)" in nba_empty
    assert "_write_empty_and_exit(1)" in nba_empty
    assert "Fetch failed" in nba_empty

    mlb = _read("Sports/MLB/scripts/step1_fetch_prizepicks_mlb.py")
    mlb_empty = mlb.split("# ── Empty guard", 1)[1].split("# ── Parse", 1)[0]
    assert "no slate" in mlb_empty
    assert "sys.exit(0)" in mlb_empty
    assert "FETCH_FAILED" in mlb_empty
    assert "sys.exit(0 if should_preserve_append_output" in mlb_empty

    cfb = _read("Sports/CFB/scripts/pipeline/step1_pp_cfb_scraper.py")
    assert "return None" in cfb.split("def fetch_cfb_projections", 1)[1].split("def main", 1)[0]
    cfb_empty = cfb.split("if df is None:", 1)[1].split("# ── Bouncer", 1)[0]
    assert "no slate" in cfb_empty
    assert "return 0" in cfb_empty
    assert "return 1" in cfb_empty

    cbb = _read("Sports/CBB/scripts/pipeline/step1_pp_cbb_scraper.py")
    assert "return None" in cbb.split("def fetch_cbb_projections", 1)[1].split("def main", 1)[0]
    cbb_empty = cbb.split("if df is None:", 1)[1].split("# ── Bouncer", 1)[0]
    assert "no slate" in cbb_empty
    assert "return 0" in cbb_empty
    assert "return 1" in cbb_empty
    assert "raise SystemExit(main() or 0)" in cbb

    tennis = _read("Sports/Tennis/scripts/step1_fetch_prizepicks_tennis.py")
    tennis_empty = tennis.split("if not data:", 1)[1].split("rows = build_tennis_rows", 1)[0]
    assert "no slate" in tennis_empty
    assert "sys.exit(1)" not in tennis_empty

    nfl = _read("Sports/NFL/scripts/step1_fetch_prizepicks_nfl.py")
    nfl_empty = nfl.split("if not all_rows:", 1)[1].split("if args.raw_json:", 1)[0]
    assert "empty board" in nfl_empty or "no slate" in nfl_empty
    assert "return 0" in nfl_empty
    assert "sys.exit(1)" in nfl_empty

    nhl = _read("Sports/NHL/scripts/step1_fetch_prizepicks_nhl.py")
    nhl_fetch = nhl.split("def fetch_via_direct_api", 1)[1].split("def fetch_via_requests", 1)[0]
    assert "raise" in nhl_fetch
    nhl_empty = nhl.split("if not rows:", 1)[1].split("fetch_date =", 1)[0]
    assert "no slate" in nhl_empty
    assert "sys.exit(0)" in nhl_empty
    assert "sys.exit(1)" in nhl_empty

    golf = _read("Sports/Golf/scripts/step1_fetch_prizepicks_golf.py")
    golf_empty = golf.split("if not data:", 1)[1].split("rows = build_golf_rows", 1)[0]
    assert "no board" in golf_empty or "no slate" in golf_empty
    assert "sys.exit(1)" not in golf_empty

    wnba = _read("Sports/WNBA/step1_fetch_prizepicks.py")
    wnba_empty = wnba.split("http_empty_ok", 1)[1].split("inc = _included_index", 1)[0]
    assert "no slate" in wnba_empty
    assert "sys.exit(0)" in wnba_empty
    assert "FETCH_FAILED" in wnba_empty
    assert "sys.exit(1)" in wnba_empty
