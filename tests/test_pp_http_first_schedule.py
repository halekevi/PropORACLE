"""Scheduled PrizePicks fetches stay HTTP-first, same shape as the manual pulls."""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def test_cascade_http_pass_does_not_fail_fast_or_drop_timeouts():
    text = _read("scripts/prizepicks_step1_cascade.ps1")
    assert "HTTP only -- Chrome stays closed" in text
    assert "staying on HTTP, Chrome stays closed" in text
    assert "queued for CDP after every league HTTP" not in text
    assert "http_timeout_defer_cdp" not in text
    assert "if ($nfl -and \"$Mode\" -eq \"http\") { return 360 }" in text


def test_nba_and_nfl_scheduled_fetches_skip_empty_side_boards():
    pipe = _read("run_pipeline.ps1")
    nfl = _read("scripts/run_nfl_pipeline.ps1")
    late = _read("scripts/run_nba_late_fetch.ps1")
    assert pipe.count('"--no-preseason"') >= 3
    assert '"--no-season"' in nfl
    assert '"--no-preseason"' in nfl
    assert '"--no-season"' in late
    assert "Fetch PrizePicks (HTTP first)" in pipe
    assert "BeginConnect(\"127.0.0.1\", 9222" not in pipe.split("NBA PERIOD PIPELINE")[1][:2500]
    assert "HTTP only -- Chrome stays closed" in pipe


def test_late_fetch_http_matches_manual_pull():
    late = _read("scripts/run_nba_late_fetch.ps1")
    assert "--fail-fast" not in late
    assert "-CdpWhenListening" not in late
    assert "browser-first" not in late
    start = late.index("Fetching NFL + NFLP props")
    chunk = late[start : start + 1400]
    assert "--no-season" in chunk
    assert "--no-preseason" in chunk
    assert "-HttpTimeoutSec 300" in chunk
    nba_start = late.index("Fetching NBA props")
    nba_chunk = late[nba_start : nba_start + 900]
    assert "--no-preseason" in nba_chunk
    assert "--fail-fast" not in nba_chunk


def test_fallback_fetch_commands_use_the_manual_spec():
    late = _read("scripts/run_nba_late_fetch.ps1")
    daily = _read("scripts/run_daily.ps1")
    manual = _read("scripts/pp_manual_step1.ps1")
    cascade = _read("scripts/prizepicks_step1_cascade.ps1")
    assert "Get-PpManualStep1Launch" in manual
    assert "Get-LateFetchManualPyArgs" in late
    assert "Get-PpManualStep1Launch" in daily
    assert "callerScript -eq $manualScript" in cascade
    assert '"--retries", "2"' in manual
    assert '"--max_pages", "20"' in manual
    assert '"--per_page", "250"' in manual
    nfl = manual.split('{ $_ -in @("NFL", "NFL1Q", "NFL1H", "NFLP") }', 1)[1]
    nfl = nfl.split('{ $_ -in @("CBB", "WCBB") }', 1)[0]
    assert '"--retries", "2"' in nfl
    assert '"--max_pages", "20"' in nfl
    assert '"--per_page", "250"' in nfl
    period = _read("scripts/_run_nba_period_refresh.ps1")
    wnba = _read("scripts/run_wnba_pipeline.ps1")
    soccer = _read("Sports/Soccer/scripts/run_soccer_pipeline.ps1")
    assert '"--retries", "2"' in period
    assert "--cooldown_seconds" not in period
    assert "step1_fetch_prizepicks_api.py" in wnba
    assert "--retries 2" in wnba or '"--retries", "2"' in wnba
    assert "Get-PpManualStep1Launch" in soccer


def test_period_refresh_does_not_cdp_just_because_chrome_is_up():
    text = _read("scripts/_run_nba_period_refresh.ps1")
    assert "BeginConnect(\"127.0.0.1\", 9222" not in text
    assert "--fail-fast" not in text
    assert "--no-preseason" in text
