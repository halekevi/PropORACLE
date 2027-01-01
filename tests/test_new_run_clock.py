"""New run clock: fetch-only windows and retired old full-run tasks."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def test_fetch_only_scores_board_without_tickets_or_payout():
    text = _read("scripts/run_fetch_only.ps1")
    assert "run_scheduled_pp_http.ps1" in text
    assert "Publish-WindowLiveSite.ps1" in text
    assert "stamp_fetch_window.py" in text
    assert "build_goblin100_tickets.py" not in text
    assert "run_live_payout_capture.ps1" not in text
    assert "-SkipFetch" in text
    assert "-SkipCombined" in text
    assert 'ValidateSet("4AM", "8AM", "4PM")' in text


def test_full_windows_accept_the_new_clock():
    text = _read("scripts/run_daily_window.ps1")
    assert '"2AM"' in text and '"6AM"' in text and '"10AM"' in text and '"12PM"' in text


def test_register_disables_the_old_full_runs():
    text = _read("scripts/Register_Daily_Task.ps1")
    assert "PropOracle - Daily 1AM" in text
    assert 'Disable-ScheduledTask -TaskName $retiredFull.Name' in text
    assert "PropOracle - Payout AM" in text
    assert "PropOracle - Payout PM" in text
    assert '-At "16:35"' in text
    assert '-At "03:45"' in text
