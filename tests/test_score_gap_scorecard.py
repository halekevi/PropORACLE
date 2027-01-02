"""Score timing is logged, and the scorecard is written before the late wrapper steps."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def test_daily_logs_score_timing_and_writes_scorecard_after_dual_card():
    text = _read("scripts/run_daily.ps1")
    assert "STEP C score timing:" in text
    g100 = text.find("STEP D-G100 - Goblin-100 dual card: OK")
    score = text.find("# Write the scorecard as soon as the dual card exists")
    done = text.find("Daily run complete")
    assert g100 != -1 and score != -1 and done != -1
    assert g100 < score < done


def test_window_writes_scorecard_before_the_second_ticket_rebuild():
    text = _read("scripts/run_daily_window.ps1")
    early = text.find("scorecard after daily")
    rebuild = text.find("Goblin-100 + mixer dual card")
    assert early != -1 and rebuild != -1 and early < rebuild


def test_day_ahead_writes_scorecard_right_after_publish():
    text = _read("scripts/run_daily_day_ahead.ps1")
    publish = text.find("Publish-WindowLiveSite.ps1")
    early = text.find("scorecard after publish")
    done = text.find("[DAY-AHEAD] Done")
    assert publish != -1 and early != -1 and done != -1
    assert publish < early < done
