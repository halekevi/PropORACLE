"""Paced line tracker: leagues failure skips the tick, soccer leagues stay separate."""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

import random

from utils.line_tracker_pace import (
    MAX_REQUESTS_PER_HOUR,
    MIN_GAP_SECONDS,
    apply_board,
    apply_leagues,
    due_board,
    empty_state,
    next_leagues_gap,
    note_request,
    plan_tick,
    promo_quiet_reason,
    refresh_lock_reason,
    shared_budget_reason,
    tracker_pulls,
)

ET = ZoneInfo("America/New_York")


def _at(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, 14, hour, minute, tzinfo=ET)


def test_cleaned_pulls_drop_cfb1h_and_keep_soccer_leagues_separate():
    units = tracker_pulls()
    keys = [u["key"] for u in units]
    assert "CFB1H" not in keys
    assert "EUROGOLF" not in keys
    assert "MLB" not in keys
    soccer = [u for u in units if u["family"] == "SOCCER"]
    assert len(soccer) >= 2
    assert len({u["league_id"] for u in soccer}) == len(soccer)


def test_failed_leagues_does_not_plan_a_board():
    now = _at(18, 0)
    state = empty_state()
    plan = plan_tick(now=now, state=state, units=tracker_pulls())
    assert plan["action"] == "leagues"
    apply_leagues(state, now=now, counts=None, ok=False)
    later = _at(18, 4)
    plan = plan_tick(now=later, state=state, units=tracker_pulls())
    assert plan["action"] == "skip"
    assert plan["reason"] == "leagues_failed"


def test_opening_pulls_only_a_posted_league_and_waits_three_minutes():
    now = _at(18, 0)
    state = empty_state()
    units = [
        {"key": "NBA", "league_id": "7", "family": "NBA"},
        {"key": "EPL", "league_id": "14", "family": "SOCCER"},
        {"key": "MLS", "league_id": "6", "family": "SOCCER"},
    ]
    apply_leagues(state, now=now, counts={"7": 10, "14": 4, "6": 0}, ok=True)
    plan = plan_tick(now=_at(18, 1), state=state, units=units)
    assert plan["action"] == "skip"
    assert plan["reason"] == "min_gap"
    plan = plan_tick(now=_at(18, 3), state=state, units=units)
    assert plan["action"] == "board"
    assert plan["unit"] == "NBA"
    apply_board(state, now=_at(18, 3), unit_key="NBA", mode="opening", row_count=10)
    plan = plan_tick(now=_at(18, 6), state=state, units=units)
    assert plan["action"] == "board"
    assert plan["unit"] == "EPL"
    assert due_board(units, state, _at(18, 6))["key"] == "EPL"


def test_quiet_hours_and_one_morning_pass():
    state = empty_state()
    plan = plan_tick(now=_at(14, 0), state=state, units=tracker_pulls())
    assert plan["reason"] == "quiet_hours"
    plan = plan_tick(now=_at(15, 0), state=state, units=tracker_pulls())
    assert plan["action"] == "leagues"
    morning = _at(5, 10)
    apply_leagues(
        state,
        now=morning,
        counts={"7": 8},
        ok=True,
    )
    # Morning leagues mark the day, so the next tick can pull a posted board.
    state["last_request_at"] = morning.timestamp() - MIN_GAP_SECONDS
    units = [{"key": "NBA", "league_id": "7", "family": "NBA"}]
    plan = plan_tick(now=_at(5, 14), state=state, units=units)
    assert plan["action"] == "board"
    assert plan["mode"] == "morning"
    apply_board(state, now=_at(5, 14), unit_key="NBA", mode="morning", row_count=8)
    state["last_request_at"] = _at(5, 14).timestamp()
    plan = plan_tick(now=_at(5, 20), state=state, units=units)
    assert plan["action"] == "skip"
    assert plan["reason"] == "nothing_due"


def test_promo_shares_the_rolling_cap_and_yields_before_opening():
    state = empty_state()
    now = _at(16, 10)
    for _ in range(MAX_REQUESTS_PER_HOUR):
        note_request(state, now)
    assert shared_budget_reason(state, now) == "hourly_cap"
    assert promo_quiet_reason(_at(16, 45)) == "promo_quiet_before_opening"
    assert promo_quiet_reason(_at(17, 0)) == "promo_quiet_before_opening"
    assert promo_quiet_reason(_at(17, 15)) == ""
    plan = plan_tick(now=_at(17, 0), state=state, units=tracker_pulls())
    assert plan["reason"] == "hourly_cap"


def test_leagues_jitter_stays_inside_the_drop_clock_gap():
    rng = random.Random(7)
    gaps = [next_leagues_gap(rng) for _ in range(40)]
    assert min(gaps) >= 15 * 60 - 120
    assert max(gaps) <= 15 * 60 + 120
    assert all(gap != 15 * 60 for gap in gaps)
    assert len(set(gaps)) > 1


def test_dead_pid_lock_is_free(tmp_path):
    lock = tmp_path / "refresh.lock"
    lock.write_text("captcha hold | PID 23048 | 2026-12-14 16:17:16", encoding="utf-8")
    assert refresh_lock_reason(lock, pid_alive=lambda pid: False) == ""
    assert refresh_lock_reason(lock, pid_alive=lambda pid: True)


def test_opening_board_is_pulled_once_until_morning():
    state = empty_state()
    units = [{"key": "NBA", "league_id": "7", "family": "NBA"}]
    apply_leagues(state, now=_at(18, 0), counts={"7": 40}, ok=True)
    state["last_request_at"] = _at(18, 0).timestamp() - MIN_GAP_SECONDS
    plan = plan_tick(now=_at(18, 4), state=state, units=units)
    assert plan["action"] == "board"
    apply_board(state, now=_at(18, 4), unit_key="NBA", mode="opening", row_count=40)
    state["last_request_at"] = _at(18, 4).timestamp() - MIN_GAP_SECONDS
    state["last_leagues_at"] = _at(18, 4).timestamp()
    state["leagues_gap_s"] = 15 * 60
    plan = plan_tick(now=_at(18, 8), state=state, units=units)
    assert plan["action"] == "skip"
    assert plan["reason"] == "nothing_due"


def test_drop_clock_logs_count_changes(tmp_path):
    path = tmp_path / "drop_clock.jsonl"
    state = empty_state()
    units = [{"key": "NBA", "league_id": "7", "family": "NBA"}]
    apply_leagues(
        state,
        now=_at(15, 5),
        counts={"7": 0},
        ok=True,
        drop_clock=path,
        units=units,
        rng=random.Random(1),
    )
    apply_leagues(
        state,
        now=_at(15, 20),
        counts={"7": 40},
        ok=True,
        drop_clock=path,
        units=units,
        rng=random.Random(2),
    )
    rows = [__import__("json").loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert rows[-1]["sport"] == "NBA"
    assert rows[-1]["league_id"] == "7"
    assert rows[-1]["old_count"] == 0
    assert rows[-1]["new_count"] == 40
    assert rows[-1]["action_taken"] == "leagues"
    assert rows[-1]["timestamp_et"].startswith("2026-12-14T15:20:00")
