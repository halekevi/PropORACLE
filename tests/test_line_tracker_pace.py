"""Paced line tracker: block stamp, aggregate leagues counts, tomorrow waves."""
from __future__ import annotations

import json
import random
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import scripts.line_tracker_pace as pace_script
from utils.line_tracker_pace import (
    MAX_BOARDS_PER_HOUR,
    MAX_REQUESTS_PER_HOUR,
    MAX_TOMORROW_PULLS,
    MIN_GAP_SECONDS,
    apply_board,
    apply_leagues,
    due_board,
    empty_state,
    load_state,
    next_leagues_gap,
    plan_tick,
    refresh_lock_reason,
    requests_this_hour,
    tracker_pulls,
)

ET = ZoneInfo("America/New_York")


def _at(hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, 14, hour, minute, tzinfo=ET)


def _units():
    return [
        {"key": "NBA", "league_id": "7", "family": "NBA"},
        {"key": "EPL", "league_id": "14", "family": "SOCCER"},
    ]


def test_cleaned_pulls_drop_cfb1h_and_keep_soccer_leagues_separate():
    units = tracker_pulls()
    keys = [u["key"] for u in units]
    assert "CFB1H" not in keys
    assert "EUROGOLF" not in keys
    assert "MLB" not in keys
    soccer = [u for u in units if u["family"] == "SOCCER"]
    assert len(soccer) >= 2
    assert len({u["league_id"] for u in soccer}) == len(soccer)


def test_pull_priority_puts_today_slates_before_nfl():
    units = tracker_pulls()
    keys = [u["key"] for u in units]
    assert keys.index("NBA") < keys.index("NFL")
    assert keys.index("CBB") < keys.index("NFL")
    assert keys.index("NBA1Q") < keys.index("NFL")
    assert keys.index("TENNIS") < keys.index("NFL")
    assert keys.index("SOCCER") < keys.index("NFL")
    # Multi-day NFL family trails the today/tomorrow card stack.
    assert keys.index("NFL") < keys.index("NFL1Q")
    assert keys.index("NFL1Q") < keys.index("NFL1H")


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


def test_leagues_jitter_stays_inside_the_drop_clock_gap():
    rng = random.Random(7)
    gaps = [next_leagues_gap(rng) for _ in range(40)]
    assert min(gaps) >= 15 * 60 - 120
    assert max(gaps) <= 15 * 60 + 120
    assert all(gap != 15 * 60 for gap in gaps)


def test_dead_pid_lock_is_free(tmp_path):
    lock = tmp_path / "refresh.lock"
    lock.write_text("captcha hold | PID 23048 | 2026-12-14 16:17:16", encoding="utf-8")
    assert refresh_lock_reason(lock, pid_alive=lambda pid: False) == ""
    assert refresh_lock_reason(lock, pid_alive=lambda pid: True)


def test_leagues_drop_clock_is_aggregate_only(tmp_path):
    path = tmp_path / "drop_clock.jsonl"
    state = empty_state()
    units = [{"key": "NBA", "league_id": "7", "family": "NBA"}]
    apply_leagues(state, now=_at(18, 51), counts={"7": 9981}, ok=True, drop_clock=path, units=units, rng=random.Random(1))
    apply_leagues(state, now=_at(19, 6), counts={"7": 9501}, ok=True, drop_clock=path, units=units, rng=random.Random(2))
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    row = rows[-1]
    assert row["count_scope"] == "aggregate"
    assert row["old_leagues_total"] == 9981
    assert row["new_leagues_total"] == 9501
    assert row["leagues_total_delta"] == -480
    assert row["tomorrow_rows"] is None
    assert "no per-date breakdown" in row["note"]


def test_first_tomorrow_wave_is_not_done_and_waits_an_hour():
    state = empty_state()
    units = [{"key": "NBA", "league_id": "7", "family": "NBA"}]
    apply_leagues(state, now=_at(19, 6), counts={"7": 9501}, ok=True)
    state["last_request_at"] = _at(19, 6).timestamp() - MIN_GAP_SECONDS
    state["last_leagues_at"] = _at(19, 6).timestamp()
    state["leagues_gap_s"] = 15 * 60
    apply_board(
        state,
        now=_at(19, 9),
        unit_key="NBA",
        mode="opening",
        row_count=9585,
        today_rows=9495,
        tomorrow_rows=90,
    )
    assert "NBA" not in (state.get("opening_done") or {})
    assert state["opening_waves"]["NBA"]["done"] is False
    state["last_request_at"] = _at(19, 9).timestamp() - MIN_GAP_SECONDS
    plan = plan_tick(now=_at(19, 20), state=state, units=units)
    assert plan["action"] == "skip"
    assert plan["reason"] == "board_gap"
    state["last_request_at"] = _at(20, 9).timestamp() - MIN_GAP_SECONDS
    state["last_leagues_at"] = _at(20, 9).timestamp()
    plan = plan_tick(now=_at(20, 10), state=state, units=units)
    assert plan["action"] == "board"
    assert plan["unit"] == "NBA"


def test_tomorrow_wave_stops_when_count_does_not_grow_or_hits_cap(tmp_path):
    path = tmp_path / "drop_clock.jsonl"
    state = empty_state()
    unit = {"key": "NBA", "league_id": "7", "family": "NBA"}
    apply_board(state, now=_at(19, 9), unit_key="NBA", mode="opening", row_count=10, today_rows=8, tomorrow_rows=90, unit=unit, drop_clock=path)
    apply_board(state, now=_at(20, 10), unit_key="NBA", mode="opening", row_count=12, today_rows=8, tomorrow_rows=90, unit=unit, drop_clock=path)
    assert state["opening_waves"]["NBA"]["done"] is True
    assert state["opening_waves"]["NBA"]["done_reason"] == "tomorrow_not_growing"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert rows[-1]["old_tomorrow_rows"] == 90
    assert rows[-1]["new_tomorrow_rows"] == 90
    assert rows[-1]["count_scope"] == "board_dates"
    assert rows[-1]["tomorrow_matchups"] == {}

    growing = empty_state()
    for idx, count in enumerate((10, 40, 80, 120)):
        apply_board(
            growing,
            now=_at(19, 9) if idx == 0 else datetime(2026, 12, 14, 20 + idx, 9, tzinfo=ET),
            unit_key="NBA",
            mode="opening",
            row_count=count,
            today_rows=5,
            tomorrow_rows=count,
        )
    assert growing["opening_waves"]["NBA"]["wave_pulls"] == MAX_TOMORROW_PULLS
    assert growing["opening_waves"]["NBA"]["done_reason"] == "pull_cap"
    assert due_board([unit], growing, datetime(2026, 12, 15, 0, 30, tzinfo=ET)) is None


def test_legacy_opening_done_reopens_for_later_waves(tmp_path):
    path = tmp_path / "pace_state.json"
    path.write_text(json.dumps({"opening_done": {"NBA": "2026-12-15"}, "league_counts": {"7": 10}}), encoding="utf-8")
    state = load_state(path)
    assert "NBA" not in state["opening_done"]
    assert state["opening_waves"]["NBA"]["done"] is False


def _stamp_box(tmp_path, monkeypatch):
    stamp = tmp_path / "pp_datadome_cooldown.stamp"
    live = tmp_path / "live.stamp"

    def active():
        if not stamp.is_file():
            return False, 0
        until = float(stamp.read_text(encoding="utf-8"))
        left = int(until - datetime.now(ET).timestamp())
        return left > 0, max(0, left)

    def write():
        until = datetime.now(ET).timestamp() + 240 * 60
        stamp.write_text(str(until), encoding="utf-8")
        live.write_text(str(until), encoding="utf-8")

    def shared():
        return active()

    monkeypatch.setattr(pace_script, "shared_cooldown", shared)
    monkeypatch.setattr(pace_script, "write_block_stamp", write)
    monkeypatch.setattr(pace_script, "tracker_pulls", _units)
    return stamp


def _ready_state(path: Path, *, leagues: bool) -> None:
    state = empty_state()
    state["league_counts"] = {"7": 40, "14": 4}
    state["last_leagues_ok"] = True
    state["last_leagues_at"] = _at(18, 0).timestamp()
    state["leagues_gap_s"] = 15 * 60
    state["last_request_at"] = _at(18, 0).timestamp()
    if leagues:
        state["last_leagues_at"] = _at(17, 0).timestamp()
    path.write_text(json.dumps(state), encoding="utf-8")


def test_board_401_and_403_stamp_and_next_tick_makes_no_call(tmp_path, monkeypatch):
    stamp = _stamp_box(tmp_path, monkeypatch)
    for status in (401, 403):
        if stamp.exists():
            stamp.unlink()
        state_path = tmp_path / f"state_{status}.json"
        _ready_state(state_path, leagues=False)
        calls = {"n": 0}

        body = ("blocked\n" + ("x" * 240))

        def board_fetch(unit, mode, checked_at, status=status, body=body):
            calls["n"] += 1
            return 0, f"HTTP {status}", status, [], body

        code, plan = pace_script.run_tick(
            now=_at(18, 10),
            once=True,
            board_fetch=board_fetch,
            busy_reason="",
            state_path=state_path,
            drop_clock=tmp_path / "drop.jsonl",
            tick_log=tmp_path / "ticks.jsonl",
        )
        assert code == 1
        assert plan["blocked"] is True
        assert plan["http_status"] == status
        assert plan["body_snippet"] == "blocked " + ("x" * 192)
        assert "\n" not in plan["body_snippet"]
        assert len(plan["body_snippet"]) == 200
        logged = json.loads((tmp_path / "ticks.jsonl").read_text(encoding="utf-8").splitlines()[-1])
        assert logged["http_status"] == status
        assert logged["body_snippet"] == plan["body_snippet"]
        assert stamp.is_file()
        assert calls["n"] == 1

        def boom(*_args, **_kwargs):
            raise AssertionError("network call after cooldown")

        code, plan = pace_script.run_tick(
            now=_at(18, 14),
            once=True,
            leagues_fetch=boom,
            board_fetch=boom,
            busy_reason="",
            state_path=state_path,
            drop_clock=tmp_path / "drop.jsonl",
            tick_log=tmp_path / "ticks.jsonl",
        )
        assert code == 0
        assert plan["reason"] == "datadome_cooldown"
        assert plan["prizepicks_calls"] == 0


def test_multi_page_board_counts_each_page_and_caps_boards(tmp_path, monkeypatch):
    from utils.line_tracker_pace import (
        BOARD_PAGE_CAP_PER_HOUR,
        LEAGUES_RESERVE_PER_HOUR,
        board_pages_this_hour,
        estimate_board_pages,
    )

    _stamp_box(tmp_path, monkeypatch)
    state_path = tmp_path / "pages.json"
    _ready_state(state_path, leagues=False)
    state = json.loads(state_path.read_text(encoding="utf-8"))
    state["league_counts"] = {"7": 9500, "14": 4}
    state_path.write_text(json.dumps(state), encoding="utf-8")
    tick_log = tmp_path / "page_ticks.jsonl"

    def board_fetch(unit, mode, checked_at):
        return 9500, "", 200, [], "", 38

    assert estimate_board_pages(9500) == 38
    assert MAX_REQUESTS_PER_HOUR == 60
    assert LEAGUES_RESERVE_PER_HOUR == 4
    assert BOARD_PAGE_CAP_PER_HOUR == 56

    code, plan = pace_script.run_tick(
        now=_at(18, 10),
        once=True,
        board_fetch=board_fetch,
        busy_reason="",
        state_path=state_path,
        drop_clock=tmp_path / "drop.jsonl",
        tick_log=tick_log,
    )
    assert code == 0
    assert plan["page_requests"] == 38
    assert plan["prizepicks_calls"] == 38
    assert plan.get("truncated") is not True
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert requests_this_hour(state, _at(18, 10)) == 38
    assert board_pages_this_hour(state, _at(18, 10)) == 38
    assert state["opening_waves"]["NBA"]["tomorrow_rows"] == 0
    assert len(state["board_hour_log"]) == 1
    assert MAX_REQUESTS_PER_HOUR - requests_this_hour(state, _at(18, 10)) >= LEAGUES_RESERVE_PER_HOUR

    # A second 38-page board does not fit in the remaining 18 board pages.
    # Board spacing is 30 minutes, so this check is after that gap and still inside the hour.
    state["last_request_at"] = _at(18, 42).timestamp() - MIN_GAP_SECONDS
    state["last_board_at"] = _at(18, 10).timestamp()
    state["last_leagues_at"] = _at(18, 42).timestamp()
    state["league_counts"] = {"7": 9500, "14": 9500}
    plan = plan_tick(now=_at(18, 42), state=state, units=_units())
    assert plan["action"] == "skip"
    assert plan["reason"] == "page_budget"

    # A smaller ready sport can start when the large board does not fit.
    state["league_counts"] = {"7": 9500, "14": 200}
    state["opening_waves"] = {}
    plan = plan_tick(now=_at(18, 42), state=state, units=_units())
    assert plan["action"] == "board"
    assert plan["unit"] == "EPL"
    assert plan["estimated_pages"] == 1

    spaced = empty_state()
    spaced["last_leagues_ok"] = True
    spaced["last_leagues_at"] = _at(18, 36).timestamp()
    spaced["leagues_gap_s"] = 15 * 60
    spaced["league_counts"] = {"7": 40}
    apply_board(spaced, now=_at(18, 10), unit_key="NBA", mode="opening", row_count=10, request_count=2)
    spaced["last_request_at"] = _at(18, 36).timestamp() - MIN_GAP_SECONDS
    plan = plan_tick(now=_at(18, 36), state=spaced, units=[{"key": "NBA", "league_id": "7", "family": "NBA"}])
    assert plan["reason"] == "board_gap"

    assert MAX_BOARDS_PER_HOUR == 2
    capped = empty_state()
    capped["last_leagues_ok"] = True
    capped["last_leagues_at"] = _at(18, 50).timestamp()
    capped["leagues_gap_s"] = 15 * 60
    capped["league_counts"] = {"7": 40}
    for idx in range(MAX_BOARDS_PER_HOUR):
        apply_board(
            capped,
            now=_at(18, 0) if idx == 0 else _at(18, 20),
            unit_key=f"S{idx}",
            mode="opening",
            row_count=10,
            request_count=2,
        )
    capped["last_leagues_at"] = _at(18, 51).timestamp()
    capped["last_request_at"] = _at(18, 51).timestamp() - MIN_GAP_SECONDS
    capped["last_board_at"] = _at(18, 20).timestamp()
    plan = plan_tick(now=_at(18, 51), state=capped, units=_units())
    assert plan["action"] == "skip"
    assert plan["reason"] == "board_hour_cap"

    budget = empty_state()
    budget["hour_log"] = [_at(18, 0).timestamp()] * MAX_REQUESTS_PER_HOUR
    plan = plan_tick(now=_at(18, 20), state=budget, units=_units())
    assert plan["reason"] == "hourly_cap"


def test_truncated_board_does_not_update_wave(tmp_path, monkeypatch):
    _stamp_box(tmp_path, monkeypatch)
    state_path = tmp_path / "trunc.json"
    _ready_state(state_path, leagues=False)

    def board_fetch(unit, mode, checked_at):
        return 100, "", 200, [], "", 3, True

    code, plan = pace_script.run_tick(
        now=_at(18, 10),
        once=True,
        board_fetch=board_fetch,
        busy_reason="",
        state_path=state_path,
        drop_clock=tmp_path / "drop.jsonl",
        tick_log=tmp_path / "ticks.jsonl",
    )
    assert code == 0
    assert plan["truncated"] is True
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert "NBA" not in (state.get("opening_waves") or {})
    assert state.get("opening_done") in ({}, None)


def test_page_gap_jitter_stays_between_two_and_four_seconds():
    from utils.line_tracker_pace import BOARD_EVAL_TIMEOUT_MS, BOARD_GAP_MIN_SECONDS, BOARD_GAP_SECONDS, PAGE_GAP_MS, page_gap_ms

    rng = random.Random(11)
    gaps = [page_gap_ms(rng) for _ in range(80)]
    assert PAGE_GAP_MS == (2000, 4000)
    assert min(gaps) >= 2000
    assert max(gaps) <= 4000
    assert len(set(gaps)) > 1
    assert BOARD_GAP_SECONDS >= BOARD_GAP_MIN_SECONDS
    assert BOARD_GAP_MIN_SECONDS >= 25 * 60
    assert BOARD_EVAL_TIMEOUT_MS >= 5 * 60 * 1000
    source = Path(__file__).resolve().parents[1] / "utils" / "prizepicks_cdp.py"
    text = source.read_text(encoding="utf-8")
    assert "pageGapMinMs" in text
    assert "sleep(350)" not in text


def test_live_pace_lock_blocks_the_next_tick(tmp_path):
    import os

    lock = tmp_path / "refresh.lock"
    lock.write_text(f"line_tracker_pace | PID {os.getpid()} | 2026-12-14T19:54:00-05:00", encoding="utf-8")
    assert refresh_lock_reason(lock, pid_alive=lambda pid: True)
    assert refresh_lock_reason(lock, pid_alive=lambda pid: False) == ""


def test_tomorrow_matchups_count_cle_sas():
    from utils.line_tracker_pace import tomorrow_matchups

    rows = [
        {"game_date": "2026-12-15", "away_team": "SAS", "home_team": "CLE", "game_id": "1"},
        {"game_date": "2026-12-15", "away_team": "SAS", "home_team": "CLE", "game_id": "1"},
        {"game_date": "2026-12-14", "away_team": "TOR", "home_team": "CHA", "game_id": "2"},
        {"game_date": "2026-12-15", "away_team": "DEN", "home_team": "POR", "game_id": "3"},
    ]
    assert tomorrow_matchups(rows, tomorrow="2026-12-15") == {"DEN@POR": 1, "SAS@CLE": 2}


def test_tiny_probe_refuses_during_cooldown():
    import scripts.pp_tiny_probe as probe

    reason = probe.cooldown_blocks(datetime(2026, 12, 14, 19, 50, tzinfo=ET))
    assert reason.startswith("refused:")
    assert "23:30:04" in reason


def test_leagues_401_and_403_stamp_and_next_tick_makes_no_call(tmp_path, monkeypatch):
    stamp = _stamp_box(tmp_path, monkeypatch)
    for status in (401, 403):
        if stamp.exists():
            stamp.unlink()
        state_path = tmp_path / f"leagues_{status}.json"
        _ready_state(state_path, leagues=True)
        calls = {"n": 0}

        body = ("denied\n" + ("y" * 240))

        def leagues_fetch(status=status, body=body):
            calls["n"] += 1
            return False, {}, f"HTTP {status}", status, body

        code, plan = pace_script.run_tick(
            now=_at(18, 20),
            once=True,
            leagues_fetch=leagues_fetch,
            busy_reason="",
            state_path=state_path,
            drop_clock=tmp_path / "drop.jsonl",
            tick_log=tmp_path / "ticks.jsonl",
        )
        assert code == 1
        assert plan["blocked"] is True
        assert plan["http_status"] == status
        assert plan["body_snippet"] == "denied " + ("y" * 193)
        assert "\n" not in plan["body_snippet"]
        assert len(plan["body_snippet"]) == 200
        logged = json.loads((tmp_path / "ticks.jsonl").read_text(encoding="utf-8").splitlines()[-1])
        assert logged["http_status"] == status
        assert logged["body_snippet"] == plan["body_snippet"]
        assert stamp.is_file()
        assert calls["n"] == 1

        def boom(*_args, **_kwargs):
            raise AssertionError("network call after cooldown")

        code, plan = pace_script.run_tick(
            now=_at(18, 24),
            once=True,
            leagues_fetch=boom,
            board_fetch=boom,
            busy_reason="",
            state_path=state_path,
            drop_clock=tmp_path / "drop.jsonl",
            tick_log=tmp_path / "ticks.jsonl",
        )
        assert code == 0
        assert plan["reason"] == "datadome_cooldown"
        assert plan["prizepicks_calls"] == 0
