"""Shared Step 1 fetch: fixture parse, dry-run, and no live PrizePicks calls."""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.pp_boards import board_for_league_id, enabled_boards
from utils.pp_fetch import Fetch403, dry_run_plan, fetch_projections
from utils.pp_leagues import board_for_name, period_and_family, sport_for


FIXTURE = Path(__file__).resolve().parent / "fixtures" / "pp_projections_page.json"


class _FakeResponse:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class _FakeSession:
    def __init__(self, payload, status=200):
        self.payload = payload
        self.status = status
        self.calls = []

    def get(self, url, timeout=None):
        self.calls.append((url, timeout))
        return _FakeResponse(self.payload, self.status)

    def close(self):
        return None


def test_board_config_keeps_period_boards_separate():
    assert board_for_league_id("9").board == "NFL"
    assert board_for_league_id("245").board == "NFL1Q"
    assert board_for_league_id("245").output_folder == "nfl1q"
    assert board_for_league_id("192").output_folder == "nba1q"
    assert board_for_league_id("163").enabled is False
    assert board_for_league_id("35").output_folder == "nfl1h"
    assert board_for_league_id("227").output_folder == "nhl1p"
    assert board_for_league_id("184").output_folder == "cfb1h"
    assert board_for_league_id("44").enabled is True
    assert all(row.board != "NFLSZN" for row in enabled_boards())


def test_restored_pp_leagues_names():
    assert sport_for("82") == "SOCCER"
    assert period_and_family("NBA1Q") == ("1Q", "NBA")
    assert board_for_name("NFL1H").sport == "NFL1H"


def test_fixture_fetch_uses_short_timeout(monkeypatch):
    payload = json.loads(FIXTURE.read_text(encoding="utf-8"))
    session = _FakeSession(payload)
    monkeypatch.setattr("utils.pp_fetch.shared_session", lambda: session)
    monkeypatch.setattr("utils.pp_fetch._assert_fetch_allowed", lambda: None)
    data, included = fetch_projections("7", include_in_game=False, prefer_partner=False)
    assert len(data) == 1
    assert included[0]["id"] == "p1"
    assert session.calls
    assert all(timeout == 12.0 for _url, timeout in session.calls)
    assert all("in_game=false" in url for url, _timeout in session.calls)


def test_403_does_not_retry_or_cdp(monkeypatch):
    session = _FakeSession({}, status=403)
    stamped = {"n": 0}
    monkeypatch.setattr("utils.pp_fetch.shared_session", lambda: session)
    monkeypatch.setattr("utils.pp_fetch._assert_fetch_allowed", lambda: None)
    monkeypatch.setattr("utils.pp_fetch._stamp_403", lambda: stamped.__setitem__("n", stamped["n"] + 1))
    try:
        fetch_projections("7", include_in_game=False, prefer_partner=False)
    except Fetch403:
        pass
    else:
        raise AssertionError("403 must abort")
    assert stamped["n"] == 1
    assert len(session.calls) == 1


def test_timeout_queues_and_defers_cdp(monkeypatch):
    from utils.pp_fetch import FetchTimeout, fetch_boards_http_then_cdp

    monkeypatch.setenv("PROPORACLE_PP_DEFER_CDP", "1")
    monkeypatch.setattr(
        "utils.pp_fetch.fetch_projections",
        lambda *a, **k: (_ for _ in ()).throw(FetchTimeout("slow")),
    )
    monkeypatch.setattr("utils.pp_fetch.board_gap", lambda: 0)
    monkeypatch.setattr("utils.pp_fetch.note_board_result", lambda *a, **k: "TIMEOUT")
    try:
        fetch_boards_http_then_cdp([("9", "NFL"), ("245", "NFL1Q")], include_in_game=False)
    except FetchTimeout as exc:
        assert "deferred CDP" in str(exc)
    else:
        raise AssertionError("timeout must stay queued while CDP is deferred")


def test_403_board_batch_does_not_queue_cdp(monkeypatch):
    from utils.pp_fetch import Fetch403, fetch_boards_http_then_cdp

    calls = {"cdp": 0}
    monkeypatch.delenv("PROPORACLE_PP_DEFER_CDP", raising=False)
    monkeypatch.setattr(
        "utils.pp_fetch.fetch_projections",
        lambda *a, **k: (_ for _ in ()).throw(Fetch403("no")),
    )
    monkeypatch.setattr("utils.pp_fetch.note_board_result", lambda *a, **k: "403")
    monkeypatch.setattr(
        "utils.pp_fetch.cdp_fetch_projections",
        lambda *a, **k: calls.__setitem__("cdp", calls["cdp"] + 1) or ([], []),
    )
    try:
        fetch_boards_http_then_cdp([("15", "CFB")], include_in_game=True)
    except Fetch403:
        pass
    else:
        raise AssertionError("403 must abort")
    assert calls["cdp"] == 0


def test_dry_run_prints_plan_without_http(capsys):
    plan = dry_run_plan(slate_date="2026-12-20")
    out = capsys.readouterr().out
    assert "DRY-RUN" in out
    assert "NFLSZN" in out
    assert plan[0]["board"] == "NFL"
    assert "in_game=skip" in out
