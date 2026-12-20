"""Line and Standard/Goblin/Demon movement between fetches. No PrizePicks calls."""
from __future__ import annotations

import sqlite3

import pandas as pd

from scripts import line_history_archive as archive
from scripts.line_history_archive import board_archive_key, diff_snapshots


def _row(
    *,
    player: str = "Jaylen Brown",
    prop: str = "Points",
    pick: str = "Standard",
    line: float = 24.5,
    game_date: str = "2026-12-21",
    fetched_at: str = "2026-12-20T21:00:00-05:00",
    game_id: str = "g1",
    sport: str = "NBA",
) -> dict:
    return {
        "sport": sport,
        "player": player,
        "prop_type": prop,
        "pick_type": pick,
        "line": line,
        "game_date": game_date,
        "pp_game_id": game_id,
        "game_id": game_id,
        "projection_id": f"{player}-{pick}-{line}",
        "fetched_at": fetched_at,
        "start_time": "",
        "team": "BOS",
        "opp_team": "NYK",
    }


def test_board_archive_key_uses_league_id_not_parent_sport():
    assert board_archive_key("245", fallback="NFL") == "NFL1Q"
    assert board_archive_key("80", fallback="NBA") == "NBA2H"
    assert board_archive_key("242", fallback="SOCCER") == "SOCCER1H"
    assert board_archive_key("", fallback="NHL1P") == "NHL1P"


def test_same_pick_line_change_is_moved():
    prev = [_row(line=24.5)]
    curr = [_row(line=25.5, fetched_at="2026-12-20T22:00:00-05:00")]
    events = diff_snapshots(prev, curr)
    assert [e["event"] for e in events] == ["moved"]
    assert events[0]["prev_line"] == 24.5
    assert events[0]["new_line"] == 25.5
    assert events[0]["prev_pick"] == "Standard"
    assert events[0]["new_pick"] == "Standard"


def test_pick_type_change_is_cut_and_keeps_both_lines():
    prev = [_row(pick="Standard", line=24.5)]
    curr = [_row(pick="Goblin", line=22.5, fetched_at="2026-12-20T22:00:00-05:00")]
    events = diff_snapshots(prev, curr)
    assert [e["event"] for e in events] == ["cut"]
    assert events[0]["prev_pick"] == "Standard"
    assert events[0]["new_pick"] == "Goblin"
    assert events[0]["prev_line"] == 24.5
    assert events[0]["new_line"] == 22.5


def test_cut_prefers_same_line_replacement():
    prev = [_row(pick="Standard", line=24.5)]
    curr = [
        _row(pick="Demon", line=28.5, fetched_at="2026-12-20T22:00:00-05:00"),
        _row(pick="Goblin", line=24.5, fetched_at="2026-12-20T22:00:00-05:00"),
    ]
    events = diff_snapshots(prev, curr)
    cuts = [e for e in events if e["event"] == "cut"]
    assert len(cuts) == 1
    assert cuts[0]["new_pick"] == "Goblin"
    assert cuts[0]["new_line"] == 24.5


def _frame(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(rows)


def test_partial_pull_records_move_and_cut_but_not_disappeared(tmp_path, monkeypatch):
    db = tmp_path / "line_history.db"
    monkeypatch.setattr(archive, "ARCHIVE_DB", db)
    first = [
        _row(player=f"P{i}", line=10.5, fetched_at="2026-12-20T21:00:00-05:00")
        for i in range(10)
    ]
    archive.archive_lines(_frame(first), "NBA")
    second = [
        _row(
            player="P0",
            pick="Goblin",
            line=8.5,
            fetched_at="2026-12-20T22:00:00-05:00",
        ),
        _row(player="P1", line=11.5, fetched_at="2026-12-20T22:00:00-05:00"),
        _row(player="P2", line=10.5, fetched_at="2026-12-20T22:00:00-05:00"),
    ]
    counts = archive.archive_lines(_frame(second), "NBA")
    assert counts.get("cut") == 1
    assert counts.get("moved") == 1
    assert "disappeared" not in counts
    with sqlite3.connect(db) as conn:
        partial = conn.execute(
            "SELECT rows, prev_rows FROM line_partial_snapshots WHERE sport='NBA'"
        ).fetchone()
        assert partial == (3, 10)
        gone = conn.execute(
            "SELECT COUNT(*) FROM line_events WHERE event='disappeared'"
        ).fetchone()[0]
        assert gone == 0


def test_next_slate_does_not_disappear_the_previous_slate(tmp_path, monkeypatch):
    db = tmp_path / "line_history.db"
    monkeypatch.setattr(archive, "ARCHIVE_DB", db)
    today = [
        _row(player=f"P{i}", game_date="2026-12-20", fetched_at="2026-12-20T13:00:00-05:00")
        for i in range(8)
    ]
    archive.archive_lines(_frame(today), "NFL")
    tomorrow = [
        _row(
            player=f"Q{i}",
            game_date="2026-12-21",
            fetched_at="2026-12-20T21:00:00-05:00",
        )
        for i in range(6)
    ]
    counts = archive.archive_lines(_frame(tomorrow), "NFL")
    assert counts == {}
    with sqlite3.connect(db) as conn:
        tables = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        if "line_events" in tables:
            n = conn.execute("SELECT COUNT(*) FROM line_events").fetchone()[0]
            assert n == 0
        stored = conn.execute(
            "SELECT COUNT(*) FROM line_history WHERE game_date='2026-12-21'"
        ).fetchone()[0]
        assert stored == 6
        old = conn.execute(
            "SELECT COUNT(*) FROM line_history WHERE game_date='2026-12-20'"
        ).fetchone()[0]
        assert old == 8


def test_later_full_pull_records_move_from_the_partial_fetch(tmp_path, monkeypatch):
    db = tmp_path / "line_history.db"
    monkeypatch.setattr(archive, "ARCHIVE_DB", db)
    first = [
        _row(player=f"P{i}", line=10.5, fetched_at="2026-12-20T21:00:00-05:00")
        for i in range(10)
    ]
    archive.archive_lines(_frame(first), "NBA")
    partial = [
        _row(player="P0", line=12.5, fetched_at="2026-12-20T22:00:00-05:00"),
        _row(player="P1", line=10.5, fetched_at="2026-12-20T22:00:00-05:00"),
    ]
    archive.archive_lines(_frame(partial), "NBA")
    later = [
        _row(player=f"P{i}", line=10.5, fetched_at="2026-12-20T23:00:00-05:00")
        for i in range(10)
    ]
    later[0]["line"] = 12.5
    counts = archive.archive_lines(_frame(later), "NBA")
    assert counts.get("appeared") == 8
    assert "disappeared" not in counts
    with sqlite3.connect(db) as conn:
        moved = conn.execute(
            """
            SELECT prev_line, new_line, fetched_at FROM line_events
            WHERE event='moved' AND player='P0'
            """
        ).fetchall()
        assert moved == [(10.5, 12.5, "2026-12-20T22:00:00-05:00")]
