"""Change-only prop tracker: ladders, game key, reappear, freeze, raw keep."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from proporacle.data.prop_line_tracker import (
    LAST_LINE_LABEL,
    game_key,
    purge_raw_boards,
    record_board,
)


def _row(**kwargs):
    base = {
        "player": "Victor Wembanyama",
        "prop": "Points",
        "pick_type": "Demon",
        "game_date": "2026-12-13",
        "game_id": "204101",
        "home_team": "SAS",
        "away_team": "OKC",
        "start_time": "2026-12-13T20:00:00-05:00",
    }
    base.update(kwargs)
    return base


def test_ladder_rungs_stay_separate(tmp_path: Path):
    first = [
        _row(projection_id="a", line=8.5),
        _row(projection_id="b", line=9.5),
        _row(projection_id="c", line=16.5),
    ]
    record_board(first, "NBA1Q", fetched_at="2026-12-13T18:00:00-05:00", root=tmp_path)
    moved = [
        _row(projection_id="a", line=8.5),
        _row(projection_id="b", line=10.5),
        _row(projection_id="c", line=16.5),
    ]
    result = record_board(moved, "NBA1Q", fetched_at="2026-12-13T18:30:00-05:00", root=tmp_path)
    assert result["events"].get("moved") == 1
    current = pd.read_parquet(tmp_path / "prop_tracker" / "sport=NBA1Q" / "current.parquet")
    assert sorted(current["current_line"].tolist()) == [8.5, 10.5, 16.5]
    assert set(current["original_line"]) == {8.5, 9.5, 16.5}


def test_start_time_change_is_same_game(tmp_path: Path):
    record_board(
        [_row(projection_id="a", line=22.5, pick_type="Standard")],
        "NBA",
        fetched_at="2026-12-13T12:00:00-05:00",
        root=tmp_path,
    )
    later = _row(
        projection_id="a",
        line=22.5,
        pick_type="Standard",
        start_time="2026-12-14T15:00:00-05:00",
        game_date="2026-12-13",
    )
    result = record_board([later], "NBA", fetched_at="2026-12-13T13:00:00-05:00", root=tmp_path)
    assert result["events"].get("appeared", 0) == 0
    current = pd.read_parquet(tmp_path / "prop_tracker" / "sport=NBA" / "current.parquet")
    assert len(current) == 1
    assert current.iloc[0]["start_time"] == "2026-12-14T15:00:00-05:00"
    assert game_key(later) == game_key(_row(projection_id="a", line=22.5, pick_type="Standard"))


def test_reappeared_keeps_original_line(tmp_path: Path):
    record_board(
        [_row(projection_id="a", line=8.5), _row(projection_id="b", line=24.5, pick_type="Standard", prop="Rebounds")],
        "NBA",
        fetched_at="2026-12-13T12:00:00-05:00",
        root=tmp_path,
    )
    record_board(
        [_row(projection_id="b", line=24.5, pick_type="Standard", prop="Rebounds")],
        "NBA",
        fetched_at="2026-12-13T13:00:00-05:00",
        root=tmp_path,
    )
    result = record_board(
        [
            _row(projection_id="a", line=9.5),
            _row(projection_id="b", line=24.5, pick_type="Standard", prop="Rebounds"),
        ],
        "NBA",
        fetched_at="2026-12-13T14:00:00-05:00",
        root=tmp_path,
    )
    assert result["events"].get("reappeared") == 1
    assert result["events"].get("moved") == 1
    current = pd.read_parquet(tmp_path / "prop_tracker" / "sport=NBA" / "current.parquet")
    rung = current[current["projection_id"] == "a"].iloc[0]
    assert rung["original_line"] == 8.5
    assert rung["current_line"] == 9.5
    assert rung["status"] == "active"


def test_freeze_keeps_last_line_seen_before_start(tmp_path: Path):
    record_board(
        [_row(projection_id="a", line=8.5)],
        "NBA",
        fetched_at="2026-12-13T19:00:00-05:00",
        root=tmp_path,
    )
    result = record_board(
        [_row(projection_id="a", line=11.5)],
        "NBA",
        fetched_at="2026-12-13T20:05:00-05:00",
        root=tmp_path,
    )
    assert result["events"].get("frozen") == 1
    assert result["events"].get("moved", 0) == 0
    current = pd.read_parquet(tmp_path / "prop_tracker" / "sport=NBA" / "current.parquet")
    row = current.iloc[0]
    assert row["current_line"] == 8.5
    assert row["last_line_before_start"] == 8.5
    assert row["last_line_before_start_label"] == LAST_LINE_LABEL
    assert row["status"] == "frozen"


def test_partial_board_does_not_mark_disappeared(tmp_path: Path):
    rows = [_row(projection_id=str(i), line=float(i), prop=f"P{i}") for i in range(4)]
    record_board(rows, "NBA", fetched_at="2026-12-13T12:00:00-05:00", root=tmp_path)
    result = record_board(rows[:1], "NBA", fetched_at="2026-12-13T13:00:00-05:00", root=tmp_path)
    assert result["skipped"] == "partial"
    current = pd.read_parquet(tmp_path / "prop_tracker" / "sport=NBA" / "current.parquet")
    assert set(current["status"]) == {"active"}


def test_raw_boards_older_than_seven_days_are_removed(tmp_path: Path):
    record_board([_row(projection_id="a", line=8.5)], "NBA", fetched_at="2026-12-13T12:00:00-05:00", root=tmp_path)
    raw = next((tmp_path / "raw_boards").rglob("board.parquet"))
    old = datetime.now(timezone.utc) - timedelta(days=8)
    stamp = old.timestamp()
    Path(raw).touch()
    import os

    os.utime(raw, (stamp, stamp))
    removed = purge_raw_boards(tmp_path, now=datetime.now(timezone.utc))
    assert removed == 1
    assert not raw.exists()
