"""Pace → Daily freshness reuse (2h default, 1h NBA/CBB at 5AM)."""
from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from utils.pace_daily_reuse import (
    decide_reuse,
    materialize_step1_csv,
    plan_or_materialize,
    ttl_minutes_for,
)

ET = ZoneInfo("America/New_York")


def _write_board(root: Path, sport: str, fetched: datetime, rows: list[dict]) -> Path:
    stamp = fetched.strftime("%Y%m%d%H%M")
    path = root / "raw_boards" / f"sport={sport}" / f"fetched={stamp}" / "board.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_parquet(path, index=False)
    return path


def _rows(slate: str, n: int = 4) -> list[dict]:
    out = []
    for i in range(n):
        out.append(
            {
                "sport": "NBA",
                "player": f"Player {i}",
                "prop": "Points",
                "pick_type": "Goblin",
                "line": 10.5 + i,
                "projection_id": str(1000 + i),
                "game_date": slate,
                "game_id": "1",
                "home_team": "BOS",
                "away_team": "NYK",
                "start_time": f"{slate}T19:00:00.000-05:00",
                "pp_original_line": None,
                "game_key": f"NBA|{slate}|id:1",
            }
        )
    return out


def test_ttl_priority_only_at_5am():
    assert ttl_minutes_for("NBA", window="5AM") == 60
    assert ttl_minutes_for("CBB", window="5AM") == 60
    assert ttl_minutes_for("NHL", window="5AM") == 120
    assert ttl_minutes_for("NBA", window="9PM") == 120
    assert ttl_minutes_for("NBA", window="") == 120


def test_reuse_inside_two_hour_window(tmp_path: Path):
    now = datetime(2026, 12, 16, 5, 0, tzinfo=ET)
    fetched = now - timedelta(minutes=90)
    _write_board(tmp_path, "NHL", fetched, _rows("2026-12-16"))
    d = decide_reuse("NHL", "2026-12-16", window="5AM", now=now, root=tmp_path)
    assert d.action == "reuse"
    assert d.ttl_minutes == 120
    assert d.reason == "fresh_pace_board"


def test_fetch_when_older_than_two_hours(tmp_path: Path):
    now = datetime(2026, 12, 16, 5, 0, tzinfo=ET)
    fetched = now - timedelta(minutes=121)
    _write_board(tmp_path, "NHL", fetched, _rows("2026-12-16"))
    d = decide_reuse("NHL", "2026-12-16", window="5AM", now=now, root=tmp_path)
    assert d.action == "fetch"
    assert d.reason == "stale_ttl"


def test_nba_at_5am_requires_one_hour(tmp_path: Path):
    now = datetime(2026, 12, 16, 5, 0, tzinfo=ET)
    # 90 min old — OK under 2h, but NBA@5AM needs <=60
    fetched = now - timedelta(minutes=90)
    _write_board(tmp_path, "NBA", fetched, _rows("2026-12-16"))
    d = decide_reuse("NBA", "2026-12-16", window="5AM", now=now, root=tmp_path)
    assert d.action == "fetch"
    assert d.ttl_minutes == 60
    assert d.reason == "stale_ttl"

    fresh = now - timedelta(minutes=45)
    _write_board(tmp_path, "NBA", fresh, _rows("2026-12-16"))
    ok = decide_reuse("NBA", "2026-12-16", window="5AM", now=now, root=tmp_path)
    assert ok.action == "reuse"
    assert ok.ttl_minutes == 60


def test_cbb_at_5am_one_hour(tmp_path: Path):
    now = datetime(2026, 12, 16, 5, 0, tzinfo=ET)
    fetched = now - timedelta(minutes=61)
    rows = _rows("2026-12-16")
    for r in rows:
        r["sport"] = "CBB"
    _write_board(tmp_path, "CBB", fetched, rows)
    d = decide_reuse("CBB", "2026-12-16", window="5AM", now=now, root=tmp_path)
    assert d.action == "fetch"
    assert d.ttl_minutes == 60


def test_missing_board_fetches(tmp_path: Path):
    now = datetime(2026, 12, 16, 5, 0, tzinfo=ET)
    d = decide_reuse("NBA", "2026-12-16", window="5AM", now=now, root=tmp_path)
    assert d.action == "fetch"
    assert d.reason == "missing_board"


def test_slate_date_mismatch_fetches(tmp_path: Path):
    now = datetime(2026, 12, 16, 5, 0, tzinfo=ET)
    fetched = now - timedelta(minutes=20)
    _write_board(tmp_path, "NBA", fetched, _rows("2026-12-15"))
    d = decide_reuse("NBA", "2026-12-16", window="5AM", now=now, root=tmp_path)
    assert d.action == "fetch"
    assert d.reason == "slate_date_mismatch"


def test_dry_run_does_not_write(tmp_path: Path):
    now = datetime(2026, 12, 16, 9, 0, tzinfo=ET)
    fetched = now - timedelta(minutes=30)
    board = _write_board(tmp_path, "NBA", fetched, _rows("2026-12-16"))
    dest = tmp_path / "out" / "step1.csv"
    payload = plan_or_materialize(
        "NBA",
        "2026-12-16",
        window="9PM",
        dest=dest,
        dry_run=True,
        now=now,
        root=tmp_path,
    )
    assert payload["action"] == "reuse"
    assert payload["dry_run"] is True
    assert not dest.exists()
    n = materialize_step1_csv(board, dest, sport="NBA", slate_date="2026-12-16", fetched_at=payload["fetched_at"])
    assert n == 4
    assert dest.is_file()
    text = dest.read_text(encoding="utf-8")
    assert "pace_reuse" in text
    assert "Player 0" in text
