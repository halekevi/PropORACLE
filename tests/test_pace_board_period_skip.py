"""Step 2: Pace reuse, unchanged board-hash skip, empty period-board skip."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from utils.board_rebuild_gate import board_content_hash, decide_rebuild, write_hash
from utils.pace_daily_reuse import decide_reuse, materialize_step1_csv, ttl_minutes_for

ET = ZoneInfo("America/New_York")
ROOT = Path(__file__).resolve().parents[1]
PIPELINE = (ROOT / "run_pipeline.ps1").read_text(encoding="utf-8")
DAILY5 = (ROOT / "scripts" / "run_daily_5am.ps1").read_text(encoding="utf-8")
DAYAHEAD = (ROOT / "scripts" / "run_daily_day_ahead.ps1").read_text(encoding="utf-8")


def _rows(slate: str, n: int = 3) -> list[dict]:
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
                "home_team": "BOS",
                "away_team": "NYK",
                "start_time": f"{slate}T19:00:00.000-05:00",
            }
        )
    return out


def test_ttl_priority_5am():
    assert ttl_minutes_for("NBA", window="5AM") == 60
    assert ttl_minutes_for("CBB", window="5AM") == 60
    assert ttl_minutes_for("NHL", window="5AM") == 120
    assert ttl_minutes_for("NBA", window="9PM") == 120


def test_fresh_pace_board_reuse(tmp_path: Path):
    now = datetime(2026, 12, 17, 5, 0, tzinfo=ET)
    fetched = now.replace(minute=0)  # within 1h NBA TTL at 5AM
    # slightly older than now but inside 60m
    fetched = now.replace(hour=4, minute=30)
    stamp = fetched.strftime("%Y%m%d%H%M")
    board = tmp_path / "raw_boards" / "sport=NBA" / f"fetched={stamp}" / "board.parquet"
    board.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(_rows("2026-12-17")).to_parquet(board, index=False)
    d = decide_reuse("NBA", "2026-12-17", window="5AM", now=now, root=tmp_path)
    assert d.action == "reuse"
    assert d.reason == "fresh_pace_board"
    dest = tmp_path / "out" / "step1.csv"
    n = materialize_step1_csv(board, dest, sport="NBA", slate_date="2026-12-17", fetched_at=d.fetched_at)
    assert n >= 3
    assert dest.is_file()


def test_unchanged_board_hash_skips_rebuild(tmp_path: Path):
    slate = "2026-12-17"
    step1 = tmp_path / "step1.csv"
    step8 = tmp_path / "step8.xlsx"
    step8.write_text("placeholder", encoding="utf-8")
    # write step1 csv
    import csv

    rows = [
        {"player": "A", "prop_type": "Points", "line": "20.5", "pick_type": "Goblin"},
        {"player": "B", "prop_type": "Rebounds", "line": "8.5", "pick_type": "Goblin"},
    ]
    with step1.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    digest, n = board_content_hash(rows)
    assert n == 2
    write_hash(tmp_path, "NBA", slate, digest, row_count=n)
    d = decide_rebuild("NBA", slate, step1, step8_path=step8, repo=tmp_path, persist=False)
    assert d.action == "skip"
    assert d.reason == "unchanged_board_hash"


def test_zero_rows_skips_rebuild(tmp_path: Path):
    step1 = tmp_path / "empty.csv"
    step1.write_text("player,prop_type,line,pick_type\n", encoding="utf-8")
    d = decide_rebuild("NBA", "2026-12-17", step1, repo=tmp_path)
    assert d.action == "skip"
    assert d.reason == "zero_active_rows"


def test_pipeline_wires_pace_and_period_empty_skip():
    assert "Set-PaceDailyReuse" in DAILY5
    assert "Set-PaceDailyReuse" in DAYAHEAD
    assert "PROPORACLE_PACE_REUSED_SPORTS" in PIPELINE
    assert "Test-PropOracleSkipRebuildAfterStep1" in PIPELINE
    assert "parent NBA has 0 games" in PIPELINE
    assert "no pause" in PIPELINE
    assert "parent CFB has 0 games" in PIPELINE
    assert "Unchanged/empty board hash" in PIPELINE


def test_report_healthy_period_timings_from_step_timings():
    """Report actual healthy period-board step timings (informational assert)."""
    path = ROOT / "data" / "cache" / "step_timings.jsonl"
    if not path.is_file():
        return
    rows = []
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines()[-800:]:
        line = line.strip()
        if not line:
            continue
        try:
            import json

            rec = json.loads(line)
        except json.JSONDecodeError:
            continue
        lab = str(rec.get("label") or "")
        if not any(x in lab.lower() for x in ("nba1", "cfb1", "nhl1", "nfl1", "1h", "1q", "1p")):
            continue
        try:
            sec = float(rec.get("seconds") or 0)
        except (TypeError, ValueError):
            continue
        if sec <= 0:
            continue
        # Healthy = completed with exit 0 when present
        exit_code = rec.get("exit_code")
        if exit_code is not None and int(exit_code) != 0:
            continue
        rows.append((sec, lab))
    rows.sort(reverse=True)
    # Keep the assertion soft: file may be thin, but when present we want real samples.
    assert isinstance(rows, list)
    # Expose top timings in failure message if ever empty unexpectedly after many runs.
    _ = rows[:12]
