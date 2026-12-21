"""Pregame archive columns carried into graded output."""
from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from utils.graded_archive_cols import (  # noqa: E402
    ARCHIVE_COLS,
    add_archive_columns,
    archive_fill_report,
    archive_values_for_api,
)


def _nba_row(**extra):
    row = {
        "player": "Jalen Brunson",
        "team": "NY",
        "prop_type": "Points",
        "pick_type": "Standard",
        "line": 27.5,
        "Standard Line": 27.5,
        "Season Hit%": 62.0,
        "Intel Season Avg": 28.1,
        "Season GP": 24,
        "CV%": 22.0,
        "Intel L5 Avg": 30.2,
        "Intel L10 Avg": 29.0,
        "Projection": 28.4,
        "team_star_out": 0,
        "key_facilitator_out": 1,
        "H2H Games": 3,
        "H2H Avg": 31.0,
        "H2H Over%": 66.7,
        "edge": 9.9,
        "margin": 4.5,
    }
    for i, v in enumerate([30, 25, 33, 28, 35, 22, 27, 31, 29, 30], start=1):
        row[f"G{i}"] = v
    row.update(extra)
    return row


def test_aliases_and_tape_fill_without_db():
    df = pd.DataFrame([_nba_row()])
    out = add_archive_columns(df, sport="NBA", date_str="2026-12-20", use_db=False)
    for c in ARCHIVE_COLS:
        assert c in out.columns
    r = out.iloc[0]
    assert r["standard_line"] == 27.5
    assert r["season_hit_rate"] == 62.0
    assert r["season_avg"] == 28.1
    assert r["season_games"] == 24
    assert r["cv_pct"] == 22.0
    assert r["l5_avg"] == 30.2
    assert r["l10_avg"] == 29.0
    assert r["projection"] == 28.4
    assert r["facilitator_out"] == 1
    assert r["h2h_n"] == 3 and r["h2h_hr"] == 66.7
    assert r["l10_median"] == 29.5
    assert r["l10_std"] == pytest.approx(np.std([30, 25, 33, 28, 35, 22, 27, 31, 29, 30], ddof=1))
    # Outcome fields are untouched and never copied into archive columns.
    assert r["edge"] == 9.9 and r["margin"] == 4.5


def test_existing_canonical_value_wins_over_alias():
    df = pd.DataFrame([_nba_row(season_avg=10.0)])
    out = add_archive_columns(df, sport="NBA", date_str="2026-12-20", use_db=False)
    assert out.iloc[0]["season_avg"] == 10.0


def test_game_lines_and_line_history_join(tmp_path):
    (tmp_path / "data" / "cache").mkdir(parents=True)
    con = sqlite3.connect(tmp_path / "data" / "cache" / "game_lines.db")
    con.execute("CREATE TABLE game_lines (sport TEXT, game_date TEXT, home_team TEXT, away_team TEXT, spread REAL, total REAL)")
    con.execute("INSERT INTO game_lines VALUES ('NBA','2026-12-20','NYK','BOS',-4.0,220.0)")
    con.commit()
    con.close()
    con = sqlite3.connect(tmp_path / "data" / "line_history.db")
    con.execute(
        "CREATE TABLE line_history (sport TEXT, game_date TEXT, player TEXT, prop_type TEXT, "
        "pick_type TEXT, line REAL, fetched_at TEXT, start_time TEXT)"
    )
    rows = [
        ("NBA", "2026-12-20", "Jalen Brunson", "Points", "Standard", 26.5, "2026-12-20T08:00:00-05:00", "2026-12-20T19:30:00-05:00"),
        ("NBA", "2026-12-20", "Jalen Brunson", "Points", "Standard", 27.5, "2026-12-20T17:00:00-05:00", "2026-12-20T19:30:00-05:00"),
        ("NBA", "2026-12-20", "Jalen Brunson", "Points", "Standard", 29.5, "2026-12-20T20:00:00-05:00", "2026-12-20T19:30:00-05:00"),
    ]
    con.executemany("INSERT INTO line_history VALUES (?,?,?,?,?,?,?,?)", rows)
    con.commit()
    con.close()

    df = pd.DataFrame([_nba_row()])
    out = add_archive_columns(df, sport="NBA", date_str="2026-12-20", repo_root=tmp_path)
    r = out.iloc[0]
    assert r["home_away"] == "HOME"
    assert r["game_total"] == 220.0
    assert r["spread"] == -4.0
    assert r["implied_team_total"] == pytest.approx(112.0)
    assert r["open_line"] == 26.5
    # The 20:00 fetch is after tip and must not count as pregame.
    assert r["last_pregame_line"] == 27.5


def test_goblin_takes_board_standard_line():
    std = _nba_row()
    std.pop("Standard Line")
    gob = _nba_row(pick_type="Goblin", line=22.5)
    gob.pop("Standard Line")
    out = add_archive_columns(pd.DataFrame([std, gob]), sport="NBA", date_str="2026-12-20", use_db=False)
    assert list(out["standard_line"]) == [27.5, 27.5]


def test_api_values_and_fill_report():
    df = add_archive_columns(pd.DataFrame([_nba_row()]), sport="NBA", date_str="2026-12-20", use_db=False)
    api = archive_values_for_api(df.iloc[0].to_dict())
    assert set(api) == set(ARCHIVE_COLS)
    assert api["standard_line"] == 27.5
    assert api["min_l3"] == ""
    rep = archive_fill_report(df)
    assert rep["standard_line"] == 100.0 and rep["min_l3"] == 0.0
