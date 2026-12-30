"""Soccer slate must not fall back to tomorrow's props under today's grade date."""

from __future__ import annotations

import pandas as pd
from scripts.soccer_grader_advanced import (
    filter_soccer_slate_by_date,
    load_soccer_grade_slate,
    normalize_soccer_slate_columns,
)


def test_filter_soccer_slate_empty_when_all_rows_are_other_day():
    slate = normalize_soccer_slate_columns(
        pd.DataFrame(
            {
                "Player": ["A", "B"],
                "Prop": ["Shots", "Shots"],
                "Line": [1.5, 2.5],
                "Game Time": ["07/14 3:00 PM", "07/14 3:00 PM"],
            }
        )
    )
    out = filter_soccer_slate_by_date(slate, "2026-07-13")
    assert out.empty


def test_filter_soccer_slate_keeps_matching_day():
    slate = normalize_soccer_slate_columns(
        pd.DataFrame(
            {
                "Player": ["A", "B"],
                "Prop": ["Shots", "Shots"],
                "Line": [1.5, 2.5],
                "Game Time": ["07/14 3:00 PM", "07/13 8:00 PM"],
            }
        )
    )
    out = filter_soccer_slate_by_date(slate, "2026-07-14")
    assert len(out) == 1
    assert str(out.iloc[0]["player"]) == "A"


def _write_slate(path, player, kickoff):
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"Player": [player], "Prop": ["Shots"], "Line": [1.5], "Game Time": [kickoff]}).to_excel(
        path, sheet_name="ALL", index=False
    )


def test_same_day_soccer_wins_when_dated_file_has_rolled_forward(tmp_path):
    folder = tmp_path / "2026-12-10"
    dated = folder / "step8_soccer_direction_clean_2026-12-10.xlsx"
    _write_slate(dated, "Tomorrow", "12/11 7:30 AM")
    _write_slate(folder / "soccer/step8_soccer_direction_clean.xlsx", "Today", "12/10 3:00 PM")
    _write_slate(tmp_path / "2026-12-09/soccer/step8_soccer_direction_clean.xlsx", "Earlier", "12/10 3:00 PM")
    assert load_soccer_grade_slate(dated, folder.name, folder)["player"].tolist() == ["Today"]
    _write_slate(dated, "Preferred", "12/10 3:00 PM")
    assert load_soccer_grade_slate(dated, folder.name, folder)["player"].tolist() == ["Preferred"]


def test_day_ahead_soccer_must_have_matching_eastern_kickoff(tmp_path):
    folder = tmp_path / "2027-01-01"
    dated = folder / "step8_soccer_direction_clean_2027-01-01.xlsx"
    _write_slate(dated, "Tomorrow", "01/02 7:30 AM")
    prior = tmp_path / "2026-12-31/soccer/step8_soccer_direction_clean.xlsx"
    _write_slate(prior, "Yesterday", "2027-01-01T02:00:00Z")
    assert load_soccer_grade_slate(dated, folder.name, folder).empty
    _write_slate(prior, "Unknown", "3:00 PM")
    assert load_soccer_grade_slate(dated, folder.name, folder).empty
    _write_slate(prior, "Early", "01/01 3:00 AM")
    assert load_soccer_grade_slate(dated, folder.name, folder)["player"].tolist() == ["Early"]
