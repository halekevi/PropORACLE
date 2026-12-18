"""Offline tests for observe-only ESPN slate radar (no PrizePicks, no refetch)."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from utils.espn_slate_radar import (
    HttpBudget,
    classify_status,
    fetch_espn_scoreboard,
    parse_espn_games,
    run_radar,
    write_radar_report,
)


def _espn_payload(n: int) -> dict:
    events = []
    for i in range(n):
        events.append(
            {
                "name": f"Team{i}A at Team{i}B",
                "date": f"2026-12-18T00:{i:02d}:00Z",
                "competitions": [{"date": f"2026-12-18T00:{i:02d}:00Z"}],
            }
        )
    return {"events": events}


def test_http_budget_enforces_one_call_per_sport():
    budget = HttpBudget(max_per_sport=1)
    calls: list[str] = []

    def getter(url: str) -> dict:
        calls.append(url)
        return _espn_payload(2)

    fetch_espn_scoreboard(
        "basketball/nba",
        "2026-12-18",
        sport="NBA",
        budget=budget,
        http_get=getter,
    )
    with pytest.raises(RuntimeError, match="espn_call_budget_exceeded:NBA"):
        fetch_espn_scoreboard(
            "basketball/nba",
            "2026-12-18",
            sport="NBA",
            budget=budget,
            http_get=getter,
        )
    assert len(calls) == 1
    assert budget.total_calls() == 1


def test_parse_espn_games_counts_and_first_tip():
    n, first, games = parse_espn_games(_espn_payload(3))
    assert n == 3
    assert first is not None
    assert len(games) == 3


def test_classify_mismatch_flags():
    assert classify_status(espn_games=11, pp_games=9, board_present=True)[0] == "partial"
    assert "partial_or_skipped" in classify_status(espn_games=11, pp_games=9, board_present=True)[1]
    assert classify_status(espn_games=5, pp_games=5, board_present=True)[0] == "complete"
    assert classify_status(espn_games=4, pp_games=0, board_present=False)[0] == "missing_on_board"
    assert classify_status(espn_games=0, pp_games=0, board_present=False)[0] == "off_slate"


def test_run_radar_mocked_no_refetch_and_one_call_each(tmp_path: Path):
    # Local empty boards → missing_on_board when ESPN has games.
    out = tmp_path / "outputs" / "2026-12-18" / "nba"
    out.mkdir(parents=True)
    # Tiny empty-ish board file (header only).
    (out / "step1_pp_props_today.csv").write_text(
        "pp_game_id,team,opp_team,game_date\n", encoding="utf-8"
    )

    calls: list[str] = []

    def getter(url: str) -> dict:
        calls.append(url)
        if "nba" in url:
            return _espn_payload(2)
        return _espn_payload(0)

    payload = run_radar(
        root=tmp_path,
        slate="2026-12-18",
        sports=["NBA", "NHL"],
        http_get=getter,
    )
    assert payload["prizepicks_calls"] == 0
    assert payload["espn_http_calls_total"] == 2
    assert payload["espn_http_calls_by_sport"] == {"NBA": 1, "NHL": 1}
    assert len(calls) == 2
    nba = next(r for r in payload["sports"] if r["sport"] == "NBA")
    assert nba["espn_games_expected"] == 2
    assert nba["status"] == "missing_on_board"

    path = write_radar_report(payload, root=tmp_path)
    assert path.is_file()
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["observe_only"] is True
    assert saved["prizepicks_calls"] == 0


def test_duplicate_sport_in_list_deduped_to_one_call(tmp_path: Path):
    """Duplicate sport keys are collapsed — still ≤1 ESPN call per sport."""
    calls: list[str] = []

    def getter(url: str) -> dict:
        calls.append(url)
        return _espn_payload(1)

    payload = run_radar(
        root=tmp_path,
        slate="2026-12-18",
        sports=["NBA", "NBA"],
        http_get=getter,
    )
    assert len(calls) == 1
    assert len(payload["sports"]) == 1
    assert payload["espn_http_calls_by_sport"] == {"NBA": 1}
