"""Offline tests for observe-only ESPN slate radar (no PrizePicks, no refetch)."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from utils.espn_slate_radar import (
    SOCCER_PROBE_LEAGUES,
    HttpBudget,
    classify_status,
    fetch_espn_scoreboard,
    load_pp_board_summary,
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


def test_cbb_wcbb_scoreboard_requests_full_d1_group():
    """Featured scoreboard undercounts; radar must ask for D1 groups=50."""
    calls: list[str] = []

    def getter(url: str) -> dict:
        calls.append(url)
        return _espn_payload(1)

    fetch_espn_scoreboard(
        "basketball/mens-college-basketball",
        "2026-12-18",
        sport="CBB",
        budget=HttpBudget(max_per_sport=1),
        http_get=getter,
    )
    fetch_espn_scoreboard(
        "basketball/womens-college-basketball",
        "2026-12-18",
        sport="WCBB",
        budget=HttpBudget(max_per_sport=1),
        http_get=getter,
    )
    fetch_espn_scoreboard(
        "football/college-football",
        "2026-12-18",
        sport="CFB",
        budget=HttpBudget(max_per_sport=1),
        http_get=getter,
    )
    assert "groups=50" in calls[0]
    assert "groups=50" in calls[1]
    assert "groups=50" not in calls[2]


def test_parse_espn_games_counts_and_first_tip():
    n, first, games = parse_espn_games(_espn_payload(3))
    assert n == 3
    assert first is not None
    assert len(games) == 3


def test_classify_espn_present_empty_board_is_failed_not_off_slate():
    """Official rule: ESPN games + empty board => failed (not no_slate)."""
    assert classify_status(espn_games=8, pp_games=0, board_present=False)[0] == "failed"
    assert classify_status(espn_games=1, pp_games=0, board_present=True)[0] == "failed"
    assert classify_status(espn_games=0, pp_games=0, board_present=False)[0] == "off_slate"
    assert (
        classify_status(
            espn_games=0,
            pp_games=0,
            board_present=True,
            pp_games_other_dates=26,
        )[0]
        == "off_slate"
    )
    assert "other_dates" in classify_status(
        espn_games=0,
        pp_games=0,
        board_present=True,
        pp_games_other_dates=26,
    )[1]
    assert classify_status(espn_games=11, pp_games=9, board_present=True)[0] == "partial"
    assert classify_status(espn_games=5, pp_games=5, board_present=True)[0] == "complete"
    assert (
        classify_status(
            espn_games=13,
            pp_games=0,
            board_present=False,
            pp_games_other_dates=13,
        )[0]
        == "not_posted_yet"
    )


def test_cfb_day_ahead_board_under_d_is_off_slate_not_partial(tmp_path: Path):
    """CFB file under outputs/D with only D+1 tips must not look like a mismatch."""
    out = tmp_path / "outputs" / "2026-12-17" / "cfb"
    out.mkdir(parents=True)
    (out / "step1_cfb.csv").write_text(
        "pp_game_id,team,opp_team,game_date,start_time\n"
        "1,ALA,OSU,,2026-12-18T17:00:00Z\n"
        "1,ALA,OSU,,2026-12-18T17:00:00Z\n"
        "2,UGA,TEX,,2026-12-19T20:00:00Z\n",
        encoding="utf-8",
    )
    summary = load_pp_board_summary(tmp_path, "2026-12-17", "CFB")
    assert summary["pp_board_rows"] == 3
    assert summary["pp_board_games_found"] == 0
    assert summary["pp_board_games_other_dates"] >= 1
    assert summary["board_present"] is False  # no tips on the requested slate day

    def getter(url: str) -> dict:
        return _espn_payload(0)

    payload = run_radar(
        root=tmp_path,
        slate="2026-12-17",
        sports=["CFB"],
        http_get=getter,
    )
    cfb = payload["sports"][0]
    assert cfb["status"] == "off_slate"
    assert "other_dates" in cfb["mismatch_flag"]


def test_cfb_radar_counts_slate_tips_from_prior_folder(tmp_path: Path):
    """Day-ahead CFB under outputs/D-1 still counts for slate D by start_time."""
    out = tmp_path / "outputs" / "2026-12-17" / "cfb"
    out.mkdir(parents=True)
    (out / "step1_cfb.csv").write_text(
        "pp_game_id,team,pp_opp_team,start_time\n"
        "1,FAU,CONN,2026-12-18T11:00:00.000-05:00\n"
        "1,CONN,FAU,2026-12-18T11:00:00.000-05:00\n"
        "2,ALA,CIN,2026-12-18T14:30:00.000-05:00\n"
        "3,BYU,IND,2026-12-18T20:00:00.000-05:00\n"
        "9,TEX,OSU,2026-12-19T12:00:00.000-05:00\n",
        encoding="utf-8",
    )
    summary = load_pp_board_summary(tmp_path, "2026-12-18", "CFB")
    assert summary["pp_board_games_found"] == 3
    assert summary["board_present"] is True
    assert "2026-12-17" in str(summary["pp_board_path"])

    def getter(url: str) -> dict:
        return _espn_payload(3)

    payload = run_radar(
        root=tmp_path,
        slate="2026-12-18",
        sports=["CFB"],
        http_get=getter,
    )
    cfb = payload["sports"][0]
    assert cfb["status"] == "complete"
    assert cfb["espn_games_expected"] == 3
    assert cfb["pp_board_games_found"] == 3


def test_run_radar_mocked_no_refetch_and_one_call_each(tmp_path: Path):
    out = tmp_path / "outputs" / "2026-12-18" / "nba"
    out.mkdir(parents=True)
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
    assert nba["status"] == "failed"

    path = write_radar_report(payload, root=tmp_path)
    assert path.is_file()
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["observe_only"] is True
    assert saved["prizepicks_calls"] == 0
    assert "failed" in str(saved.get("empty_vs_blocked_rule") or "")


def test_soccer_probes_multiple_leagues_under_one_row(tmp_path: Path):
    calls: list[str] = []

    def getter(url: str) -> dict:
        calls.append(url)
        if "eng.league_cup" in url:
            return _espn_payload(1)
        if "ksa.1" in url:
            return _espn_payload(2)
        return _espn_payload(0)

    payload = run_radar(
        root=tmp_path,
        slate="2026-12-17",
        sports=["SOCCER"],
        http_get=getter,
    )
    assert payload["prizepicks_calls"] == 0
    assert len(calls) == len(SOCCER_PROBE_LEAGUES)
    assert payload["espn_http_calls_by_sport"]["SOCCER"] == len(SOCCER_PROBE_LEAGUES)
    soccer = payload["sports"][0]
    assert soccer["sport"] == "SOCCER"
    assert soccer["espn_games_expected"] == 3
    assert "eng.league_cup" in soccer["espn_leagues_with_games"]
    assert "ksa.1" in soccer["espn_leagues_with_games"]
    assert soccer["status"] == "failed"  # ESPN games, no local board


def test_soccer_radar_ignores_yesterday_board_file(tmp_path: Path):
    """Soccer is same-day. Yesterday's step1 must not supply today's row count."""
    prior = tmp_path / "outputs" / "2026-12-22" / "soccer"
    prior.mkdir(parents=True)
    (prior / "step1_soccer_props.csv").write_text(
        "pp_game_id,team,opp_team,start_time\n"
        "9,AAA,BBB,2026-12-22T20:00:00Z\n"
        "9,AAA,BBB,2026-12-22T20:00:00Z\n",
        encoding="utf-8",
    )
    today = tmp_path / "outputs" / "2026-12-23" / "soccer"
    today.mkdir(parents=True)
    (today / "step1_soccer_props.csv").write_text(
        "pp_game_id,team,opp_team,start_time\n",
        encoding="utf-8",
    )
    summary = load_pp_board_summary(tmp_path, "2026-12-23", "SOCCER")
    assert summary["pp_board_rows"] == 0
    assert summary["pp_board_games_found"] == 0
    assert "2026-12-22" not in summary["pp_other_dates"]
    scanned = " ".join(summary["pp_board_paths_scanned"])
    assert "2026-12-22" not in scanned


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
