"""Unit tests for assert_active_sports_fresh gate."""
from __future__ import annotations

import json
from pathlib import Path

from scripts.assert_active_sports_fresh import (
    assert_active_sports_fresh,
    classify_sport,
    in_season_candidates,
    resolve_expected,
)


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def _write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("player_name\n", encoding="utf-8")
        return
    cols = list(rows[0].keys())
    lines = [",".join(cols)]
    for r in rows:
        lines.append(",".join(str(r.get(c, "")) for c in cols))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_in_season_summer_2026_aug():
    c = in_season_candidates("2026-08-22")
    assert "mlb" in c and "soccer" in c and "tennis" in c and "wnba" in c
    assert "nba" not in c and "nhl" not in c


def test_classify_fresh_vs_pending_stale():
    today = "2026-08-22"
    slate = {
        "date": today,
        "generated_at": "2026-08-22 17:00:00 UTC",
        "sports": {
            "mlb": [{"game_date": today, "player": "A"}],
            "soccer": [],
        },
    }
    badge, _ = classify_sport("mlb", slate, today)
    assert badge == "FRESH"
    badge, _ = classify_sport("soccer", slate, today)
    assert badge == "PENDING"

    stale_slate = {
        "date": "2026-08-15",
        "generated_at": "2026-08-15 13:00:00 UTC",
        "sports": {"mlb": [{"game_date": today, "player": "A"}]},
    }
    badge, _ = classify_sport("mlb", stale_slate, today)
    assert badge == "STALE"


def test_no_slate_does_not_count_even_with_leftover_props(tmp_path: Path):
    today = "2026-08-22"
    status = {
        "mlb": "no_slate",
        "soccer": "complete",
        "tennis": "complete",
        "wnba": "complete",
        "nba": "off_season",
        "nhl": "off_season",
    }
    expected, skipped, failed = resolve_expected(today, status, tmp_path)
    assert "mlb" not in expected
    assert any(s == "mlb" and "no_slate" in r for s, r in skipped)
    assert "soccer" in expected and "tennis" in expected and "wnba" in expected
    assert not failed

    # A leftover step1 does not put a no_slate sport back on the gate.
    _write_csv(
        tmp_path / "outputs" / today / "mlb" / "step1_mlb_props.csv",
        [{"player_name": "X", "line": "1.5", "game_date": today}],
    )
    expected2, skipped2, _ = resolve_expected(today, status, tmp_path)
    assert "mlb" not in expected2
    assert any(s == "mlb" and "no_slate" in r for s, r in skipped2)


def test_assert_fails_soccer_only_publish(tmp_path: Path):
    today = "2026-08-22"
    templates = tmp_path / "ui_runner" / "templates"
    _write_json(
        tmp_path / "outputs" / today / "pipeline_slate_status.json",
        {
            "run_date": today,
            "sports": {
                "mlb": "complete",
                "soccer": "complete",
                "tennis": "complete",
                "wnba": "complete",
                "nba": "off_season",
                "nhl": "off_season",
            },
        },
    )
    # Partial publish: only soccer rows (stash bug).
    _write_json(
        templates / "slate_latest.json",
        {
            "date": today,
            "generated_at": f"{today} 18:00:00 UTC",
            "sports": {
                "soccer": [{"game_date": today, "player": "S"}],
                "mlb": [],
                "wnba": [],
                "tennis": [],
            },
        },
    )
    report = assert_active_sports_fresh(tmp_path, today=today, templates_dir=templates)
    assert report["ok"] is False
    assert "mlb" in report["bad"]
    assert "wnba" in report["bad"]
    assert "tennis" in report["bad"]
    assert report["sports"]["soccer"]["badge"] == "FRESH"


def test_assert_ok_all_fresh(tmp_path: Path):
    today = "2026-08-22"
    templates = tmp_path / "ui_runner" / "templates"
    _write_json(
        tmp_path / "outputs" / today / "pipeline_slate_status.json",
        {
            "run_date": today,
            "sports": {
                "mlb": "complete",
                "soccer": "complete",
                "tennis": "complete",
                "wnba": "complete",
                "nba": "off_season",
            },
        },
    )
    _write_json(
        templates / "slate_latest.json",
        {
            "date": today,
            "generated_at": f"{today} 18:00:00 UTC",
            "tennis_date": today,
            "sports": {
                "mlb": [{"game_date": today}],
                "soccer": [{"game_date": today}],
                "tennis": [{"game_date": today}],
                "wnba": [{"game_date": today}],
            },
        },
    )
    _write_json(
        templates / "tickets_latest.json",
        {
            "date": today,
            "groups": [{"group_name": "MLB", "tickets": [{"ticket_id": "1"}]}],
        },
    )
    report = assert_active_sports_fresh(tmp_path, today=today, templates_dir=templates)
    assert report["ok"] is True
    assert not report["bad"]
    assert report["slip_count"] == 1


def test_assert_ok_when_majority_fresh_and_slips(tmp_path: Path):
    today = "2026-08-22"
    templates = tmp_path / "ui_runner" / "templates"
    _write_json(
        tmp_path / "outputs" / today / "pipeline_slate_status.json",
        {
            "run_date": today,
            "sports": {
                "mlb": "complete",
                "soccer": "complete",
                "tennis": "complete",
                "wnba": "failed",
                "nba": "off_season",
                "nhl": "off_season",
            },
        },
    )
    _write_json(
        templates / "slate_latest.json",
        {
            "date": today,
            "generated_at": f"{today} 18:00:00 UTC",
            "tennis_date": today,
            "sports": {
                "mlb": [{"game_date": today}],
                "soccer": [{"game_date": today}],
                "tennis": [{"game_date": today}],
                "wnba": [],
            },
        },
    )
    _write_json(
        templates / "tickets_latest.json",
        {
            "date": today,
            "groups": [{"tickets": [{}, {}]}],
        },
    )
    report = assert_active_sports_fresh(tmp_path, today=today, templates_dir=templates)
    assert report["fresh_count"] == 3
    assert report["total_active"] == 4
    assert report["min_fresh"] == 3
    assert report["ok"] is True
    assert report["bad"] == ["wnba"]


def _wednesday_status() -> dict:
    """2026-12-09 shape: NBA/NFL have no games that day; soccer and tennis do."""
    return {
        "mlb": "off_season",
        "wnba": "off_season",
        "nba": "no_slate",
        "nba1h": "failed",
        "nba1q": "failed",
        "nhl": "no_slate",
        "soccer": "complete",
        "tennis": "complete",
        "nfl": "complete",
    }


def test_no_slate_day_does_not_fail_when_real_slates_are_fresh(tmp_path: Path):
    """Empty period boards and an other-day NFL board do not count.

    Soccer and tennis have a Dec 9 slate and are fresh, so the gate passes.
    """
    today = "2026-12-09"
    templates = tmp_path / "ui_runner" / "templates"
    _write_json(
        tmp_path / "outputs" / today / "pipeline_slate_status.json",
        {"run_date": today, "sports": _wednesday_status()},
    )
    _write_csv(
        tmp_path / "outputs" / today / "nfl" / "step1_pp_props_today.csv",
        [{"player_name": "Emmett Johnson", "game_date": "2026-12-10", "line": "81.5"}],
    )
    _write_csv(tmp_path / "outputs" / today / "nba1h" / "step1_nba1h_props.csv", [])
    _write_csv(tmp_path / "outputs" / today / "nba1q" / "step1_nba1q_props.csv", [])
    _write_json(
        templates / "slate_latest.json",
        {
            "date": today,
            "generated_at": f"{today} 18:00:00 UTC",
            "tennis_date": today,
            "soccer_date": today,
            "sports": {
                "soccer": [{"game_date": today, "player": "S"}],
                "tennis": [{"game_date": today, "player": "T"}],
                "nfl": [],
                "nba1h": [],
                "nba1q": [],
            },
        },
    )
    _write_json(
        templates / "tickets_latest.json",
        {"date": today, "groups": [{"tickets": [{}]}]},
    )
    report = assert_active_sports_fresh(tmp_path, today=today, templates_dir=templates)
    assert "nfl" not in report["expected"]
    assert "nba" not in report["expected"]
    assert "nba1h" not in report["expected"]
    assert "nba1q" not in report["expected"]
    assert "nhl" not in report["expected"]
    assert report["expected"] == ["soccer", "tennis"]
    assert report["sports"]["soccer"]["badge"] == "FRESH"
    assert report["sports"]["tennis"]["badge"] == "FRESH"
    assert report["fresh_count"] == 2
    assert report["total_active"] == 2
    assert report["ok"] is True
    assert not report["bad"]


def test_target_date_slate_still_fails_when_missing(tmp_path: Path):
    """A sport that has today's board still fails the gate when the slate is empty."""
    today = "2026-12-09"
    templates = tmp_path / "ui_runner" / "templates"
    status = _wednesday_status()
    status["soccer"] = "no_slate"
    _write_json(
        tmp_path / "outputs" / today / "pipeline_slate_status.json",
        {"run_date": today, "sports": status},
    )
    _write_csv(
        tmp_path / "outputs" / today / "nfl" / "step1_pp_props_today.csv",
        [{"player_name": "Kirk Cousins", "game_date": "2026-12-10", "line": "1.5"}],
    )
    _write_csv(tmp_path / "outputs" / today / "nba1h" / "step1_nba1h_props.csv", [])
    _write_csv(tmp_path / "outputs" / today / "nba1q" / "step1_nba1q_props.csv", [])
    _write_csv(
        tmp_path / "outputs" / today / "tennis" / "step1_tennis_props.csv",
        [{"player_name": "A", "game_date": today, "line": "18.5"}],
    )
    _write_json(
        templates / "slate_latest.json",
        {
            "date": today,
            "generated_at": f"{today} 18:00:00 UTC",
            "tennis_date": today,
            "sports": {"tennis": [], "soccer": [], "nfl": []},
        },
    )
    _write_json(
        templates / "tickets_latest.json",
        {"date": today, "groups": [{"tickets": [{}]}]},
    )
    report = assert_active_sports_fresh(tmp_path, today=today, templates_dir=templates)
    assert report["expected"] == ["tennis"]
    assert "nfl" not in report["expected"]
    assert "nba1h" not in report["expected"]
    assert report["sports"]["tennis"]["badge"] == "PENDING"
    assert "tennis" in report["bad"]
    assert report["ok"] is False


def test_assert_fails_majority_fresh_without_slips(tmp_path: Path):
    today = "2026-08-22"
    templates = tmp_path / "ui_runner" / "templates"
    _write_json(
        tmp_path / "outputs" / today / "pipeline_slate_status.json",
        {
            "run_date": today,
            "sports": {
                "mlb": "complete",
                "soccer": "complete",
                "tennis": "complete",
                "wnba": "complete",
                "nba": "off_season",
            },
        },
    )
    _write_json(
        templates / "slate_latest.json",
        {
            "date": today,
            "generated_at": f"{today} 18:00:00 UTC",
            "tennis_date": today,
            "sports": {
                "mlb": [{"game_date": today}],
                "soccer": [{"game_date": today}],
                "tennis": [{"game_date": today}],
                "wnba": [{"game_date": today}],
            },
        },
    )
    report = assert_active_sports_fresh(tmp_path, today=today, templates_dir=templates)
    assert report["fresh_count"] == 4
    assert report["slip_count"] == 0
    assert report["ok"] is False
