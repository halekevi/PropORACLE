"""Anti-lookahead board snapshot + pick_type-segmented compare for manual slips."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from utils.manual_leg_snapshot import (
    BoardCandidate,
    backfill_snapshot_on_placed_row,
    discover_board_candidates,
    enrich_leg,
    enrich_legs,
    select_board,
)
from utils.manual_vs_builder_compare import compare_manual_vs_builder


def _utc(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)


def test_select_board_rejects_post_placed_and_post_game(tmp_path: Path):
    early = BoardCandidate(
        path=tmp_path / "early.csv",
        sport="NBA",
        slate_date="2026-12-15",
        fetched_at=_utc("2026-12-15T12:00:00+00:00"),
        loader=lambda: [],
    )
    mid = BoardCandidate(
        path=tmp_path / "mid.csv",
        sport="NBA",
        slate_date="2026-12-15",
        fetched_at=_utc("2026-12-15T16:00:00+00:00"),
        loader=lambda: [],
    )
    post_place = BoardCandidate(
        path=tmp_path / "post.csv",
        sport="NBA",
        slate_date="2026-12-15",
        fetched_at=_utc("2026-12-15T20:00:00+00:00"),
        loader=lambda: [],
    )
    post_game = BoardCandidate(
        path=tmp_path / "postgame.csv",
        sport="NBA",
        slate_date="2026-12-15",
        fetched_at=_utc("2026-12-15T18:30:00+00:00"),
        loader=lambda: [],
    )
    placed = _utc("2026-12-15T17:00:00+00:00")
    tip = _utc("2026-12-15T18:00:00+00:00")
    chosen = select_board(
        [early, mid, post_place, post_game],
        placed_at=placed,
        game_start=tip,
    )
    assert chosen is mid
    # Without mid, early still wins; post_game is after tip even if before placed
    chosen2 = select_board([early, post_place, post_game], placed_at=placed, game_start=tip)
    assert chosen2 is early


def test_enrich_stores_board_fetched_at_and_unmatched_fallback(tmp_path: Path):
    day = "2026-12-15"
    sport_dir = tmp_path / "outputs" / day / "nba"
    sport_dir.mkdir(parents=True)
    board = sport_dir / "step8_all_direction.csv"
    pd.DataFrame(
        [
            {
                "player": "Jayson Tatum",
                "prop_type": "Points",
                "pick_type": "Goblin",
                "direction": "OVER",
                "line": 22.5,
                "standard_line": 27.5,
                "l5_over": 5,
                "l10_over": 8,
                "edge": 0.12,
                "ml_prob": 0.71,
                "DEF_TIER": "Weak",
                "DEF_RANK": 28,
                "usage_role_type": "STAR",
                "minutes_mean_L10": 36.2,
                "projection": 24.1,
                "fetched_at": "2026-12-15T14:00:00+00:00",
                "game_date": day,
            }
        ]
    ).to_csv(board, index=False)

    matched = enrich_leg(
        {
            "sport": "NBA",
            "player": "Jayson Tatum",
            "prop_type": "Points",
            "direction": "OVER",
            "line": 22.5,
            "pick_type": "Goblin",
            "game_date": day,
            "start_time": "2026-12-15T19:00:00+00:00",
        },
        placed_at="2026-12-15T16:00:00+00:00",
        snapshot_source="live_submit",
        root=tmp_path,
    )
    assert matched["snapshot_matched"] is True
    assert matched["snapshot_source"] == "live_submit"
    assert matched["L5"] == 5
    assert matched["L10"] == 8
    assert matched["defense_tier"] == "Weak"
    assert matched["abs_gap"] == 5.0
    assert matched["board_fetched_at"].startswith("2026-12-15T14:00:00")

    # Board fetched after placed_at must not match (lookahead)
    late_only = tmp_path / "late_root"
    late_dir = late_only / "outputs" / day / "nba"
    late_dir.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "player": "Jayson Tatum",
                "prop_type": "Points",
                "pick_type": "Goblin",
                "direction": "OVER",
                "line": 22.5,
                "standard_line": 27.5,
                "l5_over": 5,
                "fetched_at": "2026-12-15T18:00:00+00:00",
                "game_date": day,
            }
        ]
    ).to_csv(late_dir / "step8_all_direction.csv", index=False)
    unmatched = enrich_leg(
        {
            "sport": "NBA",
            "player": "Jayson Tatum",
            "prop_type": "Points",
            "direction": "OVER",
            "line": 22.5,
            "pick_type": "Goblin",
            "game_date": day,
        },
        placed_at="2026-12-15T16:00:00+00:00",
        snapshot_source="live_submit",
        root=late_only,
    )
    assert unmatched["snapshot_matched"] is False
    assert unmatched["snapshot_source"] == "live_submit"
    assert unmatched["board_fetched_at"] == ""
    assert unmatched["L5"] is None


def test_backfill_tagging(tmp_path: Path):
    day = "2026-12-15"
    sport_dir = tmp_path / "outputs" / day / "nba"
    sport_dir.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "player": "Jaylen Brown",
                "prop_type": "Points",
                "pick_type": "Standard",
                "direction": "OVER",
                "line": 24.5,
                "standard_line": 24.5,
                "l5_over": 4,
                "l10_over": 7,
                "DEF_TIER": "Below Avg",
                "fetched_at": "2026-12-15T10:00:00+00:00",
                "game_date": day,
            }
        ]
    ).to_csv(sport_dir / "step8_all_direction.csv", index=False)

    row = {
        "slate_date": day,
        "placed_at": "2026-12-15T15:00:00+00:00",
        "snapshot": {
            "group_name": "MANUAL Power",
            "legs": [
                {
                    "sport": "NBA",
                    "player": "Jaylen Brown",
                    "prop_type": "Points",
                    "direction": "OVER",
                    "line": 24.5,
                    "pick_type": "Standard",
                    "game_date": day,
                }
            ],
        },
    }
    snap = backfill_snapshot_on_placed_row(row, root=tmp_path)
    leg = snap["legs"][0]
    assert leg["snapshot_source"] == "backfill"
    assert leg["snapshot_matched"] is True
    assert leg["L5"] == 4
    assert "leg_snapshot_backfilled_at" in snap

    # live_submit legs are left alone
    live_row = {
        "slate_date": day,
        "placed_at": "2026-12-15T15:00:00+00:00",
        "snapshot": {
            "legs": [
                {
                    "sport": "NBA",
                    "player": "Jaylen Brown",
                    "prop_type": "Points",
                    "pick_type": "Standard",
                    "direction": "OVER",
                    "line": 24.5,
                    "snapshot_source": "live_submit",
                    "snapshot_matched": False,
                }
            ]
        },
    }
    same = backfill_snapshot_on_placed_row(live_row, root=tmp_path)
    assert same["legs"][0]["snapshot_source"] == "live_submit"
    assert same["legs"][0]["snapshot_matched"] is False


def test_compare_segments_pick_types_separately(tmp_path: Path):
    day = "2026-12-15"
    tickets = {
        "slate_date": day,
        "groups": [
            {
                "group_name": "Goblin-70",
                "tickets": [
                    {
                        "legs": [
                            {
                                "player": "A",
                                "prop_type": "Points",
                                "pick_type": "Goblin",
                                "direction": "OVER",
                                "line": 10.5,
                                "result": "HIT",
                                "L5": 5,
                                "norm_gap": 0.08,
                                "defense_tier": "Weak",
                            },
                            {
                                "player": "B",
                                "prop_type": "Assists",
                                "pick_type": "Goblin",
                                "direction": "OVER",
                                "line": 2.5,
                                "result": "MISS",
                                "L5": 4,
                                "norm_gap": 0.12,
                                "defense_tier": "Avg",
                            },
                        ]
                    }
                ],
            },
            {
                "group_name": "STRONG",
                "tickets": [
                    {
                        "legs": [
                            {
                                "player": "C",
                                "prop_type": "Points",
                                "pick_type": "Standard",
                                "direction": "UNDER",
                                "line": 20.5,
                                "result": "HIT",
                                "L5": 5,
                                "defense_tier": "Elite",
                            }
                        ]
                    }
                ],
            },
        ],
    }
    out = tmp_path / "ui_runner" / "templates"
    out.mkdir(parents=True)
    (out / "tickets_latest.json").write_text(json.dumps(tickets), encoding="utf-8")

    manual_rows = [
        {
            "slate_date": day,
            "stake": 20.0,
            "fingerprint": "x",
            "snapshot": {
                "group_name": "MANUAL Power",
                "net": 6.0,
                "legs": [
                    {
                        "player": "M1",
                        "prop_type": "Points",
                        "pick_type": "Goblin",
                        "direction": "OVER",
                        "line": 9.5,
                        "result": "HIT",
                        "L5": 5,
                        "norm_gap": 0.09,
                        "defense_tier": "Weak",
                    },
                    {
                        "player": "M2",
                        "prop_type": "Rebounds",
                        "pick_type": "Goblin",
                        "direction": "OVER",
                        "line": 3.5,
                        "result": "HIT",
                        "L5": 5,
                        "norm_gap": 0.11,
                        "defense_tier": "Below Avg",
                    },
                ],
            },
        },
        {
            "slate_date": day,
            "stake": 20.0,
            "fingerprint": "y",
            "snapshot": {
                "group_name": "MANUAL Power",
                "net": -20.0,
                "legs": [
                    {
                        "player": "M3",
                        "prop_type": "Points",
                        "pick_type": "Standard",
                        "direction": "OVER",
                        "line": 22.5,
                        "result": "MISS",
                        "L5": 4,
                        "defense_tier": "Avg",
                    },
                    {
                        "player": "M4",
                        "prop_type": "Assists",
                        "pick_type": "Demon",
                        "direction": "OVER",
                        "line": 8.5,
                        "result": "HIT",
                        "L5": 3,
                    },
                ],
            },
        },
    ]
    report = compare_manual_vs_builder(
        slate_date=day,
        manual_rows=manual_rows,
        root=tmp_path,
    )
    assert report["segmented_by"] == "pick_type"
    assert set(report["by_pick_type"]) == {"Standard", "Goblin", "Demon"}

    gob = report["by_pick_type"]["Goblin"]
    assert gob["manual"]["n_legs"] == 2
    assert gob["manual"]["hit_rate"] == 1.0
    assert gob["builder"]["n_legs"] == 2
    assert gob["builder"]["hit_rate"] == 0.5
    # Goblin pure slip ROI (first slip only)
    assert gob["manual_pure_slip_roi"]["n_slips"] == 1
    assert gob["manual_pure_slip_roi"]["roi"] == 0.3

    std = report["by_pick_type"]["Standard"]
    assert std["manual"]["n_legs"] == 1
    assert std["builder"]["n_legs"] == 1
    # Mixed Manual slip (Standard+Demon) must not enter Standard pure ROI
    assert std["manual_pure_slip_roi"]["n_slips"] == 0

    dem = report["by_pick_type"]["Demon"]
    assert dem["manual"]["n_legs"] == 1
    assert dem["builder"]["n_legs"] == 0
    # No cross-contamination: Goblin hit_rate must not equal overall blended rate
    all_manual = 3  # 2 goblin hits + 1 standard miss + 1 demon hit among graded... wait 4 legs
    assert gob["manual"]["hits"] == 2
    assert std["manual"]["hits"] == 0


def test_discover_board_candidates_finds_step8(tmp_path: Path):
    day = "2026-12-15"
    sport_dir = tmp_path / "outputs" / day / "nba"
    sport_dir.mkdir(parents=True)
    path = sport_dir / "step8_all_direction.csv"
    pd.DataFrame(
        [{"player": "X", "prop_type": "Points", "pick_type": "Goblin", "line": 1.5, "fetched_at": "2026-12-15T11:00:00+00:00"}]
    ).to_csv(path, index=False)
    cands = discover_board_candidates("NBA", day, root=tmp_path)
    assert any(c.path == path for c in cands)
    assert enrich_legs(
        [{"sport": "NBA", "player": "Nobody", "prop_type": "Points", "pick_type": "Goblin", "direction": "OVER", "line": 1.5}],
        placed_at="2026-12-15T12:00:00+00:00",
        slate_date=day,
        root=tmp_path,
    )[0]["snapshot_matched"] is False
