"""An empty NFL scoreboard must not be reported as another sport's games."""
from __future__ import annotations

import json
from pathlib import Path

from utils.slate_schedule_gate import filter_payload_to_espn_schedule

_REPO = Path(__file__).resolve().parents[1]
_SLATE = "2099-01-07"


def _fetch(path: str, day: str) -> list[dict]:
    if path == "football/nfl":
        return []
    if path.startswith("soccer/"):
        return [
            {
                "date": f"{_SLATE}T20:00:00Z",
                "competitions": [
                    {
                        "competitors": [
                            {"team": {"abbreviation": "ARS"}},
                            {"team": {"abbreviation": "RMA"}},
                        ]
                    }
                ],
            }
        ]
    return []


def test_empty_nfl_board_is_not_labeled_with_soccer_games():
    payload = {
        "date": _SLATE,
        "groups": [
            {
                "group_name": "NFL Standard 2-Leg",
                "tickets": [
                    {
                        "ticket_id": "nfl-1",
                        "legs": [
                            {
                                "sport": "NFL",
                                "player": "Kirk Cousins",
                                "team": "MIN",
                                "opp": "NE",
                                "start_time": "2099-01-08T01:15:00Z",
                            }
                        ],
                    }
                ],
            },
            {
                "group_name": "Soccer Shots",
                "tickets": [
                    {
                        "ticket_id": "soc-1",
                        "legs": [
                            {
                                "sport": "SOCCER",
                                "player": "Someone",
                                "team": "ARS",
                                "opp": "RMA",
                                "start_time": f"{_SLATE}T20:00:00Z",
                            }
                        ],
                    }
                ],
            },
        ],
    }
    _out, blocked = filter_payload_to_espn_schedule(payload, fetch=_fetch)
    nfl = [b for b in blocked if b.get("sport") == "NFL"]
    assert nfl, "NFL slip should be blocked on an empty NFL scoreboard"
    assert nfl[0]["reason"] == "empty_scoreboard"
    assert nfl[0]["espn_games"] == []
    report = _REPO / "data" / "reports" / f"schedule_gate_blocked_{_SLATE}.json"
    try:
        if report.is_file():
            body = json.loads(report.read_text(encoding="utf-8"))
            assert body["espn_games"].get("NFL") == []
    finally:
        if report.is_file():
            report.unlink()
