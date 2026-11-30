"""Rate × minutes observe projection."""
from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from utils.nba_player_projection import NbaBoxIndex  # noqa: E402
from utils.nba_rate_minutes_proj import OBSERVE_ONLY, attach_rate_minutes_projection  # noqa: E402


def test_observe_only():
    assert OBSERVE_ONLY is True


def test_attach_on_synthetic_boxes():
    as_of = date(2026, 1, 20)
    rows = []
    for i in range(1, 12):
        d = as_of - timedelta(days=i)
        rows.append(
            {
                "game_date": d.isoformat(),
                "player": "Tester One",
                "espn_athlete_id": "999001",
                "team": "BOS",
                "position": "G",
                "minutes": 34.0,
                "pts": 22.0 + (i % 3),
                "reb": 5.0,
                "ast": 6.0,
                "stl": 1.0,
                "blk": 0.0,
                "tov": 2.0,
                "fg3m": 2.0,
                "pra": 33.0,
                "pr": 27.0,
                "pa": 28.0,
                "ra": 11.0,
            }
        )
    boxes = pd.DataFrame(rows)
    # NbaBoxIndex.from_frame expects game_date parseable + player fold keys
    index = NbaBoxIndex.from_frame(boxes)
    board = pd.DataFrame(
        [
            {
                "player": "Tester One",
                "prop": "Points",
                "line": 21.5,
                "game_date": as_of.isoformat(),
                "projection": 20.0,
                "slate_minutes": 36.0,
                "pos": "G",
            }
        ]
    )
    out = attach_rate_minutes_projection(board, slate_date=as_of, index=index)
    assert out.loc[0, "projection"] == 20.0
    assert pd.notna(out.loc[0, "proj_mu"])
    assert float(out.loc[0, "proj_minutes"]) == 36.0
    assert out.attrs.get("rate_min_proj_hit") == 1
