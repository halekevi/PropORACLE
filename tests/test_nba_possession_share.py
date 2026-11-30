"""Observe-only NBA possession share. Not a ticket gate."""
from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "Sports" / "NBA" / "scripts"))

from nba_enrichment_carry import ENRICHMENT_CARRY_COLS  # noqa: E402
from utils.nba_possession_share import (  # noqa: E402
    MIN_GAMES,
    OBSERVE_COLUMNS,
    OBSERVE_ONLY,
    WINDOW_N,
    attach_possession_share,
)

AS_OF = date(2026, 1, 20)


def _box_row(
    day: date,
    player: str,
    *,
    fga: float,
    fg3a: float,
    fgm: float,
    fg3m: float,
    fg2a: float | None = None,
    fg2m: float | None = None,
    fta: float = 0.0,
    oreb: float = 0.0,
    tov: float = 0.0,
    minutes: float = 32.0,
    window: str = "regular",
    team: str = "BOS",
) -> dict:
    row = {
        "game_date": day.isoformat(),
        "player": player,
        "team": team,
        "minutes": minutes,
        "fga": fga,
        "fg3a": fg3a,
        "fgm": fgm,
        "fg3m": fg3m,
        "fta": fta,
        "oreb": oreb,
        "tov": tov,
        "window": window,
    }
    if fg2a is not None:
        row["fg2a"] = fg2a
    if fg2m is not None:
        row["fg2m"] = fg2m
    return row


def _standard_game(day: date, *, player_fga: float = 20.0, team_rest: float = 80.0) -> list[dict]:
    """Player shoots 20 of 100 FGA. Team FTA/OREB/TOV land on the Oliver total."""
    fg3a = player_fga * 0.4
    rest_3 = team_rest * 0.4
    return [
        _box_row(
            day,
            "Tester",
            fga=player_fga,
            fg2a=player_fga - fg3a,
            fg3a=fg3a,
            fgm=player_fga * 0.5,
            fg2m=(player_fga - fg3a) * 0.5,
            fg3m=fg3a * 0.5,
            fta=4,
            oreb=1,
            tov=1,
        ),
        _box_row(
            day,
            "Teammate",
            fga=team_rest,
            fg2a=team_rest - rest_3,
            fg3a=rest_3,
            fgm=team_rest * 0.5,
            fg2m=(team_rest - rest_3) * 0.5,
            fg3m=rest_3 * 0.5,
            fta=16,
            oreb=9,
            tov=11,
        ),
    ]


def _board(pace: float | None = 100.0, rows: int = 1) -> pd.DataFrame:
    data = []
    for i in range(rows):
        row = {
            "player": "Tester",
            "team": "BOS",
            "game_date": AS_OF.isoformat(),
            "prop_type": "FG Attempted" if i == 0 else "Points",
        }
        if pace is not None:
            row["game_pace"] = pace
        data.append(row)
    return pd.DataFrame(data)


def _expected_proj(share: float = 0.2, team_fga: float = 100.0, pace: float = 100.0) -> float:
    poss = 100.0 + 0.44 * 20.0 - 10.0 + 12.0
    return round(share * pace * (team_fga / poss), 2)


def test_module_is_observe_only():
    assert OBSERVE_ONLY is True
    assert WINDOW_N == 10
    assert MIN_GAMES == 5
    assert "poss_observe" in OBSERVE_COLUMNS
    for col in OBSERVE_COLUMNS:
        assert col in ENRICHMENT_CARRY_COLS


def test_l10_share_projects_attempts_and_makes():
    days = [AS_OF - timedelta(days=n) for n in range(5, 0, -1)]
    boxes = pd.DataFrame([row for day in days for row in _standard_game(day)])
    out = attach_possession_share(_board(), boxes)
    row = out.iloc[0]
    assert int(row.poss_n) == 5
    assert int(row.poss_team_n) == 5
    assert row.poss_fga_share == 0.2
    assert row.poss_fg2a_share == 0.2
    assert row.poss_fg3a_share == 0.2
    assert row.poss_team_fga == 100.0
    assert row.poss_proj_fga == _expected_proj()
    assert row.poss_proj_fgm == round(_expected_proj() * 0.5, 2)
    assert row.poss_proj_fg3a == round(_expected_proj() * 0.4, 2)
    assert row.poss_observe == 1.0
    assert row.poss_pace == 100.0


def test_preseason_dnp_and_slate_date_stay_out():
    days = [AS_OF - timedelta(days=n) for n in range(5, 0, -1)]
    rows = [row for day in days for row in _standard_game(day)]
    rows.extend(_standard_game(days[2], player_fga=80, team_rest=20)[:1])
    rows[-1]["window"] = "preseason"
    rows[-1]["game_date"] = days[2].isoformat()
    rows.append(
        _box_row(
            days[1],
            "Tester",
            fga=90,
            fg2a=50,
            fg3a=40,
            fgm=40,
            fg2m=20,
            fg3m=20,
            minutes=0,
        )
    )
    rows.extend(_standard_game(AS_OF, player_fga=80, team_rest=20))
    out = attach_possession_share(_board(), pd.DataFrame(rows))
    assert int(out.iloc[0].poss_n) == 5
    assert out.iloc[0].poss_fga_share == 0.2


def test_window_uses_the_latest_10():
    rows = []
    for n in range(12, 0, -1):
        day = AS_OF - timedelta(days=n)
        player_fga = 50.0 if n > 10 else 20.0
        rows.extend(_standard_game(day, player_fga=player_fga, team_rest=100.0 - player_fga))
    out = attach_possession_share(_board(), pd.DataFrame(rows))
    assert int(out.iloc[0].poss_team_n) == 10
    assert int(out.iloc[0].poss_n) == 10
    assert out.iloc[0].poss_fga_share == 0.2


def test_thin_sample_stays_blank():
    days = [AS_OF - timedelta(days=n) for n in range(4, 0, -1)]
    boxes = pd.DataFrame([row for day in days for row in _standard_game(day)])
    out = attach_possession_share(_board(), boxes)
    assert out["poss_fga_share"].isna().all()
    assert out["poss_proj_fga"].isna().all()
    assert out["poss_observe"].isna().all()


def test_share_without_pace_does_not_project():
    days = [AS_OF - timedelta(days=n) for n in range(5, 0, -1)]
    boxes = pd.DataFrame([row for day in days for row in _standard_game(day)])
    out = attach_possession_share(_board(pace=None), boxes)
    assert out.iloc[0].poss_fga_share == 0.2
    assert pd.isna(out.iloc[0].poss_proj_fga)
    assert pd.isna(out.iloc[0].poss_pace)


def test_derives_two_point_attempts_when_missing():
    days = [AS_OF - timedelta(days=n) for n in range(5, 0, -1)]
    rows = []
    for day in days:
        for row in _standard_game(day):
            row.pop("fg2a", None)
            row.pop("fg2m", None)
            rows.append(row)
    out = attach_possession_share(_board(), pd.DataFrame(rows))
    assert out.iloc[0].poss_fg2a_share == 0.2
    assert out.iloc[0].poss_proj_fg2a == round(_expected_proj() * 0.6, 2)


def test_duplicate_props_keep_the_same_projection():
    days = [AS_OF - timedelta(days=n) for n in range(5, 0, -1)]
    boxes = pd.DataFrame([row for day in days for row in _standard_game(day)])
    board = _board(rows=2)
    out = attach_possession_share(board, boxes)
    assert len(out) == 2
    assert out.loc[0, "poss_proj_fga"] == out.loc[1, "poss_proj_fga"] == _expected_proj()


def test_step_files_keep_the_columns():
    step4b = (ROOT / "Sports" / "NBA" / "scripts" / "step4b_attach_nba_context.py").read_text(
        encoding="utf-8"
    )
    step8 = (ROOT / "Sports" / "NBA" / "scripts" / "step8_add_direction_context.py").read_text(
        encoding="utf-8"
    )
    assert "attach_possession_share" in step4b
    # Committed step8 keeps every enrichment column, including possession share.
    # A local step8 edit may also name OBSERVE_COLUMNS directly.
    assert ("for c in ENRICHMENT_CARRY_COLS" in step8) or ("OBSERVE_COLUMNS" in step8)
