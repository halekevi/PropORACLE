"""Appearance-row counting props use 0, not null, so L5 matches the PP card."""
from __future__ import annotations

import importlib.util
from pathlib import Path

_ENGINE = (
    Path(__file__).resolve().parents[1]
    / "Sports"
    / "CFB"
    / "scripts"
    / "pipeline"
    / "step5b_attach_boxscore_stats.py"
)
_spec = importlib.util.spec_from_file_location("step5b_box", _ENGINE)
assert _spec and _spec.loader
_box = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_box)


def _l5(prop: str, games: list[dict]) -> list[float]:
    played = [g for g in games if _box.game_played_for_prop(g, prop)]
    out: list[float] = []
    for g in played:
        v = _box.prop_value(prop, g)
        if v is None:
            continue
        out.append(float(v))
        if len(out) >= 5:
            break
    return out


def test_missing_rec_long_is_zero_not_skipped():
    # Tez-style: 0-catch game left REC_LONG blank in the ESPN receiving category.
    games = [
        {"game_date": "20261122", "REC_YDS": 17, "REC": 2, "REC_LONG": 12, "MIN": 1},
        {"game_date": "20261109", "REC_YDS": 76, "REC": 2, "REC_LONG": 58, "MIN": 1},
        {"game_date": "20261101", "REC_YDS": 0, "REC": 0, "MIN": 1},  # no REC_LONG key
        {"game_date": "20261025", "REC_YDS": 33, "REC": 2, "REC_LONG": 19, "MIN": 1},
        {"game_date": "20261018", "REC_YDS": 7, "REC": 2, "REC_LONG": 6, "MIN": 1},
        {"game_date": "20261009", "REC_YDS": 64, "REC": 1, "REC_LONG": 64, "MIN": 1},
    ]
    vals = _l5("longest_reception", games)
    assert vals == [12.0, 58.0, 0.0, 19.0, 6.0]
    assert round(sum(vals) / 5, 1) == 19.0


def test_missing_rush_att_is_zero_on_pass_catch_game():
    games = [
        {"game_date": "20261115", "REC_YDS": 24, "REC": 4, "RUSH_YDS": 0, "MIN": 1},
        {"game_date": "20261108", "REC_YDS": 0, "REC": 0, "RUSH_YDS": 4, "RUSH_ATT": 1, "MIN": 1},
        {"game_date": "20261101", "REC_YDS": 18, "REC": 1, "RUSH_YDS": 0, "MIN": 1},
        {"game_date": "20261025", "REC_YDS": 0, "REC": 0, "RUSH_YDS": 0, "MIN": 1},
        {"game_date": "20261018", "REC_YDS": 0, "REC": 0, "RUSH_YDS": 4, "RUSH_ATT": 1, "MIN": 1},
    ]
    vals = _l5("rush_attempts", games)
    assert vals == [0.0, 1.0, 0.0, 0.0, 1.0]


def test_pure_zero_appearance_still_counts():
    g = {"game_date": "20261101", "REC_YDS": 0, "REC": 0, "RUSH_YDS": 0, "MIN": 1.0}
    assert _box.game_played_for_prop(g, "longest_reception")
    assert _box.prop_value("longest_reception", g) == 0.0
