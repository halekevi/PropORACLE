"""Pre-tip weather freeze: ESPN first, domes skipped, no archive backfill."""

from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd

from utils.football_weather import (
    attach_frozen_weather,
    lock_events,
    resolve_weather,
    weather_flag,
)
from scripts.football_weather_weekly import split_report


def _now_before() -> datetime:
    return datetime(2026, 11, 21, 15, 0, tzinfo=timezone.utc)


def _event(**kwargs):
    base = {
        "event_id": "100",
        "home": "OSU",
        "away": "MICH",
        "kickoff": "2026-11-21T20:00:00Z",
        "indoor": False,
        "venue_name": "Ohio Stadium",
        "lat": 40.0,
        "lon": -83.0,
        "condition": "",
        "temp_f_espn": None,
        "wind_mph_espn": None,
        "precip_mm_espn": None,
    }
    base.update(kwargs)
    return base


def test_weather_flag_thresholds():
    assert weather_flag(indoor=True, wind_mph=30, precip_mm=2, condition="Rain") == "dome"
    assert weather_flag(indoor=False, wind_mph=22, precip_mm=0, condition="") == "high_wind"
    assert weather_flag(indoor=False, wind_mph=16, precip_mm=0, condition="") == "wind"
    assert weather_flag(indoor=False, wind_mph=14, precip_mm=0, condition="") == "calm"
    assert weather_flag(indoor=False, wind_mph=25, precip_mm=0.5, condition="") == "precip"
    assert weather_flag(indoor=False, wind_mph=None, precip_mm=0, condition="Light drizzle") == "precip"
    assert weather_flag(indoor=False, wind_mph=None, precip_mm=None, condition="") == "unknown"


def test_espn_wind_skips_open_meteo_and_dome_is_not_fetched():
    calls = []

    def _boom(*_a, **_k):
        calls.append(1)
        return {"temp_f": 10, "wind_mph": 40, "precip_mm": 5}

    outdoor = resolve_weather(
        _event(wind_mph_espn=18, temp_f_espn=48, condition="Cloudy"),
        open_meteo=_boom,
    )
    assert outdoor["weather_flag"] == "wind"
    assert outdoor["source"] == "espn"
    assert outdoor["wind_mph"] == 18
    assert calls == []

    dome = resolve_weather(
        _event(indoor=True, venue_name="JMA Wireless Dome", wind_mph_espn=18),
        open_meteo=_boom,
    )
    assert dome["weather_flag"] == "dome"
    assert dome["dome"] is True
    assert dome["wind_mph"] is None
    assert calls == []


def test_missing_espn_uses_open_meteo():
    def _om(_lat, _lon, _kick):
        return {"temp_f": 41.2, "wind_mph": 21.4, "precip_mm": 0.0}

    filled = resolve_weather(_event(), open_meteo=_om)
    assert filled["source"] == "open_meteo"
    assert filled["weather_flag"] == "high_wind"
    assert filled["wind_mph"] == 21.4
    assert filled["called_open_meteo"] is True


def test_freeze_locks_pre_tip_and_refuses_backfill(tmp_path):
    path = tmp_path / "freeze.json"
    first = resolve_weather(
        _event(wind_mph_espn=12, temp_f_espn=50),
        open_meteo=lambda *_a, **_k: {"temp_f": 1, "wind_mph": 99, "precip_mm": 9},
    )
    locked, counts = lock_events([first], sport="CFB", path=path, now=_now_before())
    assert counts["frozen"] == 1
    assert locked[0]["weather_flag"] == "calm"
    assert locked[0]["wind_mph"] == 12

    later = resolve_weather(
        _event(wind_mph_espn=18, temp_f_espn=44),
        open_meteo=lambda *_a, **_k: {"temp_f": 1, "wind_mph": 99, "precip_mm": 9},
    )
    updated, counts2 = lock_events([later], sport="CFB", path=path, now=_now_before())
    assert counts2["updated"] == 1
    assert updated[0]["wind_mph"] == 18
    assert updated[0]["weather_flag"] == "wind"

    after = datetime(2026, 11, 21, 21, 0, tzinfo=timezone.utc)
    post = resolve_weather(
        _event(wind_mph_espn=30, temp_f_espn=40, condition="Rain", precip_mm_espn=4),
        open_meteo=lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("meteo")),
    )
    held, counts_held = lock_events([post], sport="CFB", path=path, now=after)
    assert counts_held["kept"] == 1
    assert held[0]["wind_mph"] == 18
    assert held[0]["weather_flag"] == "wind"
    fresh = resolve_weather(
        _event(event_id="200", wind_mph_espn=30, temp_f_espn=40),
        open_meteo=lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("meteo")),
    )
    stamped, counts3 = lock_events([fresh], sport="CFB", path=path, now=after)
    assert counts3["skipped_after_tip"] == 1
    assert stamped[0]["weather_flag"] == "unproven"
    assert stamped[0]["wind_mph"] is None
    stored = path.read_text(encoding="utf-8")
    assert "200" not in stored


def test_unknown_reading_is_not_frozen(tmp_path):
    path = tmp_path / "freeze.json"
    bare = resolve_weather(
        _event(lat=None, lon=None),
        open_meteo=lambda *_a, **_k: {"temp_f": None, "wind_mph": None, "precip_mm": None},
    )
    assert bare["weather_flag"] == "unknown"
    _locked, counts = lock_events([bare], sport="CFB", path=path, now=_now_before())
    assert counts["skipped_unknown"] == 1
    assert '"events":{}' in path.read_text(encoding="utf-8").replace(" ", "").replace("\n", "")


def test_board_uses_freeze_and_marks_started_games_unproven(tmp_path):
    path = tmp_path / "freeze.json"
    event = resolve_weather(_event(wind_mph_espn=16, temp_f_espn=45))
    lock_events([event], sport="NFL", path=path, now=_now_before())
    board = pd.DataFrame(
        {
            "team": ["OSU", "MICH", "ALA"],
            "start_time": [
                "2026-11-21T20:00:00Z",
                "2026-11-21T20:00:00Z",
                "2026-11-21T18:00:00Z",
            ],
        }
    )
    out = attach_frozen_weather(
        board,
        sport="NFL",
        path=path,
        now=datetime(2026, 11, 21, 21, 0, tzinfo=timezone.utc),
    )
    assert list(out["weather_flag"]) == ["wind", "wind", "unproven"]
    assert out.loc[0, "wind_mph"] == 16
    assert pd.isna(out.loc[2, "wind_mph"])


def test_weekly_split_keeps_goblin_and_standard_apart():
    events = {
        "100": {
            "event_id": "100",
            "sport": "CFB",
            "game_date": "2026-11-21",
            "home": "OSU",
            "away": "MICH",
            "weather_flag": "wind",
            "dome": False,
            "frozen": True,
        }
    }
    legs = pd.DataFrame(
        [
            {"sport": "CFB", "team": "OSU", "slate_date": "2026-11-21", "prop": "Pass Yards",
             "pick_type": "Goblin", "direction": "OVER", "hit": 1},
            {"sport": "CFB", "team": "MICH", "slate_date": "2026-11-21", "prop": "Receiving Yards",
             "pick_type": "Standard", "direction": "UNDER", "hit": 0},
            {"sport": "CFB", "team": "ALA", "slate_date": "2026-11-21", "prop": "Receptions",
             "pick_type": "Goblin", "direction": "OVER", "hit": 1},
            {"sport": "CFB", "team": "OSU", "slate_date": "2026-11-21", "prop": "Pass Yards",
             "pick_type": "Demon", "direction": "OVER", "hit": 1},
            {"sport": "NFL", "team": "GB", "slate_date": "2026-11-22", "prop": "Receptions",
             "pick_type": "Standard", "direction": "OVER", "hit": 1, "void_reason": "dnp"},
        ]
    )
    report = split_report(legs, events)
    wind = report["sports"]["CFB"]["Pass Yards"]["Goblin"]["wind"]
    rec = report["sports"]["CFB"]["Receiving Yards"]["Standard UNDER"]["wind"]
    missing = report["sports"]["CFB"]["Receptions"]["Goblin"]["unproven"]
    assert wind == {"hits": 1, "n": 1}
    assert rec == {"hits": 0, "n": 1}
    assert missing == {"hits": 1, "n": 1}
    assert report["decided"] == 3
    assert report["sports"]["NFL"]["Receptions"]["Standard OVER"]["unproven"]["n"] == 0
