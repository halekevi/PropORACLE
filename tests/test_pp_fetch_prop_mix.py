from __future__ import annotations

import json
from pathlib import Path

from utils.pp_fetch_prop_mix import (
    append_prop_mix,
    classify_prop_group,
    prop_mix_from_props,
    window_bucket,
)


def test_classify_core_vs_shooting():
    assert classify_prop_group("points") == "core"
    assert classify_prop_group("threes") == "core"
    assert classify_prop_group("fga") == "shooting_volume"
    assert classify_prop_group("threes_att") == "shooting_volume"
    assert classify_prop_group("pf") == "shooting_volume"


def test_prop_mix_groups():
    mix = prop_mix_from_props(
        ["Points", "Points", "FG Attempted", "Rebounds", "Personal Fouls"],
        sport="NBA",
    )
    assert mix["n_rows"] == 5
    assert mix["by_group"]["core"] >= 3
    assert mix["by_group"]["shooting_volume"] >= 2
    assert mix["has_shooting_volume"] is True


def test_append_and_window(tmp_path: Path):
    log = tmp_path / "mix.jsonl"
    append_prop_mix(
        ["Points", "FG Attempted"],
        sport="NBA",
        source="test",
        slate_date="2026-04-17",
        log_path=log,
    )
    row = json.loads(log.read_text(encoding="utf-8").strip())
    assert row["sport"] == "NBA"
    assert row["has_core"] is True
    assert row["has_shooting_volume"] is True
    assert window_bucket("2026-04-17T03:50:00-0400") == "2am_to_6am"
    assert window_bucket("2026-04-16T21:10:00-0400") == "9pm_to_1am"
    assert window_bucket("2026-04-17T07:15:00-0400") == "6am_to_11am"
