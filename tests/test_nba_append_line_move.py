"""A PrizePicks line move must replace the morning snapshot, not sit beside it."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
STEP1 = ROOT / "Sports" / "NBA" / "scripts" / "step1_fetch_prizepicks_api.py"


def _load_step1():
    spec = importlib.util.spec_from_file_location("nba_step1_append", STEP1)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def test_collapse_append_drops_old_line_when_csv_id_is_int_and_fetch_id_is_str():
    mod = _load_step1()
    df = pd.DataFrame(
        [
            {
                "projection_id": 18312691,
                "player": "Coby White",
                "prop_type": "Pts+Rebs",
                "pick_type": "Standard",
                "line": 26.5,
                "fetched_at": "2026-12-19T08:05:05-05:00",
            },
            {
                "projection_id": "18312691",
                "player": "Coby White",
                "prop_type": "Pts+Rebs",
                "pick_type": "Standard",
                "line": 22.5,
                "fetched_at": "2026-12-19T15:08:29-05:00",
            },
        ]
    )
    out = mod.collapse_append_projection_ids(df)
    assert len(out) == 1
    assert float(out.iloc[0]["line"]) == 22.5
    assert str(out.iloc[0]["fetched_at"]).startswith("2026-12-19T15:08:29")
