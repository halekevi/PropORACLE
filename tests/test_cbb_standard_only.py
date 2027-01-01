"""CBB Standard-only boards are valid when pick_type was stored."""
from __future__ import annotations

from pathlib import Path

import pandas as pd

from utils.pick_type_persist import assert_pick_type_persisted


def test_cbb_standard_only_board_is_accepted(tmp_path: Path):
    path = tmp_path / "step1_cbb.csv"
    pd.DataFrame(
        {
            "player": [f"P{i}" for i in range(107)],
            "pick_type": ["Standard"] * 107,
        }
    ).to_csv(path, index=False)
    result = assert_pick_type_persisted(path, sport="CBB")
    assert result["ok"] is True
    assert result["counts"]["Standard"] == 107
