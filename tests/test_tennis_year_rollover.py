"""Tennis MM/DD tips must not fall into the previous January on Dec 31."""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import combined_slate_tickets as cst  # noqa: E402


def test_mmdd_january_tip_uses_next_year_when_target_is_dec_31():
    series = pd.Series(["01/01 5:35 PM", "01/02 6:30 PM", "12/31 8:00 PM"])
    got = cst._extract_game_dates(series, 2026, "2026-12-31")
    assert list(got) == ["2027-01-01", "2027-01-02", "2026-12-31"]


def test_mmdd_same_year_when_target_matches():
    series = pd.Series(["01/01 5:35 PM", "01/02 6:30 PM"])
    got = cst._extract_game_dates(series, 2027, "2027-01-01")
    assert list(got) == ["2027-01-01", "2027-01-02"]
