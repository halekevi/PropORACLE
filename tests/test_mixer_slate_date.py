"""Ticket pool stays on the slate date. A leftover card says so."""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from combined_slate_tickets import (  # noqa: E402
    CORE_PIPELINE_RECIPES,
    extra_match_dates_for_sport,
)
from utils.tickets_render import stale_card_banner  # noqa: E402


def test_nfl_and_cfb_ticket_pool_is_the_slate_date_only():
    args = SimpleNamespace(date="2026-12-09")
    assert extra_match_dates_for_sport("NFL", args) == []
    assert extra_match_dates_for_sport("NFL1Q", args) == []
    assert extra_match_dates_for_sport("CFB", args) == []
    assert extra_match_dates_for_sport("CFB1H", args) == []


def test_cbb_has_its_own_core_slips():
    labels = [r["label"] for r in CORE_PIPELINE_RECIPES["CBB"]]
    assert "Core Flex 3" in labels
    assert "Core Power 2" in labels


def test_stale_card_banner_names_the_old_date():
    # Wednesday 11PM ET: the live slate is Thursday.
    now = datetime(2026, 12, 9, 4, 12, tzinfo=ZoneInfo("UTC"))  # 11:12 PM ET Dec 8
    note = stale_card_banner(
        "2026-12-08",
        "2026-12-08 17:31:49",
        now=now,
    )
    assert "No slate for 2026-12-09" in note
    assert "2026-12-08" in note
    assert "as of 2026-12-08 17:31:49" in note
    assert stale_card_banner("2026-12-09", now=now) == ""
