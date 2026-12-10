"""Canonical board EV shared by Tickets + Payout."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

from combined_slate_tickets import compute_ticket_ev  # noqa: E402
from utils.ticket_ev_tiers import ticket_board_ev  # noqa: E402


def test_ticket_board_ev_prefers_payout_over_ev_power():
    # Live bug: STRONG slip showed 0.55 on Tickets (payout.ev) and 0.14 on Payout (ev_power).
    t = {
        "ev_power": 0.142,
        "est_ev": 0.20,
        "payout": {"ev": 0.552, "recommendation": "STRONG"},
    }
    assert ticket_board_ev(t) == pytest.approx(0.552)


def test_ticket_board_ev_falls_back_without_payout_block():
    assert ticket_board_ev({"est_ev": 0.33, "ev_power": 0.11}) == pytest.approx(0.33)
    assert ticket_board_ev({"ev_power": 0.11}) == pytest.approx(0.11)
    assert ticket_board_ev({}) is None


def test_flex_ev_subtracts_stake_not_p_lose():
    legs = [
        {"pick_type": "standard", "line_distance": 0, "hit_prob": 0.5},
        {"pick_type": "standard", "line_distance": 0, "hit_prob": 0.5},
        {"pick_type": "standard", "line_distance": 0, "hit_prob": 0.5},
    ]
    result = compute_ticket_ev(legs, "flex", 3)
    p_all = float(result["p_all_win"])
    p_miss = float(result["p_miss_1"])
    sweep = float(result["sweep_payout_x"])
    floor = float(result["min_payout_x"])
    expected = (p_all * sweep) + (p_miss * floor) - 1.0
    assert result["ev"] == pytest.approx(expected, abs=1e-4)
    # Old bug subtracted p_lose instead of 1.0 and inflated Flex EV.
    p_lose = float(result["p_lose"])
    wrong = (p_all * sweep) + (p_miss * floor) - p_lose
    assert abs(result["ev"] - wrong) > 0.05
