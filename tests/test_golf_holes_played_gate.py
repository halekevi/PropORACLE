"""Holes Played OVER is a dead golf market after correct multi-round grading."""

from utils.golf_keep_gates import (
    golf_list_eligible,
    golf_ticket_eligible,
    is_golf_holes_played,
)


def test_holes_played_over_blocked_on_list_and_tickets():
    row = {
        "sport": "GOLF",
        "prop": "Holes Played",
        "pick_type": "Goblin",
        "side": "OVER",
        "l5_over": 5,
        "l10_over": 8,
    }
    assert is_golf_holes_played(row)
    assert golf_list_eligible(row) is False
    assert golf_ticket_eligible(row) is False


def test_holes_played_under_off_tickets_only():
    row = {
        "sport": "GOLF",
        "prop": "Holes Played",
        "pick_type": "Standard",
        "side": "UNDER",
        "l5_under": 5,
        "l10_under": 8,
    }
    assert golf_list_eligible(row) is True
    assert golf_ticket_eligible(row) is False


def test_strokes_still_ticketable_when_windows_clear():
    row = {
        "sport": "GOLF",
        "prop": "Strokes",
        "pick_type": "Standard",
        "side": "UNDER",
        "l5_under": 5,
        "l10_under": 9,
    }
    assert golf_list_eligible(row) is True
    assert golf_ticket_eligible(row) is True
