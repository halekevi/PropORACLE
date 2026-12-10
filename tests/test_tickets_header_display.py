"""Group header payout and the shared visible-count payload."""

import re

from utils.tickets_render import render_tickets_body_html


def _leg():
    return {
        "sport": "NBA",
        "player": "Scottie Barnes",
        "prop_type": "Points",
        "pick_type": "Goblin",
        "direction": "OVER",
        "line": 25.5,
    }


def _html(group):
    html, _title = render_tickets_body_html(
        {"date": "2026-12-10", "generated_at": "2026-12-10 13:00:00 UTC", "groups": [group]}
    )
    return html


def _group_meta(html: str) -> str:
    match = re.search(r'class="group-meta">(.*?)</span>', html)
    assert match, html[html.find("group-meta") : html.find("group-meta") + 200]
    return match.group(1)


def test_pending_group_header_omits_adjusted_power_and_flex():
    html = _html(
        {
            "group_name": "NBA Core Flex 3 #1",
            "n_legs": 3,
            "power_payout": 0.7,
            "flex_payout": 0.35,
            "tickets": [
                {
                    "ticket_no": 1,
                    "ticket_type": "flex",
                    "power_payout": 0.7,
                    "flex_payout": 0.35,
                    "base_power_payout": 6.0,
                    "est_multiplier": 2.7032,
                    "payout": {
                        "recommendation": "OK",
                        "ev": 2.39,
                        "payout_source": "pending_live",
                        "sweep_payout_x": 0.5,
                    },
                    "legs": [_leg()],
                }
            ],
        }
    )
    meta = _group_meta(html)
    assert meta == "3-leg"
    assert "0.7" not in meta
    assert "0.35" not in meta
    assert "6.00" not in meta
    assert "2.70" not in meta


def test_group_header_shows_n_correct_at_two_decimals():
    html = _html(
        {
            "group_name": "NBA Core Flex 3 #1",
            "n_legs": 3,
            "power_payout": 0.7,
            "flex_payout": 0.35,
            "tickets": [
                {
                    "ticket_no": 1,
                    "ticket_type": "flex",
                    "power_payout": 0.7,
                    "flex_payout": 0.35,
                    "base_power_payout": 6.0,
                    "payout": {
                        "recommendation": "OK",
                        "ev": 0.4,
                        "payout_source": "n_correct_live",
                        "display_min_x": 2.3,
                    },
                    "legs": [_leg()],
                }
            ],
        }
    )
    assert _group_meta(html) == "3-leg &nbsp;·&nbsp; Flex 2.30×"


def test_visible_counts_are_one_payload_for_header_and_tiles():
    html = _html(
        {
            "group_name": "STRONG 3-Leg",
            "n_legs": 3,
            "tickets": [
                {
                    "ticket_no": 1,
                    "payout": {"recommendation": "STRONG", "ev": 0.55},
                    "legs": [_leg()],
                }
            ],
        }
    )
    assert "window.__ticketVisibleCounts" in html
    assert "data-ev" in html
    assert "strongSlips" in html
    assert "__paintTicketSummary" in html
    assert 'data-ev="strong"' in html
