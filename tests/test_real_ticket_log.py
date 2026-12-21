from __future__ import annotations

import json
from pathlib import Path

from utils.income_tracks import is_card_track, is_real_ticket_track, row_in_scope
from utils.real_ticket_log import (
    CHECKIN_N,
    append_slip,
    build_slip,
    face_block,
    flex_break_even_leg_rate,
    load_slips,
    power_break_even_leg_rate,
    summarize,
)


def _legs(*faces: str) -> list[dict]:
    out = []
    for i, face in enumerate(faces):
        out.append(
            {
                "player": f"Player {i}",
                "prop_type": "Points",
                "pick_type": face,
                "line": 10.5 + i,
                "direction": "OVER",
                "sport": "NBA",
                "result": "PENDING",
                "season_hit_rate": 0.8,
                "l5_avg": 14.0,
                "l10_avg": 13.0,
            }
        )
    return out


def test_power_break_even_leg_rate():
    # 6-leg 3.25x → (1/3.25)^(1/6) ≈ 0.822
    be = power_break_even_leg_rate(3.25, 6)
    assert be is not None
    assert 0.82 < be < 0.83
    # 5-leg 2.60x → (1/2.60)^(1/5) ≈ 0.826
    # (Paper 85.66% is above this break-even — that is the +EV edge, not the floor.)
    be5 = power_break_even_leg_rate(2.60, 5)
    assert be5 is not None
    assert 0.82 < be5 < 0.83


def test_face_blocks_stay_separate():
    assert face_block(_legs("Goblin", "Goblin", "Goblin")) == "Goblin"
    assert face_block(_legs("Standard", "Standard")) == "Standard"
    assert face_block(_legs("Demon", "Demon")) == "Demon"
    assert face_block(_legs("Goblin", "Standard")) == "mixed_faces"


def test_mixed_face_does_not_assume_payout(tmp_path: Path):
    slip = build_slip(
        date="2026-12-21",
        legs=_legs("Goblin", "Standard", "Goblin"),
        power_or_flex="Power",
        stake=20,
        exact_quoted_payout=None,
        result="pending",
    )
    assert slip["mixed_face"] is True
    assert slip["exact_quoted_payout"] is None
    assert slip["payout_assumed"] is False
    assert "mixed_face_unquoted" in slip["flags"]
    assert slip["break_even_leg_hit_rate"] is None

    # Even if someone passes a quote, payout_assumed stays false (real quote ok)
    quoted = build_slip(
        date="2026-12-21",
        legs=_legs("Goblin", "Standard", "Goblin"),
        power_or_flex="Power",
        stake=20,
        exact_quoted_payout=3.25,
        result="pending",
    )
    assert quoted["exact_quoted_payout"] == 3.25
    assert quoted["payout_assumed"] is False
    assert quoted["break_even_leg_hit_rate"] is not None


def test_duplicate_player_same_date_flag(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("PROPORACLE_DATA_ROOT", str(tmp_path))
    # Point log dir via repo_root
    root = tmp_path
    first = build_slip(
        date="2026-12-21",
        legs=[
            {"player": "A", "prop_type": "Points", "pick_type": "Goblin", "line": 1.5, "direction": "OVER", "sport": "NBA"},
            {"player": "B", "prop_type": "Points", "pick_type": "Goblin", "line": 2.5, "direction": "OVER", "sport": "NBA"},
        ],
        exact_quoted_payout=3.0,
    )
    append_slip(first, repo_root=root)
    second = build_slip(
        date="2026-12-21",
        legs=[
            {"player": "A", "prop_type": "Assists", "pick_type": "Goblin", "line": 3.5, "direction": "OVER", "sport": "NBA"},
            {"player": "C", "prop_type": "Points", "pick_type": "Goblin", "line": 4.5, "direction": "OVER", "sport": "NBA"},
        ],
        exact_quoted_payout=3.0,
        existing=load_slips(root),
    )
    assert "duplicate_player_same_date" in second["flags"]
    assert "A" in second["duplicate_players"]


def test_mixed_sport_flag():
    slip = build_slip(
        date="2026-12-21",
        legs=[
            {"player": "A", "prop_type": "Points", "pick_type": "Goblin", "line": 1.5, "direction": "OVER", "sport": "NBA"},
            {"player": "B", "prop_type": "Pass Yards", "pick_type": "Goblin", "line": 200.5, "direction": "OVER", "sport": "NFL"},
        ],
        exact_quoted_payout=3.0,
    )
    assert slip["sport"] == "MIXED"
    assert "mixed_sport" in slip["flags"]


def test_summary_keeps_face_blocks_apart(tmp_path: Path):
    root = tmp_path
    for face, payout, result, returned in (
        ("Goblin", 3.25, "won", 65.0),
        ("Goblin", 3.25, "lost", 0.0),
        ("Standard", 6.0, "lost", 0.0),
        ("Demon", 10.0, "won", 200.0),
    ):
        slip = build_slip(
            date="2026-12-21",
            legs=_legs(face, face, face, face, face, face) if face != "Standard" else _legs(face, face, face),
            stake=20,
            exact_quoted_payout=payout,
            result=result,
            returned_amount=returned,
            slip_id=f"{face}-{result}-{payout}",
            existing=load_slips(root),
        )
        append_slip(slip, repo_root=root)
    summary = summarize(root)
    assert summary["n_slips"] == 4
    assert "Standard" in summary["blocks"]
    assert "Goblin" in summary["blocks"]
    assert "Demon" in summary["blocks"]
    assert "mixed_faces" in summary["blocks"]
    assert summary["blocks"]["Goblin"]["n"] == 2
    assert summary["blocks"]["Standard"]["n"] == 1
    assert summary["blocks"]["Demon"]["n"] == 1
    # Goblin and Standard must not be merged
    assert summary["blocks"]["Goblin"]["won"] == 1
    assert summary["blocks"]["Standard"]["won"] == 0
    assert summary["checkin_n"] == CHECKIN_N


def test_flex_break_even_uses_slip_ladder():
    # PP 6-pick Flex 25x / 2x / 0.4x breaks even near 0.542 per leg.
    be = flex_break_even_leg_rate({6: 25, 5: 2, 4: 0.4}, 6)
    assert be is not None and 0.53 < be < 0.55
    slip = build_slip(
        date="2026-12-21",
        legs=_legs(*["Standard"] * 6),
        power_or_flex="Flex",
        stake=20,
        result="lost",
        payout_curve={"4": {"multiplier": 0.4}, "5": {"multiplier": 2}, "6": {"multiplier": 25}},
    )
    assert slip["exact_quoted_payout"] == 25
    assert slip["break_even_basis"] == "flex_curve"
    assert abs(slip["break_even_leg_hit_rate"] - be) < 1e-6


def test_refund_returns_stake():
    slip = build_slip(
        date="2026-12-21",
        legs=_legs("Standard", "Standard"),
        stake=20,
        exact_quoted_payout=3.0,
        result="refunded",
        returned_amount=0.0,
    )
    assert slip["returned_amount"] == 20.0


def test_summary_leg_rate_and_gap(tmp_path: Path):
    legs = _legs("Goblin", "Goblin")
    legs[0]["result"] = "HIT"
    legs[1]["result"] = "MISS"
    slip = build_slip(date="2026-12-21", legs=legs, stake=20, exact_quoted_payout=4.0, result="lost", slip_id="g1")
    append_slip(slip, repo_root=tmp_path)
    leaf = summarize(tmp_path)["blocks"]["Goblin"]["by_length"]["2"]
    assert leaf["leg_hit_rate_pct"] == 50.0
    assert leaf["break_even_pct"] == 50.0
    assert leaf["gap_pts"] == 0.0


def test_real_tickets_excluded_from_card():
    assert is_real_ticket_track("real_tickets")
    assert not is_card_track("real_tickets")
    assert not row_in_scope({"track": "real_tickets"}, scope="card")
    assert row_in_scope({"track": "real_tickets"}, scope="real_tickets")
