from utils.income_ticket_views import (
    break_even_rate,
    card_quoted_x,
    card_track_for_group,
    gated_leg_rows,
    sport_bucket,
    views_from_settled,
)


def test_card_track_keeps_g100_and_mixer_off_shadows():
    assert card_track_for_group("X-Sport Goblin-100 Power 3") == "goblin100"
    assert card_track_for_group("NBA Core Flex 3 #1") == "mixer"
    assert card_track_for_group("NBA1Q 2-Leg Goblin OVER") == "mixer"
    assert card_track_for_group("STRONG 3-Leg") == "mixer"
    assert card_track_for_group("YOLO Power 4") is None
    assert card_track_for_group("Probability Ladder · CFB · Stack70") is None


def test_card_quoted_x_uses_all_hit_audit_not_haircut():
    ticket = {
        "power_payout": 0.7,
        "flex_payout": 0.35,
        "payout": {
            "payout": 0.5,
            "audit_all_hit_x": 3.0,
            "sweep_payout": 25.0,
            "first_place": 25.0,
        },
    }
    assert card_quoted_x(ticket, 3) == 3.0
    ticket["payout"]["n_correct"] = {"3": 2.8, "first_place": 25.0}
    assert card_quoted_x(ticket, 3) == 2.8


def test_mixed_sport_bucket():
    assert sport_bucket([{"sport": "NBA"}, {"sport": "NBA"}]) == "NBA"
    assert sport_bucket([{"sport": "NBA"}, {"sport": "NFL"}]) == "Mixed"


def test_break_even_uses_quoted_payout():
    # 2-leg at 3x needs about 57.7% per independent leg.
    assert abs(break_even_rate(3.0, 2) - (3.0 ** -0.5)) < 1e-9
    assert break_even_rate(1.0, 2) is None


def test_views_roll_sport_and_track():
    settled = [
        {
            "slate_date": "2026-12-19",
            "status": "win",
            "result": "WIN",
            "stake": 10,
            "net": 5,
            "track": "goblin100",
            "picks": [{"sport": "NBA"}, {"sport": "NBA"}],
        },
        {
            "slate_date": "2026-12-19",
            "status": "loss",
            "result": "LOSS",
            "stake": 10,
            "net": -10,
            "track": "mixer",
            "picks": [{"sport": "NBA"}, {"sport": "NFL"}],
        },
        {
            "slate_date": "2026-12-19",
            "status": "pending",
            "result": "PENDING",
            "stake": 10,
            "net": None,
            "track": "mixer",
            "picks": [{"sport": "CFB"}],
        },
    ]
    rolled = views_from_settled(settled, stake_fallback=10, track_for=lambda r: r["track"])
    sports = {r["sport"]: r for r in rolled["sport_daily"]}
    assert sports["NBA"]["net"] == 5
    assert sports["Mixed"]["net"] == -10
    assert "CFB" not in sports
    tracks = {r["track"]: r for r in rolled["track_daily"]}
    assert tracks["goblin100"]["tickets"] == 1
    assert tracks["mixer"]["tickets"] == 1


def test_gated_legs_count_once_and_skip_voids():
    tickets = [
        {
            "fingerprint": "a",
            "quoted_x": 3.0,
            "n_legs": 2,
            "picks": [
                {"player": "A", "prop_type": "Points", "line": 10.5, "direction": "OVER", "sport": "NBA", "pick_type": "Goblin"},
                {"player": "B", "prop_type": "Points", "line": 8.5, "direction": "OVER", "sport": "NBA", "pick_type": "Goblin"},
            ],
        },
        {
            "fingerprint": "b",
            "quoted_x": 3.0,
            "n_legs": 2,
            "picks": [
                {"player": "A", "prop_type": "Points", "line": 10.5, "direction": "OVER", "sport": "NBA", "pick_type": "Goblin"},
                {"player": "C", "prop_type": "Assists", "line": 2.5, "direction": "OVER", "sport": "NBA", "pick_type": "Standard"},
            ],
        },
    ]
    marks = {"a": ["HIT", "VOID"], "b": ["HIT", "MISS"]}
    rows = {(r["sport"], r["face"]): r for r in gated_leg_rows("2026-12-19", tickets, marks)}
    assert rows[("NBA", "Goblin")]["decided"] == 1
    assert rows[("NBA", "Goblin")]["hits"] == 1
    assert rows[("NBA", "Standard")]["hits"] == 0
    assert rows[("NBA", "Standard")]["decided"] == 1
    assert rows[("NBA", "Goblin")]["break_even"] is not None
