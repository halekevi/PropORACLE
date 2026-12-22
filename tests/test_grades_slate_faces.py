from utils.grades_slate_faces import build_slate_faces, face_of, sport_group


def _row(**kw):
    base = {
        "sport": "NBA",
        "pick_type": "Goblin",
        "direction": "OVER",
        "tier": "A",
        "def_tier": "Weak",
        "player": "P1",
        "team": "AAA",
        "prop": "Points",
        "result": "HIT",
    }
    base.update(kw)
    return base


def test_face_and_sport_group():
    assert face_of(_row()) == "Goblin OVER"
    assert face_of(_row(pick_type="Standard", direction="UNDER")) == "Standard UNDER"
    assert face_of(_row(pick_type="Demon", direction="UNDER")) is None
    assert sport_group("NBA1Q") == "NBA"
    assert sport_group("WNBA1H") == "WNBA"
    assert sport_group("Tennis") == "TENNIS"


def test_only_decided_rows_count_and_period_slates_roll_up():
    rows = [
        _row(),
        _row(result="MISS"),
        _row(result="VOID"),
        _row(result="PUSH"),
        _row(sport="NBA1Q", tier="B"),
        _row(pick_type="Standard", direction="UNDER", tier="C", result="MISS"),
    ]
    out = build_slate_faces(rows)
    nba = out["sports"]["NBA"]
    assert nba["totals"]["Goblin OVER"] == [2, 3]
    assert nba["totals"]["All"] == [2, 4]
    assert nba["matrix"]["Goblin OVER"] == {"A": [1, 2], "B": [1, 1]}
    assert nba["matrix"]["Standard UNDER"] == {"C": [0, 1]}
    assert nba["def_tier"]["Goblin OVER"]["Weak"]["A"] == [1, 2]
    assert out["sports"]["ALL"]["totals"]["All"] == [2, 4]


def test_players_need_min_decided():
    rows = [_row(player="Busy") for _ in range(4)] + [_row(player="Quiet")]
    players = build_slate_faces(rows)["sports"]["NBA"]["players"]["Goblin OVER"]
    assert players == [["Busy", "AAA", 4, 4]]
