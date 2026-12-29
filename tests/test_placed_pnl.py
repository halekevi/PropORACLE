"""Personal P&L for placed slips (N-correct only)."""

import json

from ui_runner.placed_pnl import (
    load_grades,
    parse_n_correct,
    settle_snapshot,
    snapshot_from_custom,
    snapshot_from_ticket,
    summarize,
    ticket_fingerprint,
)


def _power_ticket():
    return {
        "web_group_name": "X-Sport Goblin-100 Power 3",
        "power_payout": 2.0,
        "display_min_x": 2.0,
        "payout": {"n_correct": {"3": 2.0}, "sweep_payout": 99.0, "first_place": 99.0},
        "legs": [
            {"player": "A", "prop_type": "Points", "line": 10.5, "direction": "OVER", "pick_type": "Goblin"},
            {"player": "B", "prop_type": "Points", "line": 8.5, "direction": "OVER", "pick_type": "Goblin"},
            {"player": "C", "prop_type": "Assists", "line": 2.5, "direction": "OVER", "pick_type": "Goblin"},
        ],
    }


def test_fingerprint_sorts():
    fp = ticket_fingerprint(_power_ticket()["legs"][::-1])
    assert fp.startswith("a|points|10.5|OVER")


def test_snapshot_ignores_first_place():
    snap = snapshot_from_ticket(_power_ticket(), group_name="X-Sport Goblin-100 Power 3", stake=20)
    assert snap["product"] == "Power"
    assert snap["n_correct"] == {"3": 2.0}
    assert 99.0 not in snap["n_correct"].values()


def test_power_win_and_loss():
    snap = snapshot_from_ticket(_power_ticket(), group_name="Power 3", stake=20)
    grades = {
        ("a", "points", "10.50", "OVER"): "HIT",
        ("b", "points", "8.50", "OVER"): "HIT",
        ("c", "assists", "2.50", "OVER"): "HIT",
    }
    win = settle_snapshot(snap, fingerprint=snap["fingerprint"], slate_date="2026-08-28", stake=20, grades=grades)
    assert win["result"] == "WIN"
    assert win["multiplier"] == 2.0
    assert win["net"] == 20.0
    grades[("c", "assists", "2.50", "OVER")] = "MISS"
    loss = settle_snapshot(snap, fingerprint=snap["fingerprint"], slate_date="2026-08-28", stake=20, grades=grades)
    assert loss["result"] == "LOSS"
    assert loss["net"] == -20.0


def test_flex_partial_cash():
    ticket = {
        "flex_payout": 0.5,
        "payout": {"n_correct": {"3": 1.7, "2": 0.5}},
        "legs": _power_ticket()["legs"],
    }
    snap = snapshot_from_ticket(ticket, group_name="Goblin-100 Flex 3", stake=20)
    assert snap["product"] == "Flex"
    grades = {
        ("a", "points", "10.50", "OVER"): "HIT",
        ("b", "points", "8.50", "OVER"): "HIT",
        ("c", "assists", "2.50", "OVER"): "MISS",
    }
    cash = settle_snapshot(snap, fingerprint="x", slate_date="2026-08-28", stake=20, grades=grades)
    assert cash["result"] == "CASH"
    assert cash["multiplier"] == 0.5
    assert cash["net"] == -10.0


def test_box_actual_grades_abbreviated_off_board_leg(tmp_path):
    day = "2026-12-19"
    folder = tmp_path / "data" / "box_actuals" / day
    folder.mkdir(parents=True)
    (folder / f"actuals_nba2q_{day}.csv").write_text(
        "player,prop_type,actual\nJrue Holiday,Two Pointers Attempted,1\n",
        encoding="utf-8",
    )
    (folder / f"actuals_nba_{day}.csv").write_text(
        "player,prop_type,actual\n"
        "Jrue Holiday,Two Pointers Attempted,7\n"
        "Tre Jones,Points,23\n"
        "Tre Jones,Pts+Asts,28\n"
        "Tyus Jones,Dunks,0\n",
        encoding="utf-8",
    )
    (folder / f"actuals_cbb_{day}.csv").write_text(
        "player,prop_type,actual\nTyler Jones,Points,18\n",
        encoding="utf-8",
    )
    grades = load_grades(day, root=tmp_path)
    snap = {
        "group_name": "MANUAL Power",
        "product": "Power",
        "n_legs": 2,
        "n_correct": {"2": 3.0},
        "display_min_x": 3.0,
        "legs": [
            {
                "player": "J. Holiday",
                "prop_type": "2-PT Attempted",
                "line": 4,
                "direction": "OVER",
                "sport": "NBA",
                "pick_type": "Standard",
            },
            {
                "player": "T. Jones",
                "prop_type": "Points",
                "line": 10.5,
                "direction": "OVER",
                "sport": "NBA",
                "pick_type": "Standard",
            },
        ],
    }
    row = settle_snapshot(snap, fingerprint="holiday", slate_date=day, stake=20, grades=grades, root=tmp_path)
    assert row["legs"] == ["HIT", "HIT"]
    assert row["result"] == "WIN"
    assert row["net"] == 40.0
    bare = settle_snapshot(
        {
            **snap,
            "legs": [
                {
                    "player": "Jrue Holiday",
                    "prop_type": "Two Pointers Attempted",
                    "line": 4,
                    "direction": "OVER",
                    "pick_type": "Standard",
                },
                {
                    "player": "Tre Jones",
                    "prop_type": "Pts+Asts",
                    "line": 15.5,
                    "direction": "OVER",
                    "pick_type": "Standard",
                },
            ],
        },
        fingerprint="holiday-bare",
        slate_date=day,
        stake=20,
        grades=grades,
        root=tmp_path,
    )
    assert bare["legs"] == ["HIT", "HIT"]
    assert bare["result"] == "WIN"


def test_manual_result_settles_off_board_leg():
    snap = snapshot_from_ticket(_power_ticket(), group_name="Power 3", stake=20)
    snap["legs"][2]["manual_result"] = "HIT"
    grades = {
        ("a", "points", "10.50", "OVER"): "HIT",
        ("b", "points", "8.50", "OVER"): "HIT",
    }
    win = settle_snapshot(snap, fingerprint="x", slate_date="2026-12-19", stake=20, grades=grades)
    assert win["result"] == "WIN"
    assert win["legs"][2] == "HIT"
    assert win["picks"][2]["manual_result"] == "HIT"


def test_pending_and_summary():
    snap = snapshot_from_ticket(_power_ticket(), group_name="Power 3", stake=20)
    pending = settle_snapshot(snap, fingerprint="x", slate_date="2026-08-28", stake=20, grades={})
    assert pending["status"] == "pending"
    assert pending["payout_text"] == "3 correct 2x"
    assert pending["quoted_x"] == 2.0
    win_grades = {
        ("a", "points", "10.50", "OVER"): "HIT",
        ("b", "points", "8.50", "OVER"): "HIT",
        ("c", "assists", "2.50", "OVER"): "HIT",
    }
    win = settle_snapshot(snap, fingerprint="x", slate_date="2026-08-28", stake=20, grades=win_grades)
    s = summarize([pending, win])
    assert s["pending"] == 1
    assert s["wins"] == 1
    assert s["staked"] == 40.0
    assert s["staked_pending"] == 20.0
    assert s["roi_pct"] == 100.0


def test_no_snapshot_stays_pending():
    grades = {
        ("a", "points", "10.50", "OVER"): "HIT",
        ("b", "points", "8.50", "OVER"): "HIT",
        ("c", "assists", "2.50", "OVER"): "HIT",
    }
    fp = ticket_fingerprint(_power_ticket()["legs"])
    row = settle_snapshot(None, fingerprint=fp, slate_date="2026-08-28", stake=20, grades=grades)
    assert row["status"] == "pending"
    assert row["result"] == "PENDING"
    assert row["net"] is None


def test_flex_custom_fingerprint_differs_from_power():
    legs = _power_ticket()["legs"]
    power = snapshot_from_custom(legs, product="Power", n_correct={"3": 2.0}, stake=20)
    flex = snapshot_from_custom(legs, product="Flex", n_correct={"3": 2.0, "2": 1.0}, stake=20)
    assert power["fingerprint"] == ticket_fingerprint(legs)
    assert flex["fingerprint"] == power["fingerprint"] + ";flex"


def test_realized_cashout_keeps_prizepicks_return():
    legs = _power_ticket()["legs"]
    for leg in legs:
        leg["manual_result"] = "MISS"
    snap = snapshot_from_custom(legs, product="Power", n_correct={"3": 6.0}, stake=50)
    snap["realized_result"] = "cashed_out"
    snap["realized_returned"] = 46.22
    row = settle_snapshot(snap, fingerprint=snap["fingerprint"], slate_date="2026-11-02", stake=50, grades={})
    assert row["result"] == "LOSS"
    assert row["returned"] == 46.22
    assert row["net"] == -3.78
    assert row["legs"] == ["MISS", "MISS", "MISS"]


def test_realized_refund_returns_stake():
    legs = _power_ticket()["legs"]
    for leg in legs:
        leg["manual_result"] = "HIT"
    snap = snapshot_from_custom(legs, product="Flex", n_correct={"3": 25.0}, stake=20)
    snap["realized_result"] = "refunded"
    snap["realized_returned"] = 20
    row = settle_snapshot(snap, fingerprint=snap["fingerprint"], slate_date="2026-12-02", stake=20, grades={})
    assert row["result"] == "REFUND"
    assert row["net"] == 0.0
    assert row["returned"] == 20.0


def test_custom_snapshot_drops_first_place():
    legs = _power_ticket()["legs"]
    snap = snapshot_from_custom(
        legs,
        product="Power",
        n_correct={"3": 2.0, "first_place": 99.0, "sweep_payout": 50},
        stake=20,
    )
    assert snap["product"] == "Power"
    assert snap["n_correct"] == {"3": 2.0}
    assert parse_n_correct({"first_place": 37.5}) == {}


def test_flex_haircut_without_quote_stays_pending(tmp_path):
    """Goblin-adjusted flex_payout 0.35 must not settle a Flex win."""
    ticket = {
        "flex_payout": 0.35,
        "power_payout": 0.7,
        "base_power_payout": 6.0,
        "legs": _power_ticket()["legs"],
    }
    snap = snapshot_from_ticket(ticket, group_name="NBA Core Flex 3 #1", stake=20)
    assert snap["product"] == "Flex"
    grades = {
        ("a", "points", "10.50", "OVER"): "HIT",
        ("b", "points", "8.50", "OVER"): "HIT",
        ("c", "assists", "2.50", "OVER"): "HIT",
    }
    row = settle_snapshot(
        snap,
        fingerprint=snap["fingerprint"],
        slate_date="2026-12-10",
        stake=20,
        grades=grades,
        root=tmp_path,
    )
    assert row["status"] == "pending"
    assert row["net"] is None
    assert row["multiplier"] is None


def test_power_base_table_settles_only_when_all_standard(tmp_path):
    std_legs = [
        {**leg, "pick_type": "Standard"}
        for leg in _power_ticket()["legs"][:2]
    ]
    ticket = {
        "power_payout": 0.48,
        "base_power_payout": 3.0,
        "legs": std_legs,
    }
    snap = snapshot_from_ticket(ticket, group_name="NBA Core Power 2 #1", stake=20)
    grades = {
        ("a", "points", "10.50", "OVER"): "HIT",
        ("b", "points", "8.50", "OVER"): "HIT",
    }
    win = settle_snapshot(
        snap,
        fingerprint=snap["fingerprint"],
        slate_date="2026-12-10",
        stake=20,
        grades=grades,
        root=tmp_path,
    )
    assert win["result"] == "WIN"
    assert win["multiplier"] == 3.0
    assert win["net"] == 40.0


def test_goblin_power_without_quote_stays_pending(tmp_path):
    ticket = {
        "power_payout": 2.33,
        "base_power_payout": 6.0,
        "legs": _power_ticket()["legs"],
    }
    snap = snapshot_from_ticket(ticket, group_name="NBA1Q 3-Leg Goblin OVER", stake=20)
    grades = {
        ("a", "points", "10.50", "OVER"): "HIT",
        ("b", "points", "8.50", "OVER"): "HIT",
        ("c", "assists", "2.50", "OVER"): "HIT",
    }
    row = settle_snapshot(
        snap,
        fingerprint=snap["fingerprint"],
        slate_date="2026-12-10",
        stake=20,
        grades=grades,
        root=tmp_path,
    )
    assert row["status"] == "pending"
    assert row["net"] is None
    assert row["multiplier"] is None


def test_manual_slip_matches_snake_case_and_dnp_void(tmp_path):
    grade_dir = tmp_path / "ui_runner" / "templates"
    grade_dir.mkdir(parents=True)
    (grade_dir / "graded_props_2026-12-13.json").write_text(
        json.dumps(
            {
                "props": [
                    {
                        "sport": "NFL",
                        "player": "Kaelon Black",
                        "prop": "rushing_yards",
                        "line": "19.5",
                        "direction": "OVER",
                        "actual_value": "54.0",
                        "result": "HIT",
                    },
                    {
                        "sport": "NFL",
                        "player": "Tank Dell",
                        "prop": "receiving_yards",
                        "line": "14.5",
                        "direction": "OVER",
                        "actual_value": "30.0",
                        "result": "HIT",
                    },
                    {
                        "sport": "CFB",
                        "player": "Tayven Jackson",
                        "prop": "Pass Yards",
                        "line": "124.5",
                        "direction": "OVER",
                        "actual_value": "",
                        "result": "VOID",
                        "void_reason": "NOT_ON_GAME_ROSTER",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    grades = load_grades("2026-12-13", root=tmp_path)
    snap = snapshot_from_custom(
        [
            {"player": "Kaelon Black", "prop_type": "Rushing Yards", "line": 4.5, "direction": "OVER", "sport": "NFL"},
            {"player": "Tank Dell", "prop_type": "Receiving Yards", "line": 14.5, "direction": "OVER", "sport": "NFL"},
            {"player": "Tayven Jackson", "prop_type": "Pass Yards", "line": 12.5, "direction": "OVER", "sport": "CFB"},
        ],
        product="Power",
        n_correct={"2": 2.0, "3": 2.3},
        stake=6,
    )
    row = settle_snapshot(
        snap,
        fingerprint=snap["fingerprint"],
        slate_date="2026-12-13",
        stake=6,
        grades=grades,
        root=tmp_path,
    )
    assert row["legs"] == ["HIT", "HIT", "VOID"]
    assert row["result"] == "WIN"
    assert row["status"] != "pending"


def _two_leg_snap():
    return snapshot_from_custom(
        [
            {"player": "A", "prop_type": "Points", "line": 10.5, "direction": "OVER"},
            {"player": "B", "prop_type": "Rebounds", "line": 1.5, "direction": "OVER"},
        ],
        product="Power",
        n_correct={"2": 3.0},
        stake=20,
    )


def test_day_before_grades_need_every_leg():
    """Tonight's slip must not take a HIT from a player's game the night before."""
    snap = _two_leg_snap()
    books = {
        "2026-12-28": {},
        "2026-12-27": {("a", "points", "10.50", "OVER"): "HIT"},
    }
    row = settle_snapshot(
        snap, fingerprint=snap["fingerprint"], slate_date="2026-12-28", stake=20, loader=lambda d: books[d]
    )
    assert row["legs"] == ["PENDING", "PENDING"]
    assert row["status"] == "pending"

    # A slip dated after midnight whose legs are all on yesterday's board still settles.
    books["2026-12-27"][("b", "rebounds", "1.50", "OVER")] = "HIT"
    row = settle_snapshot(
        snap, fingerprint=snap["fingerprint"], slate_date="2026-12-28", stake=20, loader=lambda d: books[d]
    )
    assert row["legs"] == ["HIT", "HIT"]
    assert row["result"] == "WIN"


def test_hand_graded_slip_reads_no_grade_files():
    snap = _two_leg_snap()
    for leg in snap["legs"]:
        leg["manual_result"] = "HIT"

    def _no_load(day):
        raise AssertionError(f"grades loaded for {day}")

    row = settle_snapshot(snap, fingerprint=snap["fingerprint"], slate_date="2026-12-20", stake=20, loader=_no_load)
    assert row["result"] == "WIN"
    assert row["net"] == 40.0


def test_grade_cache_reads_each_date_once(tmp_path, monkeypatch):
    from ui_runner import placed_pnl

    calls = []

    def _fake_load(day, *, root=None):
        calls.append(day)
        return placed_pnl.GradeBook()

    monkeypatch.setattr(placed_pnl, "load_grades", _fake_load)
    cache = placed_pnl.GradeCache(root=tmp_path, keep=2)
    for day in ("2026-12-27", "2026-12-27", "2026-12-26", "2026-12-27"):
        cache(day)
    assert calls == ["2026-12-27", "2026-12-26"]
    cache("2026-12-25")  # third date pushes out the oldest-used one
    cache("2026-12-26")
    assert calls == ["2026-12-27", "2026-12-26", "2026-12-25", "2026-12-26"]


def test_load_grades_skips_box_files_already_merged(tmp_path, monkeypatch):
    from ui_runner import placed_pnl

    day = "2026-12-19"
    folder = tmp_path / "data" / "box_actuals" / day
    folder.mkdir(parents=True)
    box = folder / f"actuals_nba_{day}.csv"
    box.write_text("player,prop_type,actual\nTre Jones,Points,23\n", encoding="utf-8")

    merges = []
    real_merge = placed_pnl._merge_box_actuals

    def _counted(book, root, date, paths=None):
        merges.append(date)
        return real_merge(book, root, date, paths)

    monkeypatch.setattr(placed_pnl, "_merge_box_actuals", _counted)
    first = load_grades(day, root=tmp_path)
    second = load_grades(day, root=tmp_path)
    assert merges == [day]
    assert second.actuals[("tre jones", "points", "nba")] == 23.0
    assert first is second

    # A rewritten box file is read again.
    box.write_text("player,prop_type,actual\nTre Jones,Points,31\nTre Jones,Assists,9\n", encoding="utf-8")
    third = load_grades(day, root=tmp_path)
    assert merges == [day, day]
    assert third.actuals[("tre jones", "points", "nba")] == 31.0
