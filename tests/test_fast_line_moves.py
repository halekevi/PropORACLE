"""Moved lines reach the board before rescoring, and the board says what moved."""

import sqlite3

from utils.line_moves import build_line_moves, stamp_line_moves
from utils.props_board_query import query_board
from utils.slate_line_patch import patch_rows

GAMES = [10.0, 12.0, 7.0, 12.0, 12.0, 18.0, 12.0, 12.0, 9.0, 12.0]


def _row(pick="Standard", line=12.5, side="UNDER", **kw):
    row = {
        "player": "Ausar Thompson", "prop": "Points", "pick_type": pick, "line": line, "dir": side,
        "projection": 11.14, "l5_avg": 10.6, "actual_series": list(GAMES), "tier": "D", "ml_prob": 0.5,
        "projection_id": "1", "game_date": "2026-12-30", "sport": "NBA",
    }
    row.update(kw)
    return row


def _offer(line, pick="Standard", player="Ausar Thompson", prop="Points", pid="9"):
    return {"player": player, "prop_type": prop, "pick_type": pick, "line": line, "projection_id": pid}


def test_moved_line_is_repriced_from_the_same_games():
    board = [_row(), _row("Goblin", 9.5, "OVER")]
    rows, info = patch_rows(board, [_offer(11.5), _offer(9.5, "Goblin", pid="1")])
    std = next(r for r in rows if r["pick_type"] == "Standard")
    assert info["ok"] and info["repriced"] == 1 and info["kept"] == 1
    assert (std["line"], std["dir"]) == (11.5, "UNDER")
    assert (std["l5_under"], std["l5_over"], std["l10_under"], std["l10_over"]) == (2, 3, 3, 7)
    assert std["edge"] == 0.9
    assert std["score_pending"] is True and "tier" not in std and "ml_prob" not in std
    goblin = next(r for r in rows if r["pick_type"] == "Goblin")
    assert goblin["tier"] == "D" and goblin["standard_line"] == 11.5
    assert board[0]["line"] == 12.5


def test_side_flips_when_the_line_crosses_the_projection():
    rows, _ = patch_rows([_row()], [_offer(10.5)])
    assert rows[0]["dir"] == "OVER"


def test_pulled_prop_leaves_the_board_and_new_market_waits():
    board = [_row(), _row(prop="FG Attempted", line=6.5)]
    rows, info = patch_rows(board, [_offer(12.5), _offer(3.5, prop="Steals")])
    assert [r["prop"] for r in rows] == ["Points"]
    assert info["removed"] == 1 and info["waiting_for_full_run"] == 1


def test_partial_fetch_is_refused():
    board = [_row(player=f"P{i}") for i in range(10)]
    rows, info = patch_rows(board, [_offer(11.5, player="P1")])
    assert not info["ok"] and rows is board


def test_accents_do_not_hide_a_player():
    rows, info = patch_rows([_row(player="Alperen Şengün")], [_offer(12.5, player="Alperen Sengun")])
    assert info["kept"] == 1 and len(rows) == 1


def _db(tmp_path, prints):
    db = tmp_path / "line_history.db"
    with sqlite3.connect(db) as conn:
        conn.execute(
            "CREATE TABLE line_history (sport, game_date, player, prop_type, line, fetched_at, pick_type)"
        )
        conn.executemany("INSERT INTO line_history VALUES (?,?,?,?,?,?,'Standard')", prints)
    return db


def test_move_is_first_line_to_latest_with_the_time_it_changed(tmp_path):
    d = "2026-12-30"
    a, b, c = f"{d}T01:06:33-05:00", f"{d}T09:11:48-05:00", f"{d}T13:10:00-05:00"
    db = _db(tmp_path, [
        ("NBA", d, "Ausar Thompson", "Points", "12.5", a),
        ("NBA", d, "Ausar Thompson", "Points", "11.5", b),
        ("NBA", d, "Ausar Thompson", "Points", "11.5", c),
        ("NBA", d, "Round Trip", "Points", "5.5", a),
        ("NBA", d, "Round Trip", "Points", "6.5", b),
        ("NBA", d, "Round Trip", "Points", "5.5", c),
        ("NBA", d, "Pulled Player", "Points", "5.5", a),
        ("NBA", d, "Pulled Player", "Points", "6.5", b),
    ])
    moves = build_line_moves(db, d)
    assert list(moves.values()) == [{"from": 12.5, "to": 11.5, "from_at": a, "at": b}]

    rows = [_row(line=11.5), _row(line=12.5), _row("Goblin", 9.5, "OVER")]
    assert stamp_line_moves(rows, moves) == 3
    assert rows[0]["line_move"]["broke"] == {"side": "UNDER", "hits": 2}
    assert "behind" not in rows[0]["line_move"] and rows[1]["line_move"]["behind"] is True
    assert rows[2]["line_move"]["standard"] is True and "broke" not in rows[2]["line_move"]


def test_line_moved_filter():
    moved = _row(line_move={"from": 12.5, "to": 11.5})
    out = query_board([moved, _row(player="B")], "nba", {}, {"tab": "Standard", "line_moved": "1"})
    assert [r["player"] for r in out["rows"]] == ["Ausar Thompson"]
    assert out["rows"][0]["line_move"]["from"] == 12.5
