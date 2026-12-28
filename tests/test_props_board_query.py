"""Props Board server query keeps board columns and pages filtered rows."""

from utils.props_board_query import query_board, trim_board_row


def _row(**kwargs):
    base = {
        "player": "A",
        "prop": "Points",
        "pick_type": "Goblin",
        "dir": "OVER",
        "line": 10.5,
        "l5_avg": 14,
        "l5_over": 5,
        "l10_over": 8,
        "l10_games_played": 10,
        "stat_g1": 12,
        "actual_series": [1, 2, 3],
        "image_url": "https://example.test/x.png",
        "sport": "NBA",
    }
    base.update(kwargs)
    return base


def test_trim_drops_game_cols_and_caps_series():
    slim = trim_board_row(_row(actual_series=list(range(20))))
    assert "stat_g1" not in slim
    assert slim["actual_series"] == list(range(10))
    assert slim["image_url"] == "https://example.test/x.png"
    assert slim["player"] == "A"
    assert slim["l5_over"] == 5


def test_query_filters_pages_and_marks_multi():
    rows = [
        _row(player="A", line=10.5, l5_avg=16),
        _row(player="A", line=12.5, l5_avg=16),
        _row(player="B", pick_type="Standard", l5_over=5),
        _row(player="C", l5_over=4, l5_avg=11),
    ]
    cfg = {"sports": {"nba": {"groups": [{"name": "Scoring", "props": ["Points"]}]}}}
    out = query_board(
        rows,
        "nba",
        cfg,
        {"tab": "Goblin", "group": "0", "l5_5": "1", "page": "1", "page_size": "1", "sort": "gap", "sort_dir": "desc"},
    )
    assert out["total"] == 2
    assert out["pages"] == 2
    assert len(out["rows"]) == 1
    assert out["rows"][0]["pb_multi"] is True
    assert out["facets"]["tabs"]["standard"] == 1
    assert "stat_g1" not in out["rows"][0]


def test_lowest_goblin_keeps_one_line_per_player_prop():
    rows = [
        _row(player="A", prop="Points", line=18.5, l5_avg=22),
        _row(player="A", prop="Points", line=12.5, l5_avg=22),
        _row(player="A", prop="Rebounds", line=6.5, l5_avg=9),
        _row(player="A", prop="Rebounds", line=4.5, l5_avg=9),
        _row(player="B", prop="Points", line=20.5, l5_avg=24),
        _row(player="C", prop="Points", pick_type="Standard", line=15.5, l5_avg=18),
    ]
    cfg = {"sports": {"nba": {"groups": [{"name": "Scoring", "props": ["Points", "Rebounds"]}]}}}
    out = query_board(
        rows,
        "nba",
        cfg,
        {
            "tab": "Goblin",
            "group": "0",
            "lowest_goblin": "1",
            "page": "1",
            "page_size": "75",
            "sort": "player",
            "sort_dir": "asc",
        },
    )
    got = {(r["player"], r["prop"], r["line"]) for r in out["rows"]}
    assert got == {("A", "Points", 12.5), ("A", "Rebounds", 4.5), ("B", "Points", 20.5)}
    assert out["total"] == 3
    assert all(r["pb_multi"] is (r["player"] == "A") for r in out["rows"])
