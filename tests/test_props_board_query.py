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


def test_bar_clear_keeps_only_games_four_past_the_line():
    rows = [
        _row(
            player="Flagg",
            prop="Pts+Rebs+Asts",
            line=34.5,
            l5_avg=58.2,
            actual_series=[60, 63, 61, 44, 63, 45],
        ),
        _row(
            player="Holiday",
            prop="Pts+Rebs+Asts",
            line=14.5,
            l5_avg=23.4,
            actual_series=[30, 21, 21, 22, 23],
        ),
        _row(
            player="Merrill",
            prop="Pts+Rebs+Asts",
            line=9.5,
            l5_avg=20.6,
            actual_series=[17, 24, 20, 12, 30],
        ),
        _row(
            player="Mitchell",
            prop="Points",
            line=17.5,
            l5_avg=27.8,
            actual_series=[42, 24, 34, 21, 18],
        ),
        _row(
            player="UnderFar",
            prop="Points",
            dir="UNDER",
            line=20.5,
            l5_avg=12,
            l5_over=0,
            l5_under=5,
            actual_series=[14, 12, 11, 15, 10],
        ),
        _row(
            player="UnderClose",
            prop="Points",
            dir="UNDER",
            line=20.5,
            l5_avg=16,
            l5_over=0,
            l5_under=5,
            actual_series=[18, 15, 14, 16, 17],
        ),
    ]
    cfg = {"sports": {"nba": {"groups": [{"name": "Scoring", "props": ["Points", "Pts+Rebs+Asts"]}]}}}
    out = query_board(
        rows,
        "nba",
        cfg,
        {"tab": "Goblin", "group": "0", "bar_clear": "1", "page": "1", "page_size": "75", "sort": "player", "sort_dir": "asc"},
    )
    assert [r["player"] for r in out["rows"]] == ["Flagg", "Holiday", "UnderFar"]
    assert out["total"] == 3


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
