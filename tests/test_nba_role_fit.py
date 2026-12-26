from utils.nba_role_fit import ROLE_RANK_MIN, role_fit_under


def test_listed_pg_assists_out(monkeypatch):
    row = {"player": "Test Guard", "team": "BOS", "prop": "Assists", "pos": "PG", "game_date": "2026-11-01"}
    got = role_fit_under(row)
    assert got["aligned"] is False
    assert got["why"] == "listed_pg_primary"


def test_rank_floor():
    assert ROLE_RANK_MIN == 4
