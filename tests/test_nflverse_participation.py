from datetime import date

import pandas as pd

from utils.nflverse_participation import attach_nflverse_participation, build_participation


def _snap(day, pfr, name, pos, off=0.0, dfn=0.0, team="JAX"):
    return {
        "game_id": f"g{day}", "pfr_game_id": f"{day}0jax", "pfr_player_id": pfr, "player": name,
        "position": pos, "team": team, "offense_pct": off, "defense_pct": dfn,
    }


def _part():
    days = ["20261201", "20261208", "20261215", "20261222", "20261227"]
    snaps = []
    for i, d in enumerate(days):
        snaps.append(_snap(d, "A", "D.J. Moore", "WR", off=[0.1, 0.6, 0.8, 1.0, 0.0][i]))
        snaps.append(_snap(d, "B", "Line Backer", "LB", dfn=0.9))
        snaps.append(_snap(d, "C", "Kick Er", "K"))
    stats = pd.DataFrame([
        {"player_id": "gA", "game_id": "g20261215", "team": "JAX", "targets": 10},
        {"player_id": "gX", "game_id": "g20261215", "team": "JAX", "targets": 30},
        {"player_id": "gX", "game_id": "g20261222", "team": "JAX", "targets": 40},
    ])
    players = pd.DataFrame({"pfr_id": ["A", "B", "C"], "gsis_id": ["gA", "gB", "gC"], "espn_id": [1.0, 2.0, 3.0]})
    return build_participation(pd.DataFrame(snaps), stats, players, date(2026, 12, 27))


def test_l3_uses_games_before_slate():
    p = _part().set_index("pfr_id")
    assert p.loc["A", "snap_pct_L3"] == 80.0
    assert p.loc["A", "target_share_L3"] == 0.125
    assert p.loc["B", "snap_pct_L3"] == 90.0
    assert pd.isna(p.loc["B", "target_share_L3"])
    assert "C" not in p.index


def test_attach_by_id_and_team_name():
    board = pd.DataFrame({
        "player_name": ["Someone Else", "DJ Moore", "DJ Moore + X", "DJ Moore"],
        "espn_athlete_id": [1.0, None, None, None],
        "team": ["JAC", "JAC", "JAC", "JAC"],
        "league": ["NFL", "NFL", "NFL", "NFLP"],
    })
    out = attach_nflverse_participation(board, _part())
    assert out["snap_pct_L3"].iloc[:2].tolist() == [80.0, 80.0]
    assert out["snap_pct_L3"].iloc[2:].isna().all()


def test_nfl_sparkline_follows_season_tape():
    from utils.season_prop_leaders import PlayerSeasonStat, _stamp_sea_from_stat

    stat = PlayerSeasonStat("p", "P", 3, 2.0, (1.0, 2.0, 3.0), ("2026-12-01", "2026-12-08", "2026-12-15"))
    row = {"sport": "NFL", "line": 1.5, "dir": "OVER", "actual_series": [9.0] * 10}
    _stamp_sea_from_stat(row, stat, line=1.5)
    assert row["actual_series"] == [3.0, 2.0, 1.0]
    assert row["l5_over"] == 2
    bare = {"sport": "NFL", "line": 1.5, "dir": "OVER"}
    _stamp_sea_from_stat(bare, stat, line=1.5)
    assert bare["actual_series"] == [3.0, 2.0, 1.0]
