import pandas as pd

from utils.player_headshots import family_of, fill_headshots, name_key


def _write(root, rel, rows):
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_csv(p, index=False)


def test_family_and_name_key():
    assert family_of("NBA1Q") == "NBA"
    assert family_of("WNBA1H") == "WNBA"
    assert family_of("WCBB") == "WCBB"
    assert name_key("KC Concepcion Jr.") == "kc concepcion"
    assert name_key("D.J. Moore") == "dj moore"


def test_fill_prefers_prizepicks_and_skips_combos(tmp_path):
    _write(tmp_path, "outputs/2026-12-27/nba1q/step4_nba1q_with_stats.csv", [
        {"player": "A One", "team": "BOS", "image_url": "https://pp/a.webp", "nba_player_id": 11},
        {"player": "B Two", "team": "BOS", "image_url": None, "nba_player_id": 22},
    ])
    rows = [
        {"sport": "NBA1Q", "player": "A One", "team": "BOS"},
        {"sport": "NBA1Q", "player": "B Two", "team": "BOS"},
        {"sport": "NBA1Q", "player": "A One + B Two", "team": "BOS"},
        {"sport": "NBA1Q", "player": "A One", "team": "BOS", "image_url": "keep"},
    ]
    assert fill_headshots(rows, "2026-12-27", tmp_path) == 2
    assert rows[0]["image_url"] == "https://pp/a.webp"
    assert rows[1]["image_url"].endswith("/22.png")
    assert "image_url" not in rows[2]
    assert rows[3]["image_url"] == "keep"


def test_ambiguous_name_needs_team(tmp_path):
    _write(tmp_path, "Sports/CBB/data/reference/ncaa_mbb_athletes_master.csv", [
        {"athlete_name": "Sam Smith", "team_abbr": "UGA", "espn_athlete_id": 1},
        {"athlete_name": "Sam Smith", "team_abbr": "LSU", "espn_athlete_id": 2},
    ])
    rows = [
        {"sport": "CBB", "player": "Sam Smith", "team": "LSU"},
        {"sport": "CBB", "player": "Sam Smith", "team": "FSU"},
    ]
    fill_headshots(rows, "2026-12-27", tmp_path)
    assert "/2.png" in rows[0]["image_url"]
    assert "image_url" not in rows[1]
