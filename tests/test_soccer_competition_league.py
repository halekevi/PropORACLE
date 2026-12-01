"""Competition league on Soccer rows (MLS / EPL / La Liga) for graded_props."""

from __future__ import annotations

import pandas as pd

from utils.competition_history import competition_is_thin
from utils.soccer_league_normalize import (
    display_name,
    enrich_soccer_competition_league,
    is_board_only_league,
    is_established_club_league,
    normalize_soccer_league,
    resolve_competition_display,
)


def test_brazil_display_canonicalizes_to_brasileirao():
    assert normalize_soccer_league("Brazil") == "bra.1"
    assert display_name("Brazil") == "Brasileirao"
    assert display_name("bra.1") == "Brasileirao"


def test_board_only_vs_competition_labels():
    assert is_board_only_league("SOCCER")
    assert is_board_only_league("SOCCER1H")
    assert is_board_only_league("")
    assert not is_board_only_league("MLS")
    assert not is_board_only_league("eng.1")
    assert not is_board_only_league("WORLDCUP")


def test_established_club_leagues_never_thin():
    assert is_established_club_league("MLS")
    assert is_established_club_league("EPL")
    assert is_established_club_league("La Liga")
    assert is_established_club_league("usa.1")
    assert not is_established_club_league("fifa.world")
    assert not competition_is_thin("SOCCER", "MLS")
    assert not competition_is_thin("SOCCER", "EPL")
    assert not competition_is_thin("SOCCER", "La Liga")


def test_resolve_keeps_worldcup_and_known_display():
    assert resolve_competition_display(league="WORLDCUP") == "WORLDCUP"
    assert resolve_competition_display(league="MLS") == "MLS"
    assert resolve_competition_display(league="eng.1") == "EPL"


def test_enrich_replaces_soccer_board_tag_via_team_map():
    df = pd.DataFrame(
        [
            {"player": "A", "team": "SWANSEA", "league": "SOCCER", "espn_player_id": ""},
            {"player": "B", "team": "KOLN", "league": "SOCCER", "espn_player_id": ""},
            {"player": "C", "team": "X", "league": "WORLDCUP", "espn_player_id": ""},
        ]
    )
    team_map = {"swansea": "Championship", "koln": "Bundesliga"}
    # Monkey via resolve by pre-stamping through enrich with lookups injected:
    # enrich loads lookups itself; instead call resolve per-row with maps.
    out = df.copy()
    out["league"] = [
        resolve_competition_display(
            league=r.league,
            team=r.team,
            player=r.player,
            espn_player_id=r.espn_player_id,
            team_map=team_map,
            player_map={},
            id_map={},
        )
        or r.league
        for r in df.itertuples()
    ]
    assert out.loc[0, "league"] == "Championship"
    assert out.loc[1, "league"] == "Bundesliga"
    assert out.loc[2, "league"] == "WORLDCUP"


def test_enrich_prefers_espn_id_over_team():
    out = resolve_competition_display(
        league="SOCCER",
        team="WRONG",
        player="Anyone",
        espn_player_id="999",
        team_map={"wrong": "MLS"},
        player_map={},
        id_map={"999": "La Liga"},
    )
    assert out == "La Liga"


def test_enrich_dataframe_leaves_known_competition():
    df = pd.DataFrame(
        [{"player": "X", "team": "Y", "league": "MLS", "espn_player_id": ""}]
    )
    out = enrich_soccer_competition_league(
        df,
        # Force empty lookups path for known label: overwrite only board tags.
    )
    assert out.loc[0, "league"] == "MLS"
