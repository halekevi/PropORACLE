from utils.live_prop_progress import _status_for_leg, prop_to_stat_key


def test_prop_aliases():
    assert prop_to_stat_key("Points") == "PTS"
    assert prop_to_stat_key("Pts+Rebs+Asts") == "PRA"
    assert prop_to_stat_key("Fantasy Score") == "FS"
    assert prop_to_stat_key("Bogus Prop") is None


def test_status_bands():
    assert _status_for_leg(current=26, line=24.5, direction="OVER", game_state="in") == "cleared"
    assert _status_for_leg(current=23, line=24.5, direction="OVER", game_state="in") == "close"
    assert _status_for_leg(current=10, line=24.5, direction="OVER", game_state="in") == "behind"
    assert _status_for_leg(current=26, line=24.5, direction="OVER", game_state="post") == "hit"
    assert _status_for_leg(current=20, line=24.5, direction="UNDER", game_state="in") == "safe"
    assert _status_for_leg(current=25, line=24.5, direction="UNDER", game_state="in") == "busted"
