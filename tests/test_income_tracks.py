from utils.income_tracks import is_card_track, is_g70_track, is_paper_track, row_in_scope


def test_card_tracks_include_g70_exclude_paper():
    assert is_card_track("graded_main")
    assert is_card_track("")
    assert is_card_track("high_prob_std_gob")
    assert is_card_track("standard_only")
    assert is_card_track("goblin70")
    assert is_card_track("goblin_only_3leg")
    assert is_card_track("goblin_only")
    assert not is_card_track("paper")


def test_g70_tracks():
    assert is_g70_track("goblin70")
    assert is_g70_track("goblin_only")
    assert is_g70_track("goblin_only_3leg")
    assert not is_g70_track("graded_main")
    assert not is_g70_track("paper")


def test_paper_tracks():
    assert is_paper_track("paper")
    assert is_paper_track("paper_tickets")
    assert not is_paper_track("graded_main")


def test_shadows_and_yolo_not_card():
    assert not is_card_track("long_parlay")
    assert not is_card_track("strong_recombo_shadow")
    assert not is_card_track("winrate_goblin_opt3_shadow")
    assert not is_card_track("goblin70_yolo")
    assert not is_card_track("YOLO Goblin-70 Power 6")


def test_row_in_scope_keeps_tabs_separate():
    old = {"date": "2026-08-01", "track": "goblin70"}
    new = {"date": "2026-09-01", "track": "goblin70"}
    card = {"date": "2026-09-01", "track": "high_prob_std_gob"}
    shadow = {"date": "2026-09-01", "track": "strong_recombo_shadow"}
    paper = {"date": "2026-09-01", "track": "paper"}

    assert row_in_scope(card, scope="card")
    assert row_in_scope(new, scope="card")  # G70 folded into Card
    assert row_in_scope(old, scope="card")
    # legacy g70 scope aliases to Card
    assert row_in_scope(new, scope="g70")
    assert row_in_scope(card, scope="g70")
    assert not row_in_scope(shadow, scope="g70")
    assert row_in_scope(shadow, scope="all")
    assert row_in_scope(paper, scope="paper")
    assert not row_in_scope(paper, scope="card")
