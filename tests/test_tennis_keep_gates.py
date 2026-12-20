"""Tennis Goblin keep gates (list + Goblin-100)."""
from __future__ import annotations

import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_REPO / "scripts"))
sys.path.insert(0, str(_REPO))

from rank_best_props_today import _clears_list_gate  # noqa: E402
from utils.tennis_keep_gates import (  # noqa: E402
    tennis_goblin_keep_eligible,
    tennis_standard_under_serve_eligible,
)
from utils.ticket_100_pool import (  # noqa: E402
    goblin_100_eligible,
    standard_ticket_eligible,
)


def _ten(**kwargs) -> dict:
    row = {
        "sport": "TENNIS",
        "player": "Test",
        "prop": "Total Games Won",
        "side": "OVER",
        "line": 7.5,
        "standard_line": 12.5,
        "pick_type": "Goblin",
        "l5_over": 5,
        "l10_over": 8,
        "cover": 1.5,
        "def": "Elite",
    }
    row.update(kwargs)
    return row


def test_games_won_needs_std_discount_4():
    ok = _ten()
    assert tennis_goblin_keep_eligible(ok)
    assert goblin_100_eligible(ok)  # cover floor skipped for juiced Games Won
    assert _clears_list_gate(ok)
    soft = _ten(standard_line=9.5)  # only 2 under Standard
    assert not tennis_goblin_keep_eligible(soft)
    assert not goblin_100_eligible(soft)
    assert not _clears_list_gate(soft)
    missing_std = _ten()
    missing_std.pop("standard_line")
    assert not tennis_goblin_keep_eligible(missing_std)
    # Soft gap can still keep via L10 + lefty / 2nd-won.
    assert tennis_goblin_keep_eligible(_ten(standard_line=9.5, opp_lefty="Y", l10_over=8))
    assert tennis_goblin_keep_eligible(
        _ten(standard_line=9.5, l5_second_won_pct=46.0, l10_over=9)
    )
    assert not tennis_goblin_keep_eligible(
        _ten(standard_line=9.5, l5_second_won_pct=40.0, l10_over=9, opp_lefty="N")
    )
    # Gap keep still ignores thin L10.
    thin_l10 = _ten(l10_over=3)
    assert tennis_goblin_keep_eligible(thin_l10)
    assert goblin_100_eligible(thin_l10)
    # D is not part of the tennis keep gate.
    assert tennis_goblin_keep_eligible(_ten(**{"def": "Elite"}))


def test_goblin_total_games_soft_fav_still_keeps():
    """Pick-type BT: Goblin TG OVER soft≥100 ~66% — do not fade keep."""
    tg = _ten(
        prop="Total Games",
        cover=5.0,
        line=21.5,
        standard_line=21.5,
        player_atp_rank=20,
        opponent_rank=180,
    )
    assert tennis_goblin_keep_eligible(tg)


def test_standard_total_games_soft_fav_flip_standard_only():
    from utils.slate_context_fill import (
        flip_tennis_total_games_all_under,
        tennis_total_games_over_blocked_by_soft_fav,
    )
    from utils.tennis_rank_d import tennis_total_games_std_soft_fav_flip
    import pandas as pd

    soft150 = {
        "prop_type": "Total Games",
        "direction": "OVER",
        "player_atp_rank": 20,
        "opponent_rank": 180,
    }
    soft100 = {
        "prop_type": "Total Games",
        "direction": "OVER",
        "player_atp_rank": 20,
        "opponent_rank": 130,
    }
    assert tennis_total_games_std_soft_fav_flip(soft150)
    assert not tennis_total_games_std_soft_fav_flip(soft100)
    assert tennis_total_games_over_blocked_by_soft_fav({**soft150, "pick_type": "Standard"})
    assert not tennis_total_games_over_blocked_by_soft_fav({**soft150, "pick_type": "Goblin"})
    assert not tennis_total_games_over_blocked_by_soft_fav({**soft150, "pick_type": "Demon"})
    df = pd.DataFrame(
        [
            {**soft150, "pick_type": "Standard", "final_bet_direction": "OVER"},
            {**soft150, "pick_type": "Goblin", "final_bet_direction": "OVER"},
            {**soft150, "pick_type": "Demon", "final_bet_direction": "OVER"},
        ]
    )
    out = flip_tennis_total_games_all_under(df)
    assert out.loc[0, "direction"] == "UNDER"
    assert out.loc[1, "direction"] == "OVER"
    assert out.loc[2, "direction"] == "OVER"


def test_total_games_needs_l5_4_and_l10_8():
    tg = _ten(prop="Total Games", cover=5.0, line=21.5, standard_line=21.5)
    assert tennis_goblin_keep_eligible(tg)
    assert _clears_list_gate(tg)
    # Ticket hold (2026-10-24): verified-face cell 35/62 = 56.5% vs 70.2% price.
    # The list still shows Total Games; Goblin-100 / Flex / mixer do not ticket it
    # unless PROPORACLE_TENNIS_TOTAL_GAMES_TICKETS=1.
    import os

    os.environ.pop("PROPORACLE_TENNIS_TOTAL_GAMES_TICKETS", None)
    assert not goblin_100_eligible(tg)
    os.environ["PROPORACLE_TENNIS_TOTAL_GAMES_TICKETS"] = "1"
    try:
        assert goblin_100_eligible(tg)
    finally:
        os.environ.pop("PROPORACLE_TENNIS_TOTAL_GAMES_TICKETS", None)
    assert not tennis_goblin_keep_eligible(dict(tg, l5_over=3))
    assert not tennis_goblin_keep_eligible(dict(tg, l10_over=7))
    assert tennis_goblin_keep_eligible(dict(tg, l5_over=4))
    # Alternate: L10>=8 + vs lefty (no L5 required).
    assert tennis_goblin_keep_eligible(dict(tg, l5_over=2, l10_over=8, opp_lefty="Y"))
    assert not tennis_goblin_keep_eligible(dict(tg, l5_over=2, l10_over=8, opp_lefty="N"))


def test_fade_aces_df_standard_demon():
    assert not tennis_goblin_keep_eligible(_ten(prop="Aces"))
    assert not goblin_100_eligible(_ten(prop="Aces", cover=4.0))
    assert not tennis_goblin_keep_eligible(_ten(prop="Double Faults"))
    std = _ten(pick_type="Standard")
    assert not tennis_goblin_keep_eligible(std)
    assert not standard_ticket_eligible(std)
    assert not _clears_list_gate(std)
    assert not _clears_list_gate(_ten(pick_type="Demon"))


def test_standard_under_aces_df_faded_after_backfill():
    """Pre-backfill ~90% was missing→0 inflation; post-backfill is not a keep."""
    aces = _ten(prop="Aces", pick_type="Standard", side="UNDER", cover=0.0)
    df = _ten(prop="Double Faults", pick_type="Standard", side="UNDER", cover=0.0)
    for row in (aces, df):
        assert not tennis_standard_under_serve_eligible(row)
        assert not standard_ticket_eligible(row)
        assert not _clears_list_gate(row)
    over_aces = _ten(prop="Aces", pick_type="Standard", side="OVER")
    assert not tennis_standard_under_serve_eligible(over_aces)
    assert not standard_ticket_eligible(over_aces)
    assert not _clears_list_gate(over_aces)


def test_standard_over_games_won_gap_or_second_won():
    from utils.tennis_keep_gates import tennis_standard_games_won_over_eligible

    gap = _ten(
        prop="Total Games Won",
        pick_type="Standard",
        side="OVER",
        l10_over=8,
        dist_l5=5.5,
        cover=2.0,
    )
    assert tennis_standard_games_won_over_eligible(gap)
    assert standard_ticket_eligible(gap)
    assert _clears_list_gate(gap)
    sw = _ten(
        prop="Total Games Won",
        pick_type="Standard",
        side="OVER",
        l10_over=9,
        l5_second_won_pct=46.0,
        cover=2.0,
    )
    sw.pop("dist_l5", None)
    assert tennis_standard_games_won_over_eligible(sw)
    assert standard_ticket_eligible(sw)
    weak = _ten(
        prop="Total Games Won",
        pick_type="Standard",
        side="OVER",
        l10_over=9,
        l5_second_won_pct=40.0,
        dist_l5=2.0,
        cover=2.0,
    )
    assert not tennis_standard_games_won_over_eligible(weak)
