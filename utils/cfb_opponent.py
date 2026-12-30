"""The other team in a CFB game, ignoring combo labels.

PrizePicks lists two-player props under both teams ("MIA/UTAH"). Treating that label as a
team gave Miami players an opponent of "MIA/UTAH", which then looked up Miami's own defense.
"""

from __future__ import annotations

from typing import Iterable


def single_opponent(team: str, game_teams: Iterable[str]) -> str:
    """The one team in the game that is not on ``team``'s side.

    Blank when there isn't exactly one, including a combo that spans both teams.
    """
    own = {t.strip() for t in str(team or "").split("/") if t.strip()}
    if not own:
        return ""
    others = {t.strip() for label in game_teams for t in str(label or "").split("/") if t.strip()} - own
    return next(iter(others)) if len(others) == 1 else ""
