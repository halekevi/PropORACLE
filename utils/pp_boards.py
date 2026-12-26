"""One PrizePicks board list for Step 1.

Each board writes to its own folder. Period boards are never merged into the
full-game CSV. Paths below are the folders Step 2 already reads.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Board:
    sport: str
    board: str
    league_id: str
    enabled: bool
    output_folder: str
    output_name: str
    season_note: str
    optional: bool = False
    core: bool = True


# Confirmed against run_pipeline.ps1 / sport pipelines before this file was added.
BOARDS: tuple[Board, ...] = (
    Board("NFL", "NFL", "9", True, "nfl", "step1_pp_props_today.csv", "regular season"),
    Board("NFL", "NFLP", "44", True, "nfl", "step1_pp_props_today.csv", "preseason; playoffs in Jan", optional=True, core=False),
    Board("NFL", "NFLSZN", "163", False, "nfl", "step1_pp_props_today.csv", "preseason only, re-enable August", optional=True, core=False),
    Board("NFL", "NFL1H", "35", True, "nfl1h", "step1_pp_props_today.csv", "period board", optional=True, core=False),
    Board("NFL", "NFL1Q", "245", True, "nfl1q", "step1_pp_props_today.csv", "period board", optional=True, core=False),
    Board("NBA", "NBA", "7", True, "nba", "step1_pp_props_today.csv", "regular season"),
    Board("NBA", "NBAP", "237", True, "nba", "step1_pp_props_today.csv", "preseason game board", optional=True, core=False),
    Board("NBA", "NBA1H", "84", True, "nba1h", "step1_nba1h_props.csv", "period board", optional=True, core=False),
    Board("NBA", "NBA1Q", "192", True, "nba1q", "step1_nba1q_props.csv", "period board", optional=True, core=False),
    Board("WNBA", "WNBA", "3", True, "wnba", "step1_wnba_props.csv", "in season when posted"),
    Board("WNBA", "WNBA1H", "193", True, "wnba1h", "step1_wnba1h_props.csv", "period board", optional=True, core=False),
    Board("WNBA", "WNBA1Q", "308", True, "wnba1q", "step1_wnba1q_props.csv", "period board", optional=True, core=False),
    Board("CFB", "CFB", "15", True, "cfb", "step1_cfb.csv", "college football"),
    Board("CFB", "CFB1H", "184", True, "cfb1h", "step1_cfb1h.csv", "period board", optional=True, core=False),
    Board("CBB", "CBB", "20", True, "cbb", "step1_cbb.csv", "mens college basketball"),
    Board("WCBB", "WCBB", "176", True, "wcbb", "step1_wcbb.csv", "womens college basketball"),
    Board("NHL", "NHL", "8", True, "nhl", "step1_nhl_props.csv", "regular season"),
    Board("NHL", "NHL1P", "227", True, "nhl1p", "step1_nhl_props.csv", "period board", optional=True, core=False),
    Board("SOCCER", "SOCCER", "82", True, "soccer", "step1_soccer_props.csv", "club aggregate; pipeline passes --output"),
    Board("SOCCER", "SOCCER1H", "242", True, "soccer", "step1_soccer_props.csv", "period board; soccer step1 still writes one CSV", optional=True, core=False),
    Board("SOCCER", "SOCCER2H", "243", False, "soccer", "step1_soccer_props.csv", "only with --include_halves", optional=True, core=False),
    Board("SOCCER", "WORLDCUP", "241", True, "soccer", "step1_soccer_props.csv", "world cup when posted", optional=True, core=False),
    Board("SOCCER", "SOCCERSZN", "262", False, "soccer", "step1_soccer_props.csv", "season board; only with --include_season", optional=True, core=False),
    Board("TENNIS", "TENNIS", "5", True, "tennis", "step1_tennis_props.csv", "multi-day"),
    Board("GOLF", "GOLF", "1", True, "golf", "step1_golf_props.csv", "multi-day"),
    Board("GOLF", "EUROGOLF", "131", True, "eurogolf", "step1_golf_props.csv", "euro golf when posted", optional=True, core=False),
    Board("GOLF", "LPGA", "256", False, "golf", "step1_golf_props.csv", "auto-detect candidate only", optional=True, core=False),
    Board("GOLF", "LIVGOLF", "228", False, "golf", "step1_golf_props.csv", "auto-detect candidate only", optional=True, core=False),
    Board("MLB", "MLB", "2", True, "mlb", "step1_mlb_props.csv", "regular season"),
)

_BY_ID = {row.league_id: row for row in BOARDS}
_BY_BOARD = {row.board: row for row in BOARDS}


def board_for_league_id(league_id: object) -> Board | None:
    return _BY_ID.get(str(league_id or "").strip())


def board_for_name(board: object) -> Board | None:
    return _BY_BOARD.get(str(board or "").strip().upper())


def enabled_boards() -> tuple[Board, ...]:
    return tuple(row for row in BOARDS if row.enabled)


def is_optional_league(league_id: object) -> bool:
    row = board_for_league_id(league_id)
    return bool(row and row.optional)
