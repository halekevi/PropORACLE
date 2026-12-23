"""Single source of truth for PrizePicks boards.

Every scheduled or manual fetch should consult this config. A new sport or
board is added here only; fetch order, season windows, and enable flags live
in this module so new boards inherit docs/FETCH_STANDARD.md automatically.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, datetime
from typing import Iterable
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")


HTTP_REQUEST_TIMEOUT_SEC = 12
HTTP_REQUEST_TIMEOUT_MAX_SEC = 15
HTTP_RETRIES = 2
BOARD_GAP_SEC = (20, 45)
MIN_REAL_BOARD_PROPS = 6
SKIP_1AM_BOARDS = frozenset({"NBA1Q", "NBA1H", "NBA2H", "NBA4Q"})

FULL_GAME_ORDER = (
    "NFL",
    "NBA",
    "CBB",
    "NHL",
    "CFB",
    "WCBB",
    "SOCCER",
    "TENNIS",
    "GOLF",
    "MLB",
    "WNBA",
)
PERIOD_ORDER = (
    "NFL1Q",
    "NFL1H",
    "NFL2H",
    "NFL4Q",
    "NHL1P",
    "NHL2P",
    "NHL3P",
    "CFB1H",
    "CFB2H",
    "CFB4Q",
    "CBB1H",
    "CBB2H",
    "WCBB2H",
    "NBA1Q",
    "NBA1H",
    "NBA2H",
    "NBA4Q",
    "SOCCER1H",
    "SOCCER2H",
    "WNBA1Q",
    "WNBA1H",
    "WNBA2H",
    "WNBA4Q",
)


@dataclass(frozen=True)
class Board:
    sport: str
    board: str
    league_id: str
    enabled: bool
    season_start: str
    season_end: str
    output_folder: str
    period: bool
    seasonal: bool = False
    scoring_track: bool = True
    # Posts only after tip-off; every scheduled window is pregame, so these never fetch.
    live_only: bool = False

    def output_csv(self) -> str:
        folder = self.output_folder.strip("/\\")
        if self.board in {"NBA", "NFL", "NFL1Q", "NFL1H", "NFL2H", "NFL4Q", "NFLP"}:
            name = "step1_pp_props_today.csv"
        elif self.board.startswith("NBA1") or self.board in {"NBA2H", "NBA4Q"}:
            name = f"step1_{self.board.lower()}_props.csv"
        elif self.board in {"NHL", "NHL1P", "NHL2P", "NHL3P"}:
            name = f"step1_{self.board.lower()}_props.csv"
        elif self.board in {"SOCCER", "SOCCER1H", "SOCCER2H"}:
            name = "step1_soccer_props.csv"
        elif self.board == "TENNIS":
            name = "step1_tennis_props.csv"
        elif self.board in {"GOLF", "EUROGOLF"}:
            name = "step1_golf_props.csv"
        elif self.board == "MLB":
            name = "step1_mlb_props.csv"
        elif self.board.startswith("WNBA"):
            name = f"step1_{self.board.lower()}_props.csv"
        else:
            name = f"step1_{self.board.lower()}.csv"
        return f"outputs/<date>/{folder}/{name}"


def _b(
    sport: str,
    board: str,
    league_id: str,
    *,
    enabled: bool,
    season_start: str,
    season_end: str,
    output_folder: str,
    period: bool = False,
    seasonal: bool = False,
    scoring_track: bool = True,
    live_only: bool = False,
) -> Board:
    return Board(
        sport=sport,
        board=board,
        league_id=str(league_id),
        enabled=enabled,
        season_start=season_start,
        season_end=season_end,
        output_folder=output_folder,
        period=period,
        seasonal=seasonal,
        scoring_track=scoring_track,
        live_only=live_only,
    )


# Season windows are month-day or ISO dates. Cross-year windows use start > end.
BOARDS: tuple[Board, ...] = (
    _b("NFL", "NFL", "9", enabled=True, season_start="08-13", season_end="02-15", output_folder="nfl"),
    _b("NFL", "NFLP", "44", enabled=True, season_start="07-01", season_end="08-31", output_folder="nfl", seasonal=True),
    _b("NFL", "NFLSZN", "163", enabled=False, season_start="08-13", season_end="02-15", output_folder="nfl", seasonal=True, scoring_track=False),
    _b("NFL", "NFL1Q", "245", enabled=True, season_start="08-13", season_end="02-15", output_folder="nfl1q", period=True),
    _b("NFL", "NFL1H", "35", enabled=True, season_start="08-13", season_end="02-15", output_folder="nfl1h", period=True),
    _b("NFL", "NFL2H", "25", enabled=True, season_start="08-13", season_end="02-15", output_folder="nfl2h", period=True, live_only=True),
    _b("NFL", "NFL4Q", "152", enabled=True, season_start="08-13", season_end="02-15", output_folder="nfl4q", period=True, live_only=True),
    _b("NBA", "NBA", "7", enabled=True, season_start="10-01", season_end="06-30", output_folder="nba"),
    _b("NBA", "NBAP", "237", enabled=True, season_start="10-01", season_end="10-20", output_folder="nba", seasonal=True),
    _b("NBA", "NBA1Q", "192", enabled=True, season_start="10-01", season_end="06-30", output_folder="nba1q", period=True),
    _b("NBA", "NBA1H", "84", enabled=True, season_start="10-01", season_end="06-30", output_folder="nba1h", period=True),
    _b("NBA", "NBA2H", "80", enabled=True, season_start="10-01", season_end="06-30", output_folder="nba2h", period=True, live_only=True),
    _b("NBA", "NBA4Q", "149", enabled=True, season_start="10-01", season_end="06-30", output_folder="nba4q", period=True, live_only=True),
    _b("NBA", "NBASZN", "173", enabled=False, season_start="10-01", season_end="06-30", output_folder="nbaszn", seasonal=True, scoring_track=False),
    _b("CBB", "CBB", "20", enabled=True, season_start="10-20", season_end="04-07", output_folder="cbb"),
    _b("CBB", "CBB1H", "290", enabled=True, season_start="10-20", season_end="04-07", output_folder="cbb1h", period=True),
    _b("CBB", "CBB2H", "155", enabled=True, season_start="10-20", season_end="04-07", output_folder="cbb2h", period=True, live_only=True),
    _b("WCBB", "WCBB", "176", enabled=True, season_start="10-20", season_end="04-07", output_folder="wcbb"),
    _b("WCBB", "WCBB2H", "272", enabled=True, season_start="10-20", season_end="04-07", output_folder="wcbb2h", period=True, live_only=True),
    _b("NHL", "NHL", "8", enabled=True, season_start="09-01", season_end="06-30", output_folder="nhl"),
    _b("NHL", "NHL1P", "227", enabled=True, season_start="09-01", season_end="06-30", output_folder="nhl1p", period=True),
    _b("NHL", "NHL2P", "234", enabled=True, season_start="09-01", season_end="06-30", output_folder="nhl2p", period=True, live_only=True),
    _b("NHL", "NHL3P", "226", enabled=True, season_start="09-01", season_end="06-30", output_folder="nhl3p", period=True, live_only=True),
    _b("CFB", "CFB", "15", enabled=True, season_start="08-18", season_end="01-25", output_folder="cfb"),
    _b("CFB", "CFB1H", "184", enabled=True, season_start="08-18", season_end="01-25", output_folder="cfb1h", period=True),
    _b("CFB", "CFB2H", "150", enabled=True, season_start="08-18", season_end="01-25", output_folder="cfb2h", period=True, live_only=True),
    _b("CFB", "CFB4Q", "153", enabled=True, season_start="08-18", season_end="01-25", output_folder="cfb4q", period=True, live_only=True),
    _b("SOCCER", "SOCCER", "82", enabled=True, season_start="01-01", season_end="12-31", output_folder="soccer"),
    _b("SOCCER", "SOCCER1H", "242", enabled=True, season_start="01-01", season_end="12-31", output_folder="soccer1h", period=True),
    _b("SOCCER", "SOCCER2H", "243", enabled=True, season_start="01-01", season_end="12-31", output_folder="soccer2h", period=True, live_only=True),
    _b("SOCCER", "SOCCERSZN", "262", enabled=False, season_start="01-01", season_end="12-31", output_folder="soccerszn", seasonal=True, scoring_track=False),
    _b("SOCCER", "WORLDCUP", "241", enabled=False, season_start="06-01", season_end="07-20", output_folder="worldcup", seasonal=True, scoring_track=False),
    _b("SOCCER", "WORLDCUP1H", "458", enabled=False, season_start="06-01", season_end="07-20", output_folder="worldcup1h", period=True, scoring_track=False),
    _b("SOCCER", "WORLDCUP2H", "459", enabled=False, season_start="06-01", season_end="07-20", output_folder="worldcup2h", period=True, scoring_track=False),
    _b("SOCCER", "WORLDCUPTRNY", "457", enabled=False, season_start="06-01", season_end="07-20", output_folder="worldcuptrny", seasonal=True, scoring_track=False),
    _b("TENNIS", "TENNIS", "5", enabled=True, season_start="01-01", season_end="12-31", output_folder="tennis"),
    _b("GOLF", "GOLF", "1", enabled=True, season_start="01-01", season_end="12-31", output_folder="golf"),
    _b("GOLF", "EUROGOLF", "131", enabled=False, season_start="01-01", season_end="12-31", output_folder="eurogolf"),
    _b("GOLF", "LPGA", "256", enabled=False, season_start="01-01", season_end="12-31", output_folder="lpga"),
    _b("GOLF", "LIVGOLF", "228", enabled=False, season_start="01-01", season_end="12-31", output_folder="livgolf"),
    _b("MLB", "MLB", "2", enabled=True, season_start="03-20", season_end="11-05", output_folder="mlb"),
    _b("WNBA", "WNBA", "3", enabled=True, season_start="05-01", season_end="10-31", output_folder="wnba"),
    _b("WNBA", "WNBA1Q", "308", enabled=True, season_start="05-01", season_end="10-31", output_folder="wnba1q", period=True),
    _b("WNBA", "WNBA1H", "193", enabled=True, season_start="05-01", season_end="10-31", output_folder="wnba1h", period=True),
    _b("WNBA", "WNBA2H", "194", enabled=True, season_start="05-01", season_end="10-31", output_folder="wnba2h", period=True, live_only=True),
    _b("WNBA", "WNBA4Q", "195", enabled=True, season_start="05-01", season_end="10-31", output_folder="wnba4q", period=True, live_only=True),
)


def _as_date(value: str | date | datetime) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _md(value: str) -> tuple[int, int]:
    text = str(value).strip()
    if len(text) == 10 and text[4] == "-":
        parsed = date.fromisoformat(text)
        return parsed.month, parsed.day
    month, day = text.split("-", 1)
    return int(month), int(day)


def in_season_window(board: Board, slate: str | date | datetime) -> bool:
    day = _as_date(slate)
    start_m, start_d = _md(board.season_start)
    end_m, end_d = _md(board.season_end)
    stamp = (day.month, day.day)
    start = (start_m, start_d)
    end = (end_m, end_d)
    if start <= end:
        return start <= stamp <= end
    return stamp >= start or stamp <= end


def board_by_id(board: str) -> Board | None:
    key = str(board or "").strip().upper()
    for item in BOARDS:
        if item.board == key:
            return item
    return None


def board_by_league_id(league_id: object) -> Board | None:
    key = str(league_id or "").strip()
    for item in BOARDS:
        if item.league_id and item.league_id == key:
            return item
    return None


def is_fetch_allowed(board: Board, slate: str | date | datetime, *, window: str = "") -> bool:
    if not board.enabled or not board.scoring_track or board.live_only:
        return False
    if not board.league_id:
        return False
    if not in_season_window(board, slate):
        return False
    win = str(window or "").strip().upper()
    if win == "1AM" and board.board in SKIP_1AM_BOARDS:
        return False
    return True


# Soccer and tennis fetch after every period board so a soccer 403 cannot
# hide tonight's 1Q/1H boards. Golf stays with the other full-game boards.
TAIL_BOARDS = frozenset({"SOCCER", "TENNIS"})


def fetch_order() -> tuple[str, ...]:
    early = tuple(name for name in FULL_GAME_ORDER if name not in TAIL_BOARDS)
    tail = tuple(name for name in ("SOCCER", "TENNIS") if name in FULL_GAME_ORDER)
    return early + PERIOD_ORDER + tail


def boards_for_run(
    slate: str | date | datetime,
    *,
    window: str = "",
    boards: Iterable[Board] | None = None,
) -> list[Board]:
    wanted = {name: idx for idx, name in enumerate(fetch_order())}
    rows = []
    for item in boards if boards is not None else BOARDS:
        if not is_fetch_allowed(item, slate, window=window):
            continue
        rows.append(item)
    def _fetch_group(item: Board) -> int:
        if item.board in TAIL_BOARDS:
            return 2
        if item.period:
            return 1
        return 0

    rows.sort(key=lambda item: (_fetch_group(item), wanted.get(item.board, 100), item.board))
    return rows


def real_board(prop_count: int) -> bool:
    return int(prop_count or 0) >= MIN_REAL_BOARD_PROPS


def default_slate() -> date:
    raw = str(os.environ.get("PROPORACLE_SLATE_DATE") or "").strip()
    if raw:
        try:
            return date.fromisoformat(raw[:10])
        except ValueError:
            pass
    return datetime.now(ET).date()


def default_window(window: str = "") -> str:
    return str(window or os.environ.get("PROPORACLE_BET_WINDOW") or "").strip().upper()


class BoardFetchBlocked(RuntimeError):
    """Raised when a league_id is disabled, out of season, or unknown."""


def league_fetch_skip_reason(
    league_id: object,
    slate: str | date | datetime | None = None,
    *,
    window: str = "",
) -> str | None:
    lid = str(league_id or "").strip()
    board = board_by_league_id(lid)
    if board is None:
        return f"league_id={lid or '?'} is not in utils/pp_boards.py"
    day = slate if slate is not None else default_slate()
    win = default_window(window)
    if is_fetch_allowed(board, day, window=win):
        return None
    if board.live_only:
        return f"{board.board} league_id={lid} is live-only (posts after tip-off)"
    if not board.enabled or not board.scoring_track or not board.league_id:
        return f"{board.board} league_id={lid} is disabled"
    if not in_season_window(board, day):
        return f"{board.board} league_id={lid} is outside its season window"
    if win == "1AM" and board.board in SKIP_1AM_BOARDS:
        return f"{board.board} is skipped in the 1 AM run"
    return f"{board.board} league_id={lid} is not fetchable"


def require_league_fetch_allowed(
    league_id: object,
    slate: str | date | datetime | None = None,
    *,
    window: str = "",
) -> Board:
    reason = league_fetch_skip_reason(league_id, slate, window=window)
    if reason:
        raise BoardFetchBlocked(reason)
    board = board_by_league_id(league_id)
    assert board is not None
    return board


def allowed_league_ids(
    slate: str | date | datetime | None = None,
    *,
    window: str = "",
) -> set[str]:
    day = slate if slate is not None else default_slate()
    return {item.league_id for item in boards_for_run(day, window=default_window(window))}


def filter_allowed_boards(
    boards: dict[str, str],
    slate: str | date | datetime | None = None,
    *,
    window: str = "",
) -> dict[str, str]:
    allowed = allowed_league_ids(slate, window=window)
    return {lid: name for lid, name in boards.items() if str(lid) in allowed}


def skip_in_game_supplement(
    slate: str | date | datetime | None = None,
    *,
    window: str = "",
) -> bool:
    """Board fetch stays on the pregame pull. Live in_game=true follow-ups are off."""
    del slate, window
    return True
