"""PrizePicks league_id → sport tag map used by board-drop watcher and fetchers.

IDs verified from Sports/*/step1 scripts and run_pipeline.ps1 HttpArgs.
Missing module was breaking smoke-import; keep this the single source.
"""

from __future__ import annotations

# Primary game boards we care about for "when did tonight's slate drop?"
WATCH_LEAGUES: dict[str, str] = {
    # Basketball
    "7": "NBA",
    "237": "NBAP",
    "84": "NBA1H",
    "192": "NBA1Q",
    "3": "WNBA",
    "193": "WNBA1H",
    "308": "WNBA1Q",
    "20": "CBB",
    "176": "WCBB",
    # Football
    "9": "NFL",
    "44": "NFLP",
    "163": "NFLSZN",
    "35": "NFL1H",
    "245": "NFL1Q",
    "15": "CFB",
    "184": "CFB1H",
    # Hockey
    "8": "NHL",
    "227": "NHL1P",
    # Soccer (club + WC)
    "82": "SOCCER",
    "242": "SOCCER1H",
    "241": "WORLDCUP",
    # Racquet / golf / baseball
    "5": "TENNIS",
    "1": "GOLF",
    "131": "EUROGOLF",
    "2": "MLB",
}

# Reverse lookup
SPORT_TO_LEAGUE: dict[str, str] = {v: k for k, v in WATCH_LEAGUES.items()}

# Season-long / multi-day boards: count rises can be for games days away.
MULTI_DAY_BOARDS = frozenset({"CFB", "CFB1H", "GOLF", "EUROGOLF", "NFL", "NFLP", "NFLSZN", "TENNIS"})

# Period boards often post later than full-game; track separately.
PERIOD_BOARDS = frozenset(
    {"NBA1H", "NBA1Q", "NFL1H", "NFL1Q", "CFB1H", "NHL1P", "WNBA1H", "WNBA1Q", "SOCCER1H"}
)


def sport_for_league_id(league_id: object) -> str:
    return WATCH_LEAGUES.get(str(league_id or "").strip(), "")


def league_id_for_sport(sport: object) -> str:
    return SPORT_TO_LEAGUE.get(str(sport or "").strip().upper(), "")


# Restored from the fuller board list so graded-sport imports keep working.
# WATCH_LEAGUES above stays the fetch/watch map used by board-drop checks.
import re as _re
from dataclasses import dataclass as _dataclass

_PERIOD_PREFIX = _re.compile(
    r"^(?:1H|2H|1Q|2Q|3Q|4Q|1P|2P|3P)\s+",
    _re.IGNORECASE,
)
_PERIOD_SUFFIX = _re.compile(
    r"^(?P<family>.+?)(?P<period>1H|2H|1Q|2Q|3Q|4Q|1P|2P|3P)$",
    _re.IGNORECASE,
)
_SOCCER_NAMED = frozenset({
    "EPL", "MLS", "UCL", "LALIGA", "BUNDESLIGA", "SERIEA", "LIGUE1", "LIGAMX",
    "WORLDCUP", "WORLDCUPTRNY", "EUROCUP",
})


@_dataclass(frozen=True)
class League:
    league_id: str
    sport: str
    cleanup: str = "card"


def league_for(league_id: str) -> League | None:
    lid = str(league_id or "").strip()
    sport = WATCH_LEAGUES.get(lid, "")
    if not sport:
        return None
    cleanup = "period" if sport in PERIOD_BOARDS or _PERIOD_SUFFIX.match(sport) else "card"
    return League(lid, sport, cleanup)


def sport_for(league_id: str) -> str:
    row = league_for(league_id)
    return row.sport if row else ""


def board_for_name(name: object) -> League | None:
    key = str(name or "").strip().upper().replace(" ", "").replace("_", "")
    if not key:
        return None
    folded = _re.sub(r"[^A-Z0-9]", "", str(name or "").upper())
    for lid, sport in WATCH_LEAGUES.items():
        if sport == key or sport == folded:
            return league_for(lid)
    return None


def period_and_family(board: object) -> tuple[str, str]:
    raw = str(board or "").strip()
    if not raw:
        return "Full", ""
    if raw.isdigit():
        row = league_for(raw)
        raw = row.sport if row else raw
    tag = _re.sub(r"[^A-Za-z0-9]", "", raw).upper()
    match = _PERIOD_SUFFIX.match(tag)
    if match:
        return match.group("period").upper(), match.group("family").upper()
    return "Full", tag
