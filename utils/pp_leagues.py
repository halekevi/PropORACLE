"""One PrizePicks board list. The fetch is the same for every sport.

What changes by sport is the league id and the prop-name cleanup.
Period boards (NBA / NFL / CBB halves and quarters, NHL periods, soccer
halves) drop a leading period token, then use the same card label as the
full game. Tennis aliases such as "Games Won" become "Total Games Won".

Golf boards: GOLF (1), EUROGOLF (131), LPGA (256), LIVGOLF (228).

PrizePicks has no NFL2Q / NFL3Q, no CBB1Q / CBB4Q, and no NHL "quarter"
boards. NHL uses 1P / 2P / 3P. CBB and soccer use 1H / 2H. Soccer also has
named league boards (EPL, MLS, UCL, La Liga, Bundesliga, Serie A, Ligue 1,
Liga MX) each with matching halves, plus World Cup and EuroCup.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from utils.pp_board_prop_map import lookup_category

_PERIOD_PREFIX = re.compile(
    r"^(?:1H|2H|1Q|2Q|3Q|4Q|1P|2P|3P)\s+",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class League:
    league_id: str
    sport: str
    # "period" strips a leading 1H/1Q/1P token before the card-label lookup.
    cleanup: str = "card"


LEAGUES: tuple[League, ...] = (
    League("7", "NBA"),
    League("237", "NBAP"),
    League("84", "NBA1H", "period"),
    League("192", "NBA1Q", "period"),
    League("80", "NBA2H", "period"),
    League("149", "NBA4Q", "period"),
    League("3", "WNBA"),
    League("193", "WNBA1H", "period"),
    League("194", "WNBA2H", "period"),
    League("195", "WNBA4Q", "period"),
    League("308", "WNBA1Q", "period"),
    League("9", "NFL"),
    League("44", "NFLP"),
    League("163", "NFLSZN"),
    League("35", "NFL1H", "period"),
    League("25", "NFL2H", "period"),
    League("245", "NFL1Q", "period"),
    League("152", "NFL4Q", "period"),
    League("8", "NHL"),
    League("282", "NHLP"),
    League("236", "NHLSZN"),
    League("227", "NHL1P", "period"),
    League("234", "NHL2P", "period"),
    League("226", "NHL3P", "period"),
    League("2", "MLB"),
    League("20", "CBB"),
    League("290", "CBB1H", "period"),
    League("155", "CBB2H", "period"),
    League("176", "WCBB"),
    League("272", "WCBB2H", "period"),
    League("15", "CFB"),
    League("184", "CFB1H", "period"),
    League("150", "CFB2H", "period"),
    League("153", "CFB4Q", "period"),
    # Soccer: club aggregate, named leagues, World Cup. Halves are 1H / 2H.
    League("82", "SOCCER"),
    League("242", "SOCCER1H", "period"),
    League("243", "SOCCER2H", "period"),
    League("262", "SOCCERSZN"),
    League("14", "EPL"),
    League("529", "EPL1H", "period"),
    League("530", "EPL2H", "period"),
    League("6", "MLS"),
    League("549", "MLS1H", "period"),
    League("550", "MLS2H", "period"),
    League("79", "UCL"),
    League("547", "UCL1H", "period"),
    League("548", "UCL2H", "period"),
    League("531", "LALIGA"),
    League("537", "LALIGA1H", "period"),
    League("538", "LALIGA2H", "period"),
    League("533", "BUNDESLIGA"),
    League("539", "BUNDESLIGA1H", "period"),
    League("540", "BUNDESLIGA2H", "period"),
    League("534", "SERIEA"),
    League("541", "SERIEA1H", "period"),
    League("542", "SERIEA2H", "period"),
    League("535", "LIGUE1"),
    League("543", "LIGUE1H", "period"),
    League("544", "LIGUE2H", "period"),
    League("536", "LIGAMX"),
    League("545", "LIGAMX1H", "period"),
    League("546", "LIGAMX2H", "period"),
    League("241", "WORLDCUP"),
    League("458", "WORLDCUP1H", "period"),
    League("459", "WORLDCUP2H", "period"),
    League("457", "WORLDCUPTRNY"),
    League("287", "EUROCUP"),
    League("5", "TENNIS"),
    League("1", "GOLF"),
    League("131", "EUROGOLF"),
    League("256", "LPGA"),
    League("228", "LIVGOLF"),
    # Combat / racket / esports / other boards that post props tonight.
    League("12", "UFC"),
    League("42", "BOXING"),
    League("162", "CRICKET"),
    League("269", "DARTS"),
    League("285", "BAD"),   # Badminton (PrizePicks name)
    League("286", "TT"),    # Table Tennis (PrizePicks name)
    League("145", "COD"),
    League("159", "VAL"),   # Valorant
    League("174", "DOTA2"),
    League("265", "CS2"),
)

_BY_ID = {row.league_id: row for row in LEAGUES}
_BY_SPORT = {row.sport: row for row in LEAGUES}

# Board tag → Full / 1H / 2H (or 1Q / 1P when that sport uses them).
_PERIOD_SUFFIX = re.compile(
    r"^(?P<family>.+?)(?P<period>1H|2H|1Q|2Q|3Q|4Q|1P|2P|3P)$",
    re.IGNORECASE,
)

# PrizePicks soccer boards that are already a named competition (not the club aggregate).
_SOCCER_NAMED = frozenset({
    "EPL", "MLS", "UCL", "LALIGA", "BUNDESLIGA", "SERIEA", "LIGUE1", "LIGAMX",
    "WORLDCUP", "WORLDCUPTRNY", "EUROCUP",
})


def league_for(league_id: str) -> League | None:
    return _BY_ID.get(str(league_id or "").strip())


def sport_for(league_id: str) -> str:
    row = league_for(league_id)
    return row.sport if row else ""


def resolve_league(league_id: str, *, name: str = "") -> League:
    """Return a known board, or a provisional League from the /leagues name.

    Provisional boards use cleanup=period when the name ends in a period token
    so prop cleanup still strips 1H/1Q/1P. Unknown ids stay fetchable.
    """
    lid = str(league_id or "").strip()
    known = league_for(lid)
    if known is not None:
        return known
    tag = re.sub(r"[^A-Za-z0-9]", "", str(name or "").upper()) or f"LEAGUE{lid}"
    cleanup = "period" if _PERIOD_SUFFIX.match(tag) else "card"
    return League(lid, tag, cleanup)


def board_for_name(name: object) -> League | None:
    key = str(name or "").strip().upper().replace(" ", "").replace("_", "")
    if not key:
        return None
    if key in _BY_SPORT:
        return _BY_SPORT[key]
    # "WORLD CUP 1H" → WORLDCUP1H
    folded = re.sub(r"[^A-Z0-9]", "", str(name or "").upper())
    return _BY_SPORT.get(folded)


def period_and_family(board: object) -> tuple[str, str]:
    """Return (period, league_family) for a PrizePicks board tag or id.

    period is Full, 1H, 2H, 1Q, 4Q, 1P, 2P, or 3P.
    league_family drops the period suffix (EPL1H → EPL, SOCCER2H → SOCCER).
    """
    raw = str(board or "").strip()
    if not raw:
        return "Full", ""
    if raw.isdigit():
        row = league_for(raw)
        raw = row.sport if row else raw
    tag = re.sub(r"[^A-Za-z0-9]", "", raw).upper()
    m = _PERIOD_SUFFIX.match(tag)
    if m:
        return m.group("period").upper(), m.group("family").upper()
    return "Full", tag


def clean_prop_name(sport: str, stat_type: object) -> str:
    """Canonical prop name. Unknown names stay as posted, after a period strip."""
    raw = str(stat_type or "").strip()
    if not raw:
        return ""
    sport_u = str(sport or "").strip().upper()
    row = next((item for item in LEAGUES if item.sport == sport_u), None)
    stripped = _PERIOD_PREFIX.sub("", raw).strip() if row and row.cleanup == "period" else raw
    cat = lookup_category(sport_u, stripped) or lookup_category(sport_u, raw)
    if cat is not None:
        return cat.card_label
    return stripped or raw
