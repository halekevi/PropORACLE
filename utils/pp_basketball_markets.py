"""Basketball PrizePicks markets that live on the pregame (in_game=false) board.

FG/FT/2PT made and attempted are not on the live Popular feed. Every WNBA / NBA /
CBB / WCBB step1 must fetch in_game=false. Live in_game=true follow-ups are off.
"""
from __future__ import annotations

from typing import Any, Iterable, Mapping

# Canonical family -> substrings on PrizePicks prop_type (lowercased).
SHOOTING_FAMILIES: dict[str, tuple[str, ...]] = {
    "fg_attempted": ("fg attempted", "field goals attempted", "fg att"),
    "fg_made": ("fg made", "field goals made", "fgm"),
    "threes_attempted": (
        "3-pt attempted",
        "3pt attempted",
        "three pointers attempted",
        "3pa",
        "threes attempted",
        "3-pt att",
        "3pt att",
    ),
    "threes_made": (
        "3-pt made",
        "3pt made",
        "three pointers made",
        "3pm",
        "threes made",
        "3pts made",
    ),
    "ft_attempted": ("free throws attempted", "ft att", "ft attempted"),
    "ft_made": ("free throws made",),
    "two_attempted": (
        "two pointers attempted",
        "2-pt attempted",
        "2pt attempted",
        "2pa",
        "2pts attempted",
        "2 pts attempted",
        "two pts attempted",
        "2-pt att",
        "2pt att",
    ),
    "two_made": (
        "two pointers made",
        "2-pt made",
        "2pt made",
        "2pm",
        "2pts made",
        "2 pts made",
        "two pts made",
        "2-points made",
    ),
}

# Pregame first. Live board second. Never fetch live-only for full-game hoops.
BASKETBALL_IN_GAME_FLAGS: tuple[str, ...] = ("false",)

FULL_GAME_HOOPS: frozenset[str] = frozenset({"WNBA", "NBA", "CBB", "WCBB"})
# PrizePicks league_id → hoops tag. Period boards are NOT full-game (no FGA tab).
HOOPS_SPORT_BY_LEAGUE_ID: dict[str, str] = {
    "3": "WNBA",
    "7": "NBA",
    "237": "NBA",  # NBAP preseason — same full-game shooting markets
    "20": "CBB",
    "176": "WCBB",
    "84": "NBA1H",
    "192": "NBA1Q",
    "80": "NBA2H",
    "149": "NBA4Q",
    "193": "WNBA1H",
    "308": "WNBA1Q",
    "194": "WNBA2H",
    "195": "WNBA4Q",
    "290": "CBB1H",
    "155": "CBB2H",
    "272": "WCBB2H",
}


def is_full_game_hoops(sport: str) -> bool:
    return str(sport or "").strip().upper() in FULL_GAME_HOOPS


def hoops_sport_for_league(league_id: Any, fallback: str = "NBA") -> str:
    lid = str(league_id or "").strip()
    return HOOPS_SPORT_BY_LEAGUE_ID.get(lid, str(fallback or "NBA").strip() or "NBA")


def _prop_text(v: Any) -> str:
    return str(v or "").strip().lower()


_FAMILY_BY_KEY = {
    "fga": "fg_attempted",
    "fgm": "fg_made",
    "threes_att": "threes_attempted",
    "threes": "threes_made",
    "fta": "ft_attempted",
    "ftm": "ft_made",
    "fg2a": "two_attempted",
    "fg2m": "two_made",
}


def shooting_family_counts(props: Iterable[Any]) -> dict[str, int]:
    from utils.prop_norm import prop_key

    counts = {k: 0 for k in SHOOTING_FAMILIES}
    for raw in props:
        if not _prop_text(raw):
            continue
        fam = _FAMILY_BY_KEY.get(prop_key(raw, "NBA") or "")
        if fam:
            counts[fam] += 1
    return counts


def missing_core_shooting(counts: Mapping[str, int]) -> list[str]:
    """2PT is often a 4-row market; FG/FT/3s absence with a big board is the miss."""
    core = (
        "fg_attempted",
        "fg_made",
        "threes_attempted",
        "threes_made",
        "ft_attempted",
        "ft_made",
    )
    return [k for k in core if int(counts.get(k) or 0) == 0]


def log_shooting_coverage(
    props: Iterable[Any],
    *,
    sport: str,
    n_points: int | None = None,
    slate_date: str = "",
    source: str = "step1",
    league_id: str = "",
) -> dict[str, int]:
    props_list = list(props)
    counts = shooting_family_counts(props_list)
    bits = " ".join(f"{k}={v}" for k, v in counts.items())
    print(f"  [shooting {sport}] {bits}")
    # Durable mix stamp (JSONL) so 3:45 / day-ahead can be audited later.
    try:
        from utils.pp_fetch_prop_mix import append_prop_mix

        append_prop_mix(
            props_list,
            sport=str(sport or ""),
            source=str(source or "step1"),
            slate_date=str(slate_date or ""),
            league_id=str(league_id or ""),
            extra={"shooting_families": counts},
        )
    except Exception as exc:
        print(f"  [WARN] prop-mix log skipped: {exc}")
    pts = n_points
    if pts is None:
        pts = sum(
            1 for p in props_list if "point" in _prop_text(p) and "quarter" not in _prop_text(p)
        )
    missing = missing_core_shooting(counts)
    if is_full_game_hoops(sport) and missing and (pts or 0) >= 20:
        msg = (
            f"{sport} board has {pts} points rows but missing {', '.join(missing)}. "
            "Those markets are on in_game=false (pregame). Re-fetch both flags; "
            "do not keep a Popular/live-only pull."
        )
        print(f"  [WARN] {msg}")
        raise RuntimeError(msg)
    return counts
