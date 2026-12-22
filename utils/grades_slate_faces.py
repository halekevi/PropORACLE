"""Per-face aggregates of one day's graded props for the Grades hub Slate view.

A face is pick type + direction (Goblin OVER, Standard OVER, Standard UNDER, Demon OVER).
Only HIT / MISS rows count as decided. Period slates (NBA1Q, NBA1H, WNBA1Q, ...) roll up
into their parent sport, matching the slate_eval report's sport sections.
"""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any, Iterable

FACES: tuple[str, ...] = ("Goblin OVER", "Standard OVER", "Standard UNDER", "Demon OVER")
ALL_FACES = "All"
ALL_SPORTS = "ALL"
TIERS: tuple[str, ...] = ("A", "B", "C", "D")
DEF_TIERS: tuple[str, ...] = ("Elite", "Above Avg", "Avg", "Below Avg", "Weak")

# 2-pick quotes: all-Goblin 1.40x -> sqrt(1/1.4); all-Standard Power 3x -> sqrt(1/3).
BREAK_EVEN: dict[str, float | None] = {
    "Goblin OVER": 84.5,
    "Standard OVER": 57.7,
    "Standard UNDER": 57.7,
    "Demon OVER": None,
}

PLAYER_MIN_DECIDED = 4

_PERIOD_SUFFIX = re.compile(r"(1Q|1H|2H)$")
_DEF_ALIASES = {
    "elite": "Elite",
    "above avg": "Above Avg",
    "above average": "Above Avg",
    "avg": "Avg",
    "average": "Avg",
    "below avg": "Below Avg",
    "below average": "Below Avg",
    "weak": "Weak",
}


def sport_group(sport: Any) -> str:
    s = str(sport or "").strip().upper()
    return _PERIOD_SUFFIX.sub("", s) or s


def face_of(row: dict[str, Any]) -> str | None:
    pt = str(row.get("pick_type") or "").strip().lower()
    d = str(row.get("direction") or row.get("over_under") or "").strip().upper()
    if d in ("MORE", "HIGHER"):
        d = "OVER"
    elif d in ("LESS", "LOWER"):
        d = "UNDER"
    if "goblin" in pt and d == "OVER":
        return "Goblin OVER"
    if "demon" in pt and d == "OVER":
        return "Demon OVER"
    if "standard" in pt and d in ("OVER", "UNDER"):
        return f"Standard {d}"
    return None


def _def_label(raw: Any) -> str | None:
    return _DEF_ALIASES.get(str(raw or "").strip().lower())


def build_slate_faces(props: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate decided props into [hits, decided] cells keyed by sport group and face."""
    totals: dict[str, dict[str, list[int]]] = defaultdict(lambda: defaultdict(lambda: [0, 0]))
    matrix: dict[str, dict[str, dict[str, list[int]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(lambda: [0, 0]))
    )
    deft: dict[str, dict[str, dict[str, dict[str, list[int]]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: [0, 0])))
    )
    players: dict[str, dict[str, dict[tuple[str, str], list[int]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(lambda: [0, 0]))
    )
    prop_tier: dict[str, dict[str, dict[tuple[str, str], list[int]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(lambda: [0, 0]))
    )

    for p in props:
        if not isinstance(p, dict):
            continue
        res = str(p.get("result") or "").strip().upper()
        if res not in ("HIT", "MISS"):
            continue
        face = face_of(p)
        if face is None:
            continue
        hit = 1 if res == "HIT" else 0
        tier = str(p.get("tier") or "").strip().upper()
        dlab = _def_label(p.get("def_tier"))
        player = str(p.get("player") or p.get("player_name") or "").strip()
        team = str(p.get("team") or "").strip()
        prop = str(p.get("prop") or p.get("prop_type") or "").strip() or "Unknown"

        for sg in (sport_group(p.get("sport")), ALL_SPORTS):
            for f in (face, ALL_FACES):
                cell = totals[sg][f]
                cell[0] += hit
                cell[1] += 1
                if player:
                    pc = players[sg][f][(player, team)]
                    pc[0] += hit
                    pc[1] += 1
            if tier in TIERS:
                mc = matrix[sg][face][tier]
                mc[0] += hit
                mc[1] += 1
                pt = prop_tier[sg][face][(prop, tier)]
                pt[0] += hit
                pt[1] += 1
                if dlab:
                    dc = deft[sg][face][dlab][tier]
                    dc[0] += hit
                    dc[1] += 1

    sports_out: dict[str, Any] = {}
    for sg, by_face in totals.items():
        sports_out[sg] = {
            "totals": {f: list(v) for f, v in by_face.items()},
            "matrix": {f: {t: list(c) for t, c in tiers.items()} for f, tiers in matrix[sg].items()},
            "def_tier": {
                f: {d: {t: list(c) for t, c in tiers.items()} for d, tiers in by_def.items()}
                for f, by_def in deft[sg].items()
            },
            "players": {
                f: [[pl, tm, c[0], c[1]] for (pl, tm), c in rows.items() if c[1] >= PLAYER_MIN_DECIDED]
                for f, rows in players[sg].items()
            },
            "prop_tier": {
                f: [[pr, t, c[0], c[1]] for (pr, t), c in rows.items()] for f, rows in prop_tier[sg].items()
            },
        }

    return {
        "faces": list(FACES),
        "tiers": list(TIERS),
        "def_tiers": list(DEF_TIERS),
        "break_even": BREAK_EVEN,
        "player_min_decided": PLAYER_MIN_DECIDED,
        "sports": sports_out,
    }
