"""Which grade_history tracks belong on each Income tab.

Tabs: Card | Manual | Paper — never one combined total with paper.
Goblin-100 rows roll into Card (no separate G100 tab).
Paper is excluded from real P&L.
"""
from __future__ import annotations

from typing import Any

G100_START = "2026-08-26"  # retained for pick-block / history notes
G70_START = G100_START  # legacy alias

# Playable card (MAIN + Goblin-100). Paper / shadows / YOLO stay out.
CARD_TRACKS = frozenset(
    {
        "",
        "legacy",
        "unknown",
        "graded_main",
        "high_prob_std_gob",
        "standard_only",
        "goblin100",
        "goblin70",
        "goblin_only",
        "goblin_only_3leg",
    }
)

G100_TRACKS = frozenset(
    {
        "goblin100",
        "goblin70",
        "goblin_only",
        "goblin_only_3leg",
    }
)
G70_TRACKS = G100_TRACKS

PAPER_TRACKS = frozenset(
    {
        "paper",
        "paper_tickets",
        "paper_tier_a",
        "paper_tier_b",
    }
)

# Hand-logged PrizePicks slips — never Card / Manual / Paper rollups.
REAL_TICKET_TRACKS = frozenset(
    {
        "real",
        "real_tickets",
        "real_ticket",
    }
)


def norm_track(raw: object) -> str:
    return str(raw or "").strip().lower()


def is_paper_track(raw: object) -> bool:
    t = norm_track(raw)
    if t in PAPER_TRACKS:
        return True
    return t.startswith("paper")


def is_real_ticket_track(raw: object) -> bool:
    t = norm_track(raw)
    if t in REAL_TICKET_TRACKS:
        return True
    return t.startswith("real_ticket")


def is_g100_track(raw: object) -> bool:
    """True for Goblin-100 history tracks (still Card for Income; used for pick_blocks)."""
    t = norm_track(raw)
    if is_paper_track(t) or is_real_ticket_track(t):
        return False
    if t in G100_TRACKS:
        return True
    if t.startswith("goblin100") or t.startswith("goblin70"):
        return True
    return False


def is_g70_track(raw: object) -> bool:
    """Legacy alias for Goblin-100 history tracks."""
    return is_g100_track(raw)


def is_card_track(raw: object) -> bool:
    """Playable card — MAIN + Goblin-100. Not paper, shadows, YOLO, or long parlays.

    ``high_prob_std_gob`` is the shipped MAIN pool_mode name that ticket eval
    writes from 2026-09-19 onward (same card as ``graded_main``).
    """
    t = norm_track(raw)
    if is_paper_track(t) or is_real_ticket_track(t):
        return False
    if "yolo" in t:
        return False
    if t in {"long_parlay", "goblin100_yolo", "goblin70_yolo"}:
        return False
    if t.startswith("strong_") or t.startswith("winrate_"):
        return False
    if is_g100_track(t):
        return True
    return t in CARD_TRACKS


def row_in_scope(row: dict[str, Any], *, scope: str) -> bool:
    """scope: card | paper | all (all = debug only; Income UI must not sum Card+Paper)."""
    s = str(scope or "card").strip().lower()
    if s == "all":
        return True
    if s == "paper":
        return is_paper_track(row.get("track")) or bool(row.get("paper"))
    if s in {"real", "real_tickets"}:
        return is_real_ticket_track(row.get("track")) or bool(row.get("exclude_from_card"))
    # legacy "g100" scope → Card (G100 tab removed; Goblin-100 is inside Card)
    if s in {"g100", "g70"}:
        return is_card_track(row.get("track"))
    return is_card_track(row.get("track"))
