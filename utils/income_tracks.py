"""Which grade_history tracks belong on each Income tab.

Tabs: Card | Manual | Paper — never one combined total with paper.
Goblin-70 rows roll into Card (no separate G70 tab).
Paper is excluded from real P&L.
"""
from __future__ import annotations

from typing import Any

G70_START = "2026-08-26"  # retained for pick-block / history notes

# Playable card (MAIN + Goblin-70). Paper / shadows / YOLO stay out.
CARD_TRACKS = frozenset(
    {
        "",
        "legacy",
        "unknown",
        "graded_main",
        "high_prob_std_gob",
        "standard_only",
        "goblin70",
        "goblin_only",
        "goblin_only_3leg",
    }
)

G70_TRACKS = frozenset(
    {
        "goblin70",
        "goblin_only",
        "goblin_only_3leg",
    }
)

PAPER_TRACKS = frozenset(
    {
        "paper",
        "paper_tickets",
        "paper_tier_a",
        "paper_tier_b",
    }
)


def norm_track(raw: object) -> str:
    return str(raw or "").strip().lower()


def is_paper_track(raw: object) -> bool:
    t = norm_track(raw)
    if t in PAPER_TRACKS:
        return True
    return t.startswith("paper")


def is_g70_track(raw: object) -> bool:
    """True for Goblin-70 history tracks (still Card for Income; used for pick_blocks)."""
    t = norm_track(raw)
    if is_paper_track(t):
        return False
    if t in G70_TRACKS:
        return True
    if t.startswith("goblin70"):
        return True
    return False


def is_card_track(raw: object) -> bool:
    """Playable card — MAIN + Goblin-70. Not paper, shadows, YOLO, or long parlays.

    ``high_prob_std_gob`` is the shipped MAIN pool_mode name that ticket eval
    writes from 2026-09-19 onward (same card as ``graded_main``).
    """
    t = norm_track(raw)
    if is_paper_track(t):
        return False
    if "yolo" in t:
        return False
    if t in {"long_parlay", "goblin70_yolo"}:
        return False
    if t.startswith("strong_") or t.startswith("winrate_"):
        return False
    if is_g70_track(t):
        return True
    return t in CARD_TRACKS


def row_in_scope(row: dict[str, Any], *, scope: str) -> bool:
    """scope: card | paper | all (all = debug only; Income UI must not sum Card+Paper)."""
    s = str(scope or "card").strip().lower()
    if s == "all":
        return True
    if s == "paper":
        return is_paper_track(row.get("track")) or bool(row.get("paper"))
    # legacy "g70" scope → Card (G70 tab removed; Goblin-70 is inside Card)
    if s == "g70":
        return is_card_track(row.get("track"))
    return is_card_track(row.get("track"))
