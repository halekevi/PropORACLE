"""Which grade_history tracks belong on each Income tab.

Tabs stay separate — never one combined Card+G70+Manual+Paper total.
Paper is excluded from real P&L tabs.
"""
from __future__ import annotations

from typing import Any

G70_START = "2026-08-26"

# Playable MAIN card (no Goblin-70 — that is its own tab).
CARD_TRACKS = frozenset(
    {
        "",
        "legacy",
        "unknown",
        "graded_main",
        "high_prob_std_gob",
        "standard_only",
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
    t = norm_track(raw)
    if is_paper_track(t):
        return False
    if t in G70_TRACKS:
        return True
    if t.startswith("goblin70"):
        return True
    return False


def is_card_track(raw: object) -> bool:
    """MAIN card only — not G70, not paper, not shadows / YOLO / long parlays.

    ``high_prob_std_gob`` is the shipped MAIN pool_mode name that ticket eval
    writes from 2026-09-19 onward (same card as ``graded_main``).
    """
    t = norm_track(raw)
    if is_paper_track(t) or is_g70_track(t):
        return False
    if "yolo" in t:
        return False
    if t in {"long_parlay", "goblin70_yolo"}:
        return False
    if t.startswith("strong_") or t.startswith("winrate_"):
        return False
    return t in CARD_TRACKS


def row_in_scope(row: dict[str, Any], *, scope: str) -> bool:
    """scope: card | g70 | paper | all (all = debug only; Income UI must not sum tabs)."""
    s = str(scope or "card").strip().lower()
    if s == "all":
        return True
    if s == "paper":
        return is_paper_track(row.get("track")) or bool(row.get("paper"))
    if s == "g70":
        if not is_g70_track(row.get("track")):
            return False
        return str(row.get("date") or "")[:10] >= G70_START
    # card
    return is_card_track(row.get("track"))
