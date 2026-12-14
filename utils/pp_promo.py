"""PrizePicks discount / promo (taco) markers on a projection.

Goblin and Demon are separate soft/hard ladders. A taco / flash-sale line is
its own face: store the posted line, the original/standard line, and the
promo flags. Do not fold these into Goblin or Standard.
"""
from __future__ import annotations

from typing import Any

_PICK = {
    "goblin": "Goblin",
    "demon": "Demon",
    "standard": "Standard",
    # Promo / flash / taco faces — keep off the Standard / Goblin / Demon books.
    "promo": "Discount",
    "flash": "Discount",
    "flash_sale": "Discount",
    "discount": "Discount",
    "taco": "Discount",
}


def _num(value: object) -> float | None:
    try:
        if value is None or value == "":
            return None
        return round(float(value), 2)
    except (TypeError, ValueError):
        return None


def extract_promo_fields(attrs: dict[str, Any] | None) -> dict[str, Any]:
    """Pull every discount/promo marker from a PrizePicks projection attributes dict.

    Field names observed on the live API (2026-12-09):
      line_score, standard_line, flash_sale_line_score, is_promo, odds_type
    Older code looked for flash_sale_line (missing the _score suffix) and used
    it only as a Standard-line fallback, then dropped it.
    """
    a = attrs if isinstance(attrs, dict) else {}
    # Live taco example (Jefferson Rec Yards, 2026-12-09):
    #   line_score=81.5 (strikethrough / pre-discount face)
    #   flash_sale_line_score=56.5 (taco / playable face)
    #   is_promo=true, odds_type=standard, standard_line=null
    board_line = _num(a.get("line_score", a.get("line")))
    standard = _num(
        a.get("standard_line")
        or a.get("standard_score")
        or a.get("baseline")
    )
    flash = _num(
        a.get("flash_sale_line_score")
        or a.get("flash_sale_line")
        or a.get("flash_sale")
    )
    is_promo = a.get("is_promo")
    if isinstance(is_promo, str):
        is_promo_b = is_promo.strip().lower() in {"1", "true", "yes", "y"}
    else:
        is_promo_b = bool(is_promo)
    promo_text = str(
        a.get("promo_text")
        or a.get("promo_label")
        or a.get("promotion")
        or a.get("custom_image")
        or ""
    ).strip()
    odds = str(a.get("odds_type") or a.get("pick_type") or "").strip().lower()
    pick = _PICK.get(odds, "")

    is_discount = bool(
        pick == "Discount"
        or is_promo_b
        or (flash is not None and board_line is not None and flash != board_line and odds in {"", "standard"})
    )
    if is_discount:
        pick = "Discount"
    elif not pick:
        pick = "Standard" if odds in {"", "standard"} else (odds.title() if odds else "Standard")
        if pick not in {"Goblin", "Standard", "Demon", "Discount"}:
            pick = odds.title() if odds else "Standard"

    # Playable line: taco/flash face when present; otherwise the board line.
    if is_discount and flash is not None:
        line = flash
        discounted = flash
        original = board_line if board_line is not None else standard
    else:
        line = board_line
        discounted = None
        original = None
        if (
            odds in {"", "standard"}
            and standard is not None
            and board_line is not None
            and standard != board_line
            and abs(standard - board_line) >= 0.5
        ):
            # Rare: standard_line filled, odds still "standard", no flash field.
            is_discount = True
            pick = "Discount"
            line = board_line
            discounted = board_line
            original = standard

    return {
        "line": line,
        "board_line": board_line,
        "standard_line": standard if standard is not None else (original if is_discount else None),
        "flash_sale_line": flash,
        "is_promo": int(bool(is_promo_b or (is_discount and flash is not None))),
        "promo_text": promo_text,
        "original_line": original,
        "discounted_line": discounted if is_discount else None,
        "pick_type": pick,
        "is_discount": int(bool(is_discount)),
        "odds_type_raw": odds,
    }
