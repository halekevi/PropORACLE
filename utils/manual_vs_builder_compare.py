"""Same-slate manual vs builder pick comparison, always segmented by pick_type.

Never mix Standard / Goblin / Demon in one bucket. Leg-level hit rates and
feature breakdowns; slip ROI only for pure same-pick_type slips.
"""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

from utils.manual_leg_snapshot import _num, _pick_norm

REPO = Path(__file__).resolve().parents[1]
PICK_TYPES = ("Standard", "Goblin", "Demon")


def _bucket(raw: object) -> str:
    """Map continuous values into coarse bins for breakdown tables."""
    v = _num(raw)
    if v is None:
        return "unknown"
    if isinstance(raw, (int, float)) and float(raw) == float(int(raw)) and abs(v) <= 12:
        return str(int(v))
    if v < 0.05:
        return "0-0.05"
    if v < 0.10:
        return "0.05-0.10"
    if v < 0.20:
        return "0.10-0.20"
    return "0.20+"


def _leg_hit(leg: dict[str, Any]) -> bool | None:
    mark = str(leg.get("result") or leg.get("grade") or leg.get("status") or "").strip().upper()
    if mark in ("HIT", "WON", "WIN", "CORRECT"):
        return True
    if mark in ("MISS", "LOST", "LOSS", "INCORRECT"):
        return False
    return None


def _iter_ticket_legs(payload: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for group in payload.get("groups") or []:
        if not isinstance(group, dict):
            continue
        gname = str(group.get("group_name") or "")
        if gname.upper().startswith("MANUAL") or gname.upper().startswith("MY SLIP"):
            continue
        for ticket in group.get("tickets") or []:
            if not isinstance(ticket, dict):
                continue
            for leg in ticket.get("legs") or []:
                if isinstance(leg, dict):
                    item = dict(leg)
                    item["_group_name"] = gname
                    out.append(item)
    return out


def load_builder_legs(slate_date: str, *, root: Path | None = None) -> list[dict[str, Any]]:
    root = Path(root or REPO)
    day = str(slate_date or "")[:10]
    paths = [
        root / "outputs" / day / "tickets_latest.json",
        root / "ui_runner" / "templates" / "tickets_latest.json",
        root / "ui_runner" / "runtime" / "tickets_latest.json",
        root / "outputs" / day / f"combined_tickets_{day}.json",
    ]
    for path in paths:
        if not path.is_file():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(data, dict):
            continue
        # Prefer matching slate_date when stamped
        stamped = str(data.get("slate_date") or data.get("date") or "")[:10]
        if stamped and stamped != day:
            continue
        return _iter_ticket_legs(data)
    return []


def legs_from_manual_rows(rows: list[dict[str, Any]], slate_date: str) -> list[dict[str, Any]]:
    day = str(slate_date or "")[:10]
    out: list[dict[str, Any]] = []
    for row in rows or []:
        if str(row.get("slate_date") or "")[:10] != day:
            continue
        snap = row.get("snapshot") if isinstance(row.get("snapshot"), dict) else {}
        gname = str(snap.get("group_name") or "").upper()
        if not (gname.startswith("MANUAL") or gname.startswith("MY SLIP") or not gname):
            # Builder-marked placings are not manual
            if "GOBLIN-70" in gname or "STRONG" in gname:
                continue
        for leg in snap.get("legs") or []:
            if isinstance(leg, dict):
                item = dict(leg)
                item["_stake"] = row.get("stake")
                item["_fingerprint"] = row.get("fingerprint")
                item["_slip_result"] = snap.get("result") or row.get("result")
                item["_slip_net"] = snap.get("net") or snap.get("pnl")
                out.append(item)
    return out


def _rate(hits: int, n: int) -> float | None:
    if n <= 0:
        return None
    return round(hits / n, 4)


def _breakdown(legs: list[dict[str, Any]], key_fn) -> dict[str, dict[str, Any]]:
    buckets: dict[str, list[bool | None]] = defaultdict(list)
    for leg in legs:
        buckets[str(key_fn(leg))].append(_leg_hit(leg))
    out: dict[str, dict[str, Any]] = {}
    for key, marks in sorted(buckets.items()):
        known = [m for m in marks if m is not None]
        hits = sum(1 for m in known if m)
        out[key] = {
            "n": len(marks),
            "graded": len(known),
            "hits": hits,
            "hit_rate": _rate(hits, len(known)),
        }
    return out


def summarize_legs(legs: list[dict[str, Any]]) -> dict[str, Any]:
    known = [m for m in (_leg_hit(leg) for leg in legs) if m is not None]
    hits = sum(1 for m in known if m)
    return {
        "n_legs": len(legs),
        "graded": len(known),
        "hits": hits,
        "hit_rate": _rate(hits, len(known)),
        "by_prop_type": _breakdown(legs, lambda leg: str(leg.get("prop_type") or "unknown")),
        "by_L5": _breakdown(legs, lambda leg: str(int(v)) if (v := _num(leg.get("L5") or leg.get("l5"))) is not None else "unknown"),
        "by_L10": _breakdown(legs, lambda leg: str(int(v)) if (v := _num(leg.get("L10") or leg.get("l10"))) is not None else "unknown"),
        "by_norm_gap": _breakdown(legs, lambda leg: _bucket(leg.get("norm_gap"))),
        "by_defense_tier": _breakdown(
            legs,
            lambda leg: str(leg.get("defense_tier") or leg.get("DEF_TIER") or "unknown").strip() or "unknown",
        ),
    }


def pure_slip_roi(
    rows: list[dict[str, Any]],
    *,
    slate_date: str,
    pick_type: str,
) -> dict[str, Any]:
    """ROI for MANUAL slips whose every leg is the given pick_type."""
    day = str(slate_date or "")[:10]
    want = _pick_norm(pick_type)
    stake_sum = 0.0
    net_sum = 0.0
    n = 0
    for row in rows or []:
        if str(row.get("slate_date") or "")[:10] != day:
            continue
        snap = row.get("snapshot") if isinstance(row.get("snapshot"), dict) else {}
        legs = [leg for leg in (snap.get("legs") or []) if isinstance(leg, dict)]
        if not legs:
            continue
        if any(_pick_norm(leg.get("pick_type")) != want for leg in legs):
            continue
        try:
            stake = float(row.get("stake") if row.get("stake") is not None else snap.get("stake") or 0)
        except (TypeError, ValueError):
            stake = 0.0
        net = _num(snap.get("net") if snap.get("net") is not None else snap.get("pnl"))
        if net is None:
            continue
        stake_sum += stake
        net_sum += net
        n += 1
    roi = round(net_sum / stake_sum, 4) if stake_sum else None
    return {"n_slips": n, "stake_sum": round(stake_sum, 2), "net_sum": round(net_sum, 2), "roi": roi}


def compare_manual_vs_builder(
    *,
    slate_date: str,
    manual_rows: list[dict[str, Any]],
    root: Path | None = None,
) -> dict[str, Any]:
    """Return per-pick_type comparison blocks (never mixed)."""
    day = str(slate_date or "")[:10]
    manual_legs = legs_from_manual_rows(manual_rows, day)
    builder_legs = load_builder_legs(day, root=root)
    by_pick: dict[str, Any] = {}
    for pick in PICK_TYPES:
        m_legs = [leg for leg in manual_legs if _pick_norm(leg.get("pick_type")) == pick]
        b_legs = [leg for leg in builder_legs if _pick_norm(leg.get("pick_type")) == pick]
        by_pick[pick] = {
            "pick_type": pick,
            "manual": summarize_legs(m_legs),
            "builder": summarize_legs(b_legs),
            "manual_pure_slip_roi": pure_slip_roi(manual_rows, slate_date=day, pick_type=pick),
        }
    return {
        "slate_date": day,
        "segmented_by": "pick_type",
        "pick_types": list(PICK_TYPES),
        "by_pick_type": by_pick,
    }
