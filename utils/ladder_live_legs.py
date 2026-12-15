"""Ensure payout_ladder_live_cdp rows keep non-empty legs[] (no PrizePicks calls)."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from utils.observe_leg_snapshot import leg_snapshot

ROOT = Path(__file__).resolve().parents[1]
LIVE_CDP = ROOT / "ui_runner" / "data" / "payout_ladder_live_cdp.json"


def _legs_missing(row: dict) -> bool:
    legs = row.get("legs")
    return not (isinstance(legs, list) and any(isinstance(x, dict) for x in legs))


def _iter_ticket_maps(search_roots: list[Path]) -> dict[str, dict]:
    """ticket_id -> ticket dict from local JSON archives only."""
    out: dict[str, dict] = {}
    patterns = (
        "**/tickets_latest.json",
        "**/tickets_day_ahead.json",
        "**/combined_slate_tickets*.json",
        "**/probe_tickets_*.json",
        "**/payout_ladder_fill_*.json",
    )
    for root in search_roots:
        if not root.is_dir() and not root.is_file():
            continue
        paths: list[Path] = []
        if root.is_file():
            paths = [root]
        else:
            for pat in patterns:
                paths.extend(root.glob(pat))
        for path in paths:
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            tickets: list[dict] = []
            if isinstance(data, dict):
                if isinstance(data.get("groups"), list):
                    for g in data["groups"]:
                        if isinstance(g, dict):
                            tickets.extend(
                                t for t in (g.get("tickets") or []) if isinstance(t, dict)
                            )
                if isinstance(data.get("slips"), list):
                    tickets.extend(t for t in data["slips"] if isinstance(t, dict))
                if isinstance(data.get("tickets"), list):
                    tickets.extend(t for t in data["tickets"] if isinstance(t, dict))
            for t in tickets:
                tid = str(t.get("ticket_id") or "").strip()
                raw_legs = t.get("legs") if isinstance(t.get("legs"), list) else []
                if tid and raw_legs and tid not in out:
                    out[tid] = t
    return out


def snapshot_ticket_legs(ticket: dict) -> list[dict]:
    legs = ticket.get("legs") if isinstance(ticket.get("legs"), list) else []
    out = []
    for leg in legs:
        if not isinstance(leg, dict):
            continue
        snap = leg_snapshot(leg)
        if snap.get("player") and snap.get("prop"):
            out.append(snap)
    return out


def tag_and_backfill_missing_legs(
    live_path: Path | None = None,
    *,
    search_roots: list[Path] | None = None,
    write: bool = True,
) -> dict[str, int]:
    """Tag historical empty legs[]; backfill only on exact ticket_id match.

    Never invents players/lines. Unmatched empties get legs_status=historical_omit.
    """
    path = Path(live_path or LIVE_CDP)
    if not path.is_file():
        return {"rows": 0, "missing": 0, "backfilled": 0, "tagged_omit": 0}
    data = json.loads(path.read_text(encoding="utf-8"))
    rows = data.get("rows") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return {"rows": 0, "missing": 0, "backfilled": 0, "tagged_omit": 0}

    roots = search_roots or [
        ROOT / "ui_runner",
        ROOT / "outputs",
        ROOT / "data" / "cache",
        ROOT / "logs",
    ]
    by_id = _iter_ticket_maps(roots)
    missing = 0
    backfilled = 0
    tagged = 0
    for row in rows:
        if not isinstance(row, dict) or not _legs_missing(row):
            # Ensure modern rows are marked ok when legs exist.
            if isinstance(row, dict) and not _legs_missing(row) and not row.get("legs_status"):
                row["legs_status"] = "ok"
            continue
        missing += 1
        tid = str(row.get("ticket_id") or "").strip()
        ticket = by_id.get(tid) if tid else None
        if ticket:
            snaps = snapshot_ticket_legs(ticket)
            if snaps:
                row["legs"] = snaps
                row["legs_status"] = "backfilled_exact_ticket"
                row["n_legs"] = str(len(snaps))
                backfilled += 1
                continue
        row["legs"] = []
        row["legs_status"] = "historical_omit"
        tagged += 1

    if write:
        path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    return {
        "rows": len(rows),
        "missing": missing,
        "backfilled": backfilled,
        "tagged_omit": tagged,
    }
