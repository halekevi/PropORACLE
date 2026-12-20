"""Safe payout CDP slip trim (CHECK-FIRST companion).

Keeps every tracked/candidate ticket and Ladder Fill ``legs[]`` quote.
Only skips redundant filler/shadow duplicates so coverage data is preserved.

Does NOT authorize removing inline 9PM/5AM Payout CDP — Ladder Fill is a
separate 2PM probe path and recently returned ``no_rows``.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

_KEEP_GROUP_HINTS = (
    "strong",
    "main",
    "goblin",
    "g100",
    "power",
    "flex",
    "mixer",
    "ladder",
    "observe",
)
_SKIP_GROUP_HINTS = (
    "shadow",
    "filler",
    "demo",
    "unused",
    "discard",
)


@dataclass(frozen=True)
class TrimDecision:
    action: str  # keep | skip
    reason: str
    ticket_id: str
    group_name: str
    leg_fingerprint: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def leg_fingerprint(legs: list[dict[str, Any]]) -> str:
    parts: list[str] = []
    for leg in legs or []:
        if not isinstance(leg, dict):
            continue
        parts.append(
            "|".join(
                [
                    str(leg.get("player") or "").strip().lower(),
                    str(leg.get("prop_type") or leg.get("prop") or "").strip().lower(),
                    str(leg.get("direction") or leg.get("dir") or "OVER").strip().upper(),
                    str(leg.get("line") or "").strip(),
                    str(leg.get("pick_type") or leg.get("pick") or "").strip().lower(),
                ]
            )
        )
    parts.sort()
    blob = "\n".join(parts)
    return hashlib.sha1(blob.encode("utf-8")).hexdigest()[:16]


def _group_l(name: str) -> str:
    return re.sub(r"\s+", " ", str(name or "").strip().lower())


def classify_slip(slip: dict[str, Any], *, seen_fps: set[str] | None = None) -> TrimDecision:
    tid = str(slip.get("ticket_id") or "").strip()
    group = str(slip.get("group_name") or slip.get("name") or "")
    gl = _group_l(group)
    legs = slip.get("legs") if isinstance(slip.get("legs"), list) else []
    fp = leg_fingerprint(legs)

    # Always keep Ladder Fill / probe quotes and STRONG/MAIN builders.
    if slip.get("ladder_fill") or slip.get("probe") == "ladder_fill" or "ladder" in gl:
        return TrimDecision("keep", "ladder_fill", tid, group, fp)
    if slip.get("strong_builder") or slip.get("slip_type") in {"strong", "main", "g100"}:
        return TrimDecision("keep", "tracked_ticket", tid, group, fp)
    if any(h in gl for h in _KEEP_GROUP_HINTS) and not any(h in gl for h in _SKIP_GROUP_HINTS):
        # First occurrence of a keep-ish group wins; later exact dupes can skip.
        if seen_fps is not None and fp in seen_fps:
            return TrimDecision("skip", "duplicate_leg_fingerprint", tid, group, fp)
        return TrimDecision("keep", "candidate_group", tid, group, fp)
    if any(h in gl for h in _SKIP_GROUP_HINTS):
        return TrimDecision("skip", "filler_or_shadow_group", tid, group, fp)
    if seen_fps is not None and fp in seen_fps:
        return TrimDecision("skip", "duplicate_leg_fingerprint", tid, group, fp)
    # Unknown groups: keep (fail closed — never drop coverage blindly).
    return TrimDecision("keep", "unknown_keep", tid, group, fp)


def trim_slips(slips: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[TrimDecision]]:
    kept: list[dict[str, Any]] = []
    decisions: list[TrimDecision] = []
    seen: set[str] = set()
    for slip in slips:
        if not isinstance(slip, dict):
            continue
        d = classify_slip(slip, seen_fps=seen)
        decisions.append(d)
        if d.action == "keep":
            kept.append(slip)
            if d.leg_fingerprint:
                seen.add(d.leg_fingerprint)
    return kept, decisions


def estimate_seconds_saved(n_skipped: int, *, sec_per_slip: float = 25.0) -> float:
    return round(max(0, int(n_skipped)) * float(sec_per_slip), 1)


def audit_tickets_file(path: Path) -> dict[str, Any]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    slips: list[dict[str, Any]] = []
    for g in data.get("groups") or []:
        if not isinstance(g, dict):
            continue
        gname = str(g.get("group_name") or g.get("name") or "")
        for t in g.get("tickets") or []:
            if isinstance(t, dict):
                row = dict(t)
                row.setdefault("group_name", gname)
                slips.append(row)
    kept, decisions = trim_slips(slips)
    n_skip = sum(1 for d in decisions if d.action == "skip")
    return {
        "tickets_path": str(path),
        "n_input": len(slips),
        "n_kept": len(kept),
        "n_skipped": n_skip,
        "est_seconds_saved": estimate_seconds_saved(n_skip),
        "inline_payout_cdp": "KEEP — Ladder Fill is not a proven replacement (no_rows today)",
        "decisions": [d.to_dict() for d in decisions],
    }
