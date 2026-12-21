#!/usr/bin/env python3
"""Seed the real-ticket log from a PrizePicks settled parse (e.g. logs/_pp_slips_parsed.json).

Does not touch Card / Manual Income. Mixed Standard/Goblin slips keep
exact_quoted_payout null unless the parse already has a real multiplier.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.real_ticket_log import (  # noqa: E402
    CHECKIN_N,
    append_slip,
    build_slip,
    load_slips,
    normalize_pick_type,
    slip_from_pp_parsed,
    summarize,
)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--json",
        default=str(ROOT / "logs" / "_pp_slips_parsed.json"),
        help="Parsed PrizePicks slips JSON array",
    )
    ap.add_argument("--limit", type=int, default=0, help="Optional max slips to import")
    ap.add_argument("--summarize", action="store_true")
    args = ap.parse_args()
    path = Path(args.json)
    if not path.is_file():
        print(f"missing {path}", file=sys.stderr)
        return 1
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        print("expected a JSON array of slips", file=sys.stderr)
        return 1
    if args.limit and args.limit > 0:
        raw = raw[: args.limit]
    existing = load_slips(ROOT)
    have = {str(row.get("id") or "") for row in existing}
    added = 0
    skipped = 0
    for item in raw:
        if not isinstance(item, dict):
            continue
        try:
            draft = slip_from_pp_parsed(item)
        except ValueError as exc:
            print(f"skip: {exc}")
            skipped += 1
            continue
        sid = str(draft.get("id") or item.get("id") or "")
        if sid and sid in have:
            skipped += 1
            continue
        # Rebuild with growing existing so same-day duplicate players flag correctly.
        # Drop invented quotes on mixed-face imports (safety).
        quoted = draft.get("exact_quoted_payout")
        faces = {normalize_pick_type(leg.get("pick_type")) for leg in draft.get("legs") or []}
        if len(faces) > 1:
            quoted = None
        slip = build_slip(
            date=draft["date"],
            legs=draft["legs"],
            power_or_flex=draft["power_or_flex"],
            stake=draft["stake"],
            exact_quoted_payout=quoted,
            result=draft["result"],
            returned_amount=draft.get("returned_amount"),
            source="pp_import",
            slip_id=sid or None,
            notes=draft.get("notes") or "imported from PrizePicks settled history",
            existing=existing,
            payout_curve=draft.get("payout_curve"),
        )
        append_slip(slip, repo_root=ROOT)
        existing.append(slip)
        have.add(str(slip.get("id") or ""))
        added += 1
    print(json.dumps({"added": added, "skipped": skipped, "total": len(existing)}, indent=2))
    if args.summarize or len(existing) >= CHECKIN_N:
        summarize(ROOT)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
