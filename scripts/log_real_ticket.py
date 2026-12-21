#!/usr/bin/env python3
"""Append one real PrizePicks slip to data/reports/real_tickets/ (never Card P&L).

Examples:
  py -3.14 scripts/log_real_ticket.py --json path/to/slip.json
  py -3.14 scripts/log_real_ticket.py --from-stdin < slip.json
  py -3.14 scripts/summarize_real_tickets.py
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
    enrich_legs_from_slate,
    load_slips,
    summarize,
)


def _load_payload(args: argparse.Namespace) -> dict:
    if args.json:
        return json.loads(Path(args.json).read_text(encoding="utf-8"))
    if args.from_stdin:
        return json.loads(sys.stdin.read())
    raise SystemExit("Pass --json PATH or --from-stdin")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--json", help="Slip JSON file")
    ap.add_argument("--from-stdin", action="store_true")
    ap.add_argument("--enrich-slate", action="store_true", help="Fill L5/L10/ranks from slate_latest")
    ap.add_argument("--summarize", action="store_true", help="Rebuild summary after append")
    args = ap.parse_args()
    payload = _load_payload(args)
    legs = list(payload.get("legs") or [])
    if args.enrich_slate:
        legs = enrich_legs_from_slate(legs, repo_root=ROOT)
    existing = load_slips(ROOT)
    slip = build_slip(
        date=str(payload.get("date") or payload.get("slate_date") or payload.get("game_date") or ""),
        legs=legs,
        power_or_flex=str(payload.get("power_or_flex") or payload.get("product") or "Power"),
        stake=float(payload.get("stake") or 20),
        exact_quoted_payout=payload.get("exact_quoted_payout")
        if payload.get("exact_quoted_payout") is not None
        else payload.get("quoted_payout"),
        result=str(payload.get("result") or "pending"),
        returned_amount=payload.get("returned_amount")
        if payload.get("returned_amount") is not None
        else payload.get("won"),
        source=str(payload.get("source") or "cli"),
        slip_id=str(payload.get("id") or "") or None,
        notes=str(payload.get("notes") or ""),
        existing=existing,
    )
    meta = append_slip(slip, repo_root=ROOT)
    print(json.dumps({"slip": slip, "meta": meta}, indent=2, ensure_ascii=False))
    if args.summarize or meta.get("checkin_due"):
        summary = summarize(ROOT)
        print(
            f"[real_tickets] summary n={summary.get('n_slips')} "
            f"checkin_due={summary.get('checkin_due')} (trigger={CHECKIN_N})"
        )
    elif meta.get("n_slips", 0) < CHECKIN_N:
        left = CHECKIN_N - int(meta.get("n_slips") or 0)
        print(f"[real_tickets] {left} more slips until check-in summary (~{CHECKIN_N})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
