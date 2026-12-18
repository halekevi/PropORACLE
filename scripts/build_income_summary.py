#!/usr/bin/env python3
"""Rebuild income_summary.json from grade_history (no PrizePicks, no graded_props).

  py -3.14 scripts/build_income_summary.py

Run after build_ticket_eval / sync_grade_history_to_templates so /income can
read a small stamp + headline file instead of scanning graded_props.
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.income_summary import write_income_summary  # noqa: E402


def main() -> int:
    payload = write_income_summary(ROOT, templates_dir=ROOT / "ui_runner" / "templates")
    tabs = payload.get("tabs") or {}
    card = (tabs.get("card") or {}).get("headline") or {}
    print(
        f"[income_summary] built_at={payload.get('built_at')} "
        f"history_rows={payload.get('history_rows')} "
        f"card_net={card.get('net_dollars')} "
        f"card_tickets={card.get('tickets')}"
    )
    for p in payload.get("_written") or []:
        print(f"  wrote {p}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
