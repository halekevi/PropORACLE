#!/usr/bin/env python3
"""Rebuild real-ticket EV/ROI summary. Standard / Goblin / Demon stay separate.

Re-run after ~30 logged slips (sample-size trigger) and on any check-in.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.real_ticket_log import CHECKIN_N, format_summary_md, summarize  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--json-only", action="store_true")
    args = ap.parse_args()
    summary = summarize(ROOT)
    if args.json_only:
        print(json.dumps(summary, indent=2, ensure_ascii=False))
    else:
        print(format_summary_md(summary))
        print(
            f"\n[real_tickets] n={summary.get('n_slips')} "
            f"checkin_due={summary.get('checkin_due')} (trigger≈{CHECKIN_N})"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
