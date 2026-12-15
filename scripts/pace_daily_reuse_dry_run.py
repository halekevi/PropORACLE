#!/usr/bin/env python3
"""Dry-run Pace → Daily reuse decisions (no PrizePicks, no writes by default).

  py -3.14 scripts/pace_daily_reuse_dry_run.py --slate 2026-12-16 --window 5AM
  py -3.14 scripts/pace_daily_reuse_dry_run.py --slate 2026-12-16 --window 9PM --sports NBA,CBB,NHL
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.pace_daily_reuse import plan_or_materialize  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--slate", required=True, help="Target slate date YYYY-MM-DD")
    ap.add_argument("--window", default="", help="5AM / 9PM / etc.")
    ap.add_argument(
        "--sports",
        default="NBA,CBB,NHL,NFL,Soccer,Tennis,NBA1Q,NBA1H,NHL1P",
        help="Comma-separated sports",
    )
    ap.add_argument("--ledger", default="", help="Override PROPORACLE_PACE_LEDGER_ROOT")
    args = ap.parse_args()
    root = Path(args.ledger) if args.ledger else None
    out = []
    for sport in [s.strip() for s in args.sports.split(",") if s.strip()]:
        out.append(
            plan_or_materialize(
                sport,
                args.slate,
                window=args.window,
                dry_run=True,
                root=root,
            )
        )
    print(json.dumps({"slate": args.slate, "window": args.window, "decisions": out}, indent=2))
    reuse = sum(1 for d in out if d.get("action") == "reuse")
    fetch = sum(1 for d in out if d.get("action") == "fetch")
    print(f"summary reuse={reuse} fetch={fetch}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
