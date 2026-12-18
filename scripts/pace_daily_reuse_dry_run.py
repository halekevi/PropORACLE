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
    ap.add_argument(
        "--apply",
        action="store_true",
        help="Materialize reusable boards into outputs/<slate>/… step1 CSVs",
    )
    ap.add_argument(
        "--dest-map-json",
        default="",
        help="Optional JSON object {SPORT: step1_csv_path} for --apply",
    )
    args = ap.parse_args()
    root = Path(args.ledger) if args.ledger else None
    dest_map: dict[str, str] = {}
    if args.dest_map_json:
        dest_map = json.loads(Path(args.dest_map_json).read_text(encoding="utf-8"))
    out = []
    for sport in [s.strip() for s in args.sports.split(",") if s.strip()]:
        dest = None
        if args.apply:
            key = sport.strip().upper()
            raw = dest_map.get(key) or dest_map.get(sport)
            if raw:
                dest = Path(raw)
        out.append(
            plan_or_materialize(
                sport,
                args.slate,
                window=args.window,
                dest=dest,
                dry_run=not args.apply,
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
