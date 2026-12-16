#!/usr/bin/env python3
"""Print NBA prop-type mix from the durable per-fetch JSONL log.

Example (after tomorrow's 3:45 run):
  py -3.14 scripts/report_pp_fetch_prop_mix.py --sport NBA --date 2026-04-17
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sport", default="NBA")
    ap.add_argument("--date", default="", help="Slate date YYYY-MM-DD")
    ap.add_argument("--after", default="", help="Only rows with ts_et >= this")
    ap.add_argument(
        "--log",
        default="",
        help="Override JSONL path (default data/reports/pp_fetch_prop_mix.jsonl)",
    )
    ap.add_argument("--json", action="store_true", help="Dump raw filtered rows")
    args = ap.parse_args()

    from utils.pp_fetch_prop_mix import DEFAULT_LOG, load_mix_rows, window_bucket

    path = Path(args.log) if args.log else DEFAULT_LOG
    sport = str(args.sport or "NBA").strip().upper()
    rows = []
    for row in load_mix_rows(path):
        if str(row.get("sport") or "").upper() != sport:
            continue
        if args.date:
            sd = str(row.get("slate_date") or "")
            if sd and sd != args.date:
                continue
        ts = str(row.get("ts_et") or "")
        if args.after and ts < args.after:
            continue
        item = dict(row)
        item["window"] = window_bucket(ts)
        rows.append(item)

    if not rows:
        print(f"No {sport} prop-mix rows in {path}" + (f" for {args.date}" if args.date else ""))
        return 1

    if args.json:
        print(json.dumps(rows, indent=2, default=str))
        return 0

    print(f"prop-mix log={path} sport={sport} rows={len(rows)}")
    for row in rows:
        g = row.get("by_group") or {}
        top = list((row.get("by_prop_type") or {}).items())[:12]
        top_s = ", ".join(f"{k}:{v}" for k, v in top)
        print(
            f"  {row.get('ts_et')} window={row.get('window')} "
            f"slate={row.get('slate_date') or '-'} source={row.get('source')} "
            f"n={row.get('n_rows')} core={g.get('core', 0)} "
            f"shooting={g.get('shooting_volume', 0)} other={g.get('other', 0)}"
        )
        print(f"    types: {top_s}")
        if not g.get("shooting_volume"):
            print("    *** shooting/volume props MISSING on this fetch ***")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
