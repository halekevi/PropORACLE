"""Backfill board-feature snapshots onto existing /account placed MANUAL slips.

Uses only local boards with fetched_at strictly before placed_at and game start.
Labels enriched legs with snapshot_source=backfill. Does not call PrizePicks.

Usage:
  py -3 scripts/backfill_manual_leg_snapshots.py
  py -3 scripts/backfill_manual_leg_snapshots.py --dry-run
  py -3 scripts/backfill_manual_leg_snapshots.py --slate 2026-12-15
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--slate", default="", help="Only this slate_date YYYY-MM-DD")
    ap.add_argument("--limit", type=int, default=5000)
    ap.add_argument("--root", default="", help="Repo root override for board lookup")
    args = ap.parse_args()

    from ui_runner import account_store as store
    from utils.manual_leg_snapshot import backfill_snapshot_on_placed_row

    root = Path(args.root).resolve() if args.root else ROOT
    day_filter = str(args.slate or "").strip()[:10]
    rows = store.list_all_placed_rows(limit=int(args.limit))
    scanned = 0
    updated = 0
    matched_legs = 0
    unmatched_legs = 0
    skipped = 0
    for row in rows:
        if day_filter and str(row.get("slate_date") or "")[:10] != day_filter:
            continue
        snap = row.get("snapshot") if isinstance(row.get("snapshot"), dict) else None
        if not snap:
            skipped += 1
            continue
        gname = str(snap.get("group_name") or "").upper()
        if gname and not (gname.startswith("MANUAL") or gname.startswith("MY SLIP")):
            skipped += 1
            continue
        scanned += 1
        new_snap = backfill_snapshot_on_placed_row(row, root=root)
        if new_snap is snap or new_snap.get("legs") is snap.get("legs"):
            # unchanged (already live_submit)
            if any(
                isinstance(leg, dict) and leg.get("snapshot_source") == "live_submit"
                for leg in (snap.get("legs") or [])
            ):
                skipped += 1
                continue
        for leg in new_snap.get("legs") or []:
            if not isinstance(leg, dict):
                continue
            if leg.get("snapshot_matched"):
                matched_legs += 1
            else:
                unmatched_legs += 1
        if args.dry_run:
            updated += 1
            continue
        store.update_placed_snapshot(
            int(row["user_id"]),
            str(row["slate_date"]),
            str(row["fingerprint"]),
            new_snap,
        )
        updated += 1
    print(
        {
            "scanned": scanned,
            "updated": updated,
            "skipped": skipped,
            "matched_legs": matched_legs,
            "unmatched_legs": unmatched_legs,
            "dry_run": bool(args.dry_run),
        }
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
