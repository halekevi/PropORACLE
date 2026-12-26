"""Print same-slate manual vs builder comparison segmented by pick_type."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--slate", required=True, help="YYYY-MM-DD")
    ap.add_argument("--user-id", type=int, default=0, help="If set, only this user")
    ap.add_argument("--json", action="store_true", help="Raw JSON output")
    args = ap.parse_args()

    from ui_runner import account_store as store
    from utils.manual_vs_builder_compare import compare_manual_vs_builder

    if args.user_id:
        rows = store.list_placed_rows(int(args.user_id), limit=500)
    else:
        rows = store.list_all_placed_rows(limit=5000)
    report = compare_manual_vs_builder(slate_date=args.slate, manual_rows=rows, root=ROOT)
    if args.json:
        print(json.dumps(report, indent=2))
        return 0
    print(f"slate={report['slate_date']} segmented_by={report['segmented_by']}")
    for pick, block in (report.get("by_pick_type") or {}).items():
        m = block["manual"]
        b = block["builder"]
        roi = block["manual_pure_slip_roi"]
        print(
            f"\n[{pick}] manual legs={m['n_legs']} hit_rate={m['hit_rate']} | "
            f"builder legs={b['n_legs']} hit_rate={b['hit_rate']} | "
            f"manual pure-slip ROI={roi.get('roi')} (n={roi.get('n_slips')})"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
