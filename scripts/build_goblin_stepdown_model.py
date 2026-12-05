#!/usr/bin/env python3
"""Build Goblin Power min-x step-down model + scrape freeze gate.

  py -3.14 scripts/build_goblin_stepdown_model.py
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from utils.goblin_stepdown import build_report, write_report  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--print", action="store_true", dest="do_print", help="Print summary JSON")
    args = ap.parse_args()
    report = build_report()
    path = write_report(report)
    gate = report.get("gate") or {}
    print(
        f"[stepdown] evidence={report.get('evidence_n')} models={len(report.get('models') or [])} "
        f"exact_cells={len(report.get('exact_cells') or [])} "
        f"freeze_scrapes={gate.get('freeze_scrapes')} -> {path}"
    )
    if gate.get("missing_priority_mixes"):
        print("  missing mixes:", ", ".join(gate["missing_priority_mixes"][:12]))
    if gate.get("missing_equal_delta_cells"):
        print("  missing equal-Δ cells:", len(gate["missing_equal_delta_cells"]),
              "eg", ", ".join(gate["missing_equal_delta_cells"][:8]))
    if gate.get("weak_fits"):
        print("  weak fits:", ", ".join(gate["weak_fits"]))
    for m in report.get("models") or []:
        if m.get("n_g", 0) <= 0:
            continue
        fit = m.get("formula") or "no fit"
        print(
            f"  {m['composition']}: n_pts={m.get('n_points')} r2={m.get('r2')} "
            f"fit_ok={m.get('fit_ok')} | {fit}"
        )
    if args.do_print:
        print(json.dumps(report, indent=2)[:4000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
