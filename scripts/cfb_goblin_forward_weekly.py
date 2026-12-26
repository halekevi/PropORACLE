#!/usr/bin/env python3
"""Weekly status for the CFB Goblin OVER forward freeze (prereg 2026-10-30).

  py -3.14 scripts/cfb_goblin_forward_weekly.py
  py -3.14 scripts/cfb_goblin_forward_weekly.py --json

Grades pending legs from actuals, then prints per-arm decided / Wilson /
breakeven / bar status. Nothing is promoted from this script.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from utils.cfb_goblin_forward_shadow import (  # noqa: E402
    ARMS,
    PREREG_DATE,
    TRACK,
    grade_pending,
    summarize,
)

OUT = _REPO / "data" / "reports" / "cfb_goblin_forward_weekly.json"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--json", action="store_true", help="print JSON only")
    ap.add_argument("--no-grade", action="store_true", help="skip actuals grade pass")
    args = ap.parse_args()

    graded = 0 if args.no_grade else grade_pending()
    summary = summarize()
    summary["graded_this_run"] = graded
    OUT.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    if args.json:
        print(json.dumps(summary, indent=2))
        return 0

    print(
        f"track={TRACK}  prereg={PREREG_DATE}  "
        f"amendment={summary.get('amendment')}  graded_now={graded}"
    )
    print(f"clock: {summary.get('clock')}")
    print(
        f"bar: ≥100 decided, Wilson lo ≥ real Goblin-2 BE; "
        f"futility one-shot @ first n≥{summary.get('futility_checkpoints')} "
        f"if Wilson hi < BE"
    )
    print(f"likely @ flat 1.40x: {summary.get('likely_outcome_at_flat_1_40')}")
    print()
    for arm in ARMS:
        a = summary["arms"][arm]
        rate = "—" if a["rate"] is None else f"{100 * a['rate']:.1f}%"
        wlo = "—" if a["wilson_lo"] is None else f"{100 * a['wilson_lo']:.1f}%"
        whi = "—" if a["wilson_hi"] is None else f"{100 * a['wilson_hi']:.1f}%"
        quote_tag = "scraped" if a["real_quote"] else "flat"
        dead = " KILLED" if a.get("futility_kill") else ""
        print(
            f"  {arm:26}{dead}  logged={a['n_logged']:3d}  "
            f"decided={a['hits']}/{a['n_decided']} ({rate})  "
            f"Wlo={wlo} Whi={whi}  BE@{a['quote']}x={100 * a['breakeven']:.1f}% ({quote_tag})  "
            f"l5={a.get('l5_source')}  {a.get('needs') or 'ok'}"
        )
        if a.get("l5_source") == "own_l5":
            print(
                f"    own_l5 tags: team_scoped={a.get('own_l5_team_scoped_n', 0)}  "
                f"unscoped={a.get('own_l5_unscoped_n', 0)}  "
                f"blank_team={a.get('own_l5_blank_team_n', 0)}"
            )
        print(
            f"    grade_status: ok={a.get('grade_ok', 0)}  "
            f"zero_fill={a.get('zero_fill', 0)}  "
            f"ambiguous_name_team={a.get('ambiguous_name_team', 0)}  "
            f"no_team={a.get('no_team', 0)}  "
            f"ungraded={a.get('n_ungraded', 0)}"
            + (
                f" (pending={a.get('ungraded_pending', 0)})"
                if a.get("n_ungraded")
                else ""
            )
        )
        # Face sample_n is noise for own_l5 arms (box-cache gate).
        split = a.get("l5_sample_split") or {}
        if split and a.get("l5_source") != "own_l5":
            thin = split.get("sample_n_lt_5") or {}
            full = split.get("sample_n_ge_5") or {}
            unk = split.get("sample_n_unknown") or {}
            if thin.get("n_logged") or full.get("n_logged") or unk.get("n_logged"):

                def _cell(s: dict) -> str:
                    if not s.get("n_logged"):
                        return "—"
                    if not s.get("n_decided"):
                        return f"logged={s['n_logged']} decided=0"
                    rate = "—" if s.get("rate") is None else f"{100 * s['rate']:.0f}%"
                    return (
                        f"{s['hits']}/{s['n_decided']} ({rate}) "
                        f"logged={s['n_logged']}"
                    )

                print(
                    f"    l5_sample_n:  <5 {_cell(thin)}  "
                    f">=5 {_cell(full)}  "
                    f"unknown {_cell(unk)}"
                )
    print()
    print(f"wrote {OUT}")
    print("Receiving Yards excluded. Nothing auto-promotes.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
