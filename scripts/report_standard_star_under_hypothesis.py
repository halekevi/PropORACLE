#!/usr/bin/env python3
"""NBA star Standard Under hypothesis — coverage + historical dump (observe-only).

Protocol: data/reports/standard_star_under_hypothesis_protocol.md
Decision bar is forward frozen nights; this script only logs history/coverage.

  py -3.14 scripts/report_standard_star_under_hypothesis.py
"""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from report_standard_matchup_asof import (  # noqa: E402
    _load_raw_legs,
    _select_top5_ppn,
)
from utils.standard_matchup_asof import (  # noqa: E402
    asof_l10_hits,
    asof_l5_hits,
    coverage_block,
    summarize_cell,
)

OUT_JSON = ROOT / "data" / "reports" / "standard_star_under_hypothesis_latest.json"
OUT_MD = ROOT / "data" / "reports" / "standard_star_under_hypothesis_latest.md"
PROTOCOL = "star_under_1.0"


def _attach_gates(legs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for r in legs:
        if r.get("sport") != "NBA" or r.get("prop") != "points" or r.get("side") != "UNDER":
            continue
        l5 = asof_l5_hits(
            r["sport"], r["prop"], r["player"], r["game_date"], float(r["line"]), "UNDER"
        )
        l10 = asof_l10_hits(
            r["sport"], r["prop"], r["player"], r["game_date"], float(r["line"]), "UNDER"
        )
        row = dict(r)
        row["l5_hits"] = l5
        row["l10_hits"] = l10
        row["l5ge4"] = bool(l5 is not None and l5 >= 4)
        row["l10ge8"] = bool(l10 is not None and l10 >= 8)
        out.append(row)
    return out


def _cell(legs: list[dict[str, Any]], gate: str) -> dict[str, Any]:
    if gate == "l5ge4":
        legs = [r for r in legs if r.get("l5ge4")]
    elif gate == "l10ge8":
        legs = [r for r in legs if r.get("l10ge8")]
    cell = summarize_cell(legs)
    # no matchup delta for this hypothesis
    interesting = bool(
        cell["n"] >= 100
        and cell["nights"] >= 5
        and (
            (cell["wilson_975_lo"] is not None and cell["wilson_975_lo"] > 0.55)
            or (
                cell["night_cluster_975_lo"] is not None
                and cell["night_cluster_975_lo"] > 0.55
            )
        )
    )
    return {
        "gate": gate,
        "coverage": coverage_block(legs),
        "cell": cell,
        "interesting_observe_only": interesting,
        "note": "Historical dump only — forward freeze is the decision sample.",
    }


def main() -> int:
    raw, audits = _load_raw_legs()
    by_night: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in raw:
        if r["sport"] == "NBA" and r["prop"] == "points":
            by_night[(r["game_date"], r["sport"], r["prop"])].append(r)
    top: list[dict[str, Any]] = []
    for legs in by_night.values():
        top.extend(_select_top5_ppn(legs))
    unders = _attach_gates(top)

    gates = {g: _cell(unders, g) for g in ("ungated", "l5ge4", "l10ge8")}
    payload = {
        "protocol_version": PROTOCOL,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "ticket_wiring": False,
        "audits": {
            **audits,
            "nba_points_nights": len(by_night),
            "top5_faces": len(top),
            "star_unders": len(unders),
        },
        "gates": gates,
        "forward": {
            "status": "pending",
            "instruction": "Freeze every NBA board pre-tip; grade next day into this cell.",
        },
    }
    OUT_JSON.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    lines = [
        f"# NBA star Standard Under hypothesis (`{PROTOCOL}`)",
        "",
        "Observe-only. Post-hoc control pattern is **not** evidence. "
        "Decision bar = forward frozen nights.",
        "",
        "| Gate | Nights | Legs | Hits | Rate | W97.5 lo | Night lo | Interesting |",
        "|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for g, block in gates.items():
        c = block["cell"]
        rate = "—" if c["hit_rate"] is None else f"{100 * c['hit_rate']:.1f}%"
        wlo = "—" if c["wilson_975_lo"] is None else f"{100 * c['wilson_975_lo']:.1f}%"
        nlo = (
            "—"
            if c["night_cluster_975_lo"] is None
            else f"{100 * c['night_cluster_975_lo']:.1f}%"
        )
        lines.append(
            f"| {g} | {c['nights']} | {c['n']} | {c['hits']} | {rate} | {wlo} | {nlo} | "
            f"{'YES' if block['interesting_observe_only'] else 'no'} |"
        )
    lines.extend(["", "Tickets: off.", ""])
    OUT_MD.write_text("\n".join(lines), encoding="utf-8")
    print(f"WROTE {OUT_JSON}")
    print(f"WROTE {OUT_MD}")
    for g, block in gates.items():
        c = block["cell"]
        print(f"  {g}: n={c['n']} rate={c['hit_rate']} wlo={c['wilson_975_lo']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
