#!/usr/bin/env python3
"""Build CBB national team unit ranks (defense from cbb_def_rankings; offense when available).

  py -3.14 scripts/build_cbb_team_unit_ranks.py --as-of 2026-11-01
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
OUT = REPO / "Sports" / "CBB" / "data" / "reference" / "cbb_team_unit_rankings.csv"
DEF = REPO / "Sports" / "CBB" / "data" / "reference" / "cbb_def_rankings.csv"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--as-of", default=datetime.now().strftime("%Y-%m-%d"))
    ap.add_argument("--out", default=str(OUT))
    args = ap.parse_args()
    if not DEF.is_file():
        print(f"missing {DEF}", file=sys.stderr)
        return 1
    d = pd.read_csv(DEF, encoding="utf-8-sig")
    # Map sr_name → abbr via reverse of ABBR_TO_SR when importable
    abbr_by_sr: dict[str, str] = {}
    try:
        sys.path.insert(0, str(REPO))
        from Sports.CBB.scripts.pipeline.step3b_attach_def_rankings import ABBR_TO_SR

        for ab, sr in ABBR_TO_SR.items():
            abbr_by_sr.setdefault(str(sr).strip().lower(), ab)
    except Exception:
        pass

    rows = []
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    nat = len(d)
    for _, r in d.iterrows():
        sr = str(r.get("sr_name") or "").strip()
        abbr = abbr_by_sr.get(sr.lower(), "")
        rows.append(
            {
                "team_abbr": abbr or sr[:4].upper(),
                "team_name": sr,
                "conference": "",
                "division": "",
                "games": r.get("games"),
                "off_points_pg": None,  # offense pending box aggregate
                "def_points_allowed_pg": r.get("opp_ppg"),
                "off_points_rank": pd.NA,
                "def_points_rank": int(r["overall_rank"]) if pd.notna(r.get("overall_rank")) else pd.NA,
                "nat_size": nat,
                "off_points_rank_conf": pd.NA,
                "def_points_rank_conf": pd.NA,
                "conference_size": pd.NA,
                "updated_at": now,
                "rank_as_of": str(args.as_of)[:10],
                "sport": "CBB",
                "rank_note": "1=best (defense fewest allowed; offense pending)",
            }
        )
    out = pd.DataFrame(rows)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(args.out, index=False, encoding="utf-8-sig")
    print(
        f"[CBB] source=cbb_def_rankings rows={len(out)} teams_updated={len(out)} "
        f"oldest_rank_as_of={args.as_of[:10]} -> {args.out}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
