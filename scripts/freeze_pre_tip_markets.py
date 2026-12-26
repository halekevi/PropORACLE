#!/usr/bin/env python3
"""Freeze spread / game_total / open_line from a pre-tip step8 board.

Wrapper around freeze_pre_tip_board so nightly pipelines stamp market context
before tip. Never backfill these onto post-tip or graded history.

  py -3.14 scripts/freeze_pre_tip_markets.py --sport NBA --date 2026-10-31 \\
      --source outputs/2026-10-31/step8_nba_direction_clean_2026-10-31.xlsx
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from freeze_pre_tip_board import freeze_frame, write_freeze, _load, _col  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sport", required=True)
    ap.add_argument("--date", required=True)
    ap.add_argument("--source", required=True)
    ap.add_argument("--tip-date", default="")
    args = ap.parse_args()
    src = Path(args.source)
    if not src.is_file():
        raise SystemExit(f"missing source {src}")
    raw = _load(src)
    tip_c = _col(raw, "start_time", "Game Time", "game_time", "tip_utc")
    if args.tip_date and tip_c:
        raw = raw[raw[tip_c].astype(str).str.startswith(args.tip_date)].copy()

    # Refuse to invent post-tip fills: require at least one market col present
    # on the source (even if sparse). Empty boards still freeze lines/L5.
    frozen = freeze_frame(
        raw,
        sport=args.sport,
        slate_date=args.date,
        source_path=src.resolve(),
        allow_missing_tip=True,
    )
    if frozen.empty:
        raise SystemExit("no pre-tip rows to freeze")
    n_sp = int(frozen["spread"].notna().sum()) if "spread" in frozen.columns else 0
    n_gt = int(frozen["game_total"].notna().sum()) if "game_total" in frozen.columns else 0
    n_ol = int(frozen["open_line"].notna().sum()) if "open_line" in frozen.columns else 0
    meta = write_freeze(frozen, args.sport, args.date)
    meta["n_spread"] = n_sp
    meta["n_game_total"] = n_gt
    meta["n_open_line"] = n_ol
    print(json.dumps(meta, indent=2))
    if n_sp == 0 and n_gt == 0 and n_ol == 0:
        print(
            "[freeze_pre_tip_markets] WARN: spread/total/open_line all empty on source — "
            "values will accumulate only on future scrapes that fill those columns pre-tip.",
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
