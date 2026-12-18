#!/usr/bin/env python3
"""Observe-only ESPN Tomorrow (D+1) Slate Radar.

ESPN scoreboard only (≤1 call per sport; soccer probes multiple leagues under
one SOCCER row). Compares against local PrizePicks step1 boards on disk.
Never calls PrizePicks and never triggers refetches.

Rule: ESPN games + empty/absent board => failed (not off_slate / no_slate).
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.espn_slate_radar import (  # noqa: E402
    RADAR_SPORTS,
    run_radar,
    write_radar_report,
)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--date",
        default="",
        help="Slate date YYYY-MM-DD (default: Eastern tomorrow / D+1)",
    )
    ap.add_argument(
        "--sports",
        default="",
        help="Comma list (default: NBA,NHL,NFL,CFB,CBB,WCBB,SOCCER)",
    )
    ap.add_argument("--root", default=str(ROOT))
    ap.add_argument("--timeout", type=float, default=12.0)
    ap.add_argument("--no-write", action="store_true", help="Print only; skip report files")
    args = ap.parse_args()

    sports = [s.strip().upper() for s in str(args.sports).split(",") if s.strip()]
    if not sports:
        sports = list(RADAR_SPORTS)

    payload = run_radar(
        root=Path(args.root),
        slate=str(args.date).strip() or None,
        sports=sports,
        timeout=float(args.timeout),
    )
    if not args.no_write:
        path = write_radar_report(payload, root=Path(args.root))
        print(f"[radar] wrote {path}")

    print(
        f"ESPN slate radar {payload.get('date')}  "
        f"espn_calls={payload.get('espn_http_calls_total')}  "
        f"pp_calls={payload.get('prizepicks_calls')}"
    )
    print(
        f"{'sport':<8} {'espn':>5} {'board':>6} {'rows':>6}  status  mismatch"
    )
    for row in payload.get("sports") or []:
        print(
            f"{str(row.get('sport')):<8} "
            f"{int(row.get('espn_games_expected') or 0):>5} "
            f"{int(row.get('pp_board_games_found') or 0):>6} "
            f"{int(row.get('pp_board_rows') or 0):>6}  "
            f"{row.get('status')}  {row.get('mismatch_flag')}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
