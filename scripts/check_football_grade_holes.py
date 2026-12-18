#!/usr/bin/env python3
"""Exit 1 when yesterday's graded_props still has many NFL/CFB NO_ACTUAL voids.

Used by run_daily_5am.ps1 so overnight grades that froze before SNF / late CFB
do not leave the UI stuck on voids when 5AM would otherwise SkipGrader.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_THRESHOLD = 40
# ESPN box parse does not emit these; they stay NO_ACTUAL by design and must not
# trip the 5AM regrade loop.
_EXPECTED_NO_ACTUAL_PROPS = {
    # Keep empty unless a prop is intentionally ungradeable.
}


def _prop_key(p: dict) -> str:
    import re

    return re.sub(r"[^a-z0-9]", "", str(p.get("prop") or "").lower())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True, help="slate / grade date YYYY-MM-DD")
    ap.add_argument("--threshold", type=int, default=DEFAULT_THRESHOLD)
    args = ap.parse_args()
    paths = [
        ROOT / "ui_runner" / "templates" / f"graded_props_{args.date}.json",
        ROOT / "mobile" / "www" / f"graded_props_{args.date}.json",
    ]
    path = next((p for p in paths if p.is_file()), None)
    if path is None:
        # Grader 3AM completion stamp is authoritative; missing mobile JSON alone
        # must not force a full 5AM regrade when overnight already finished.
        ok_flag = ROOT / "data" / "cache" / f"grader_ok_{args.date}.flag"
        if ok_flag.is_file():
            print(
                f"[football-holes] no graded_props for {args.date} but grader_ok present — not a hole"
            )
            return 0
        print(f"[football-holes] no graded_props for {args.date} — treat as hole")
        return 1
    try:
        props = json.loads(path.read_text(encoding="utf-8")).get("props") or []
    except Exception as exc:  # noqa: BLE001
        print(f"[football-holes] unreadable {path}: {exc}")
        return 1
    holes = [
        p
        for p in props
        if str(p.get("sport") or "").upper() in ("NFL", "CFB")
        and str(p.get("result") or "").upper() == "VOID"
        and "NO_ACTUAL" in str(p.get("void_reason") or "").upper()
        and _prop_key(p) not in _EXPECTED_NO_ACTUAL_PROPS
    ]
    by_sport: dict[str, int] = {}
    for p in holes:
        sp = str(p.get("sport") or "").upper()
        by_sport[sp] = by_sport.get(sp, 0) + 1
    print(
        f"[football-holes] {args.date}: NO_ACTUAL voids={len(holes)} "
        f"by_sport={by_sport} threshold={args.threshold} file={path.name}"
    )
    return 1 if len(holes) >= args.threshold else 0


if __name__ == "__main__":
    sys.exit(main())
