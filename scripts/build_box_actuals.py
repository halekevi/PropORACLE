#!/usr/bin/env python3
"""Write compact gzipped box actuals so Manual P&L can grade off-board legs."""
from __future__ import annotations

import argparse
import csv
import gzip
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _days(start: str, end: str) -> list[str]:
    d0 = date.fromisoformat(start)
    d1 = date.fromisoformat(end)
    out: list[str] = []
    cur = d0
    while cur <= d1:
        out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def write_day(day: str, *, root: Path = ROOT) -> int:
    src_dir = root / "outputs" / day
    if not src_dir.is_dir():
        return 0
    dest = root / "data" / "box_actuals" / day
    dest.mkdir(parents=True, exist_ok=True)
    written = 0
    for src in sorted(src_dir.glob(f"actuals_*_{day}.csv")):
        rows: list[dict[str, str]] = []
        with src.open(encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                player = (row.get("player") or "").strip()
                prop = (row.get("prop_type") or row.get("prop") or "").strip()
                if not player or not prop or "+" in player:
                    continue
                rows.append(
                    {
                        "player": player,
                        "prop_type": prop,
                        "actual": str(row.get("actual") or ""),
                    }
                )
        if not rows:
            continue
        path = dest / f"{src.stem}.csv.gz"
        with gzip.open(path, "wt", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=["player", "prop_type", "actual"])
            writer.writeheader()
            writer.writerows(rows)
        written += 1
        plain = dest / src.name
        if plain.exists():
            plain.unlink()
    return written


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default="")
    parser.add_argument("--end", default="")
    parser.add_argument("--days", type=int, default=30)
    args = parser.parse_args()
    end = args.end or date.today().isoformat()
    start = args.start or (date.fromisoformat(end) - timedelta(days=max(args.days, 1) - 1)).isoformat()
    total = 0
    for day in _days(start, end):
        total += write_day(day)
    print(f"wrote {total} actuals files for {start} .. {end}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
