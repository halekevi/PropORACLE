#!/usr/bin/env python3
"""CFB weather — ESPN at the event, otherwise Open-Meteo for the kickoff hour.

Domes are stored with a dome flag and are not sent to Open-Meteo. The row
updates until kickoff. After kickoff it stays, and a game that never got a
pre-tip row is not filled from archive weather.

  py -3.14 Sports/CFB/scripts/pipeline/step4c_attach_weather.py ^
      --input outputs/<date>/cfb/step6_ranked_cfb.xlsx ^
      --output outputs/<date>/cfb/step6_ranked_cfb.xlsx ^
      --date YYYY-MM-DD
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[4]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from proporacle.data.table_io import write_excel_sheets, write_parquet_sidecar  # noqa: E402
from utils.football_weather import (  # noqa: E402
    attach_frozen_weather,
    fetch_cfb_events,
    lock_events,
    resolve_weather,
    slate_dates,
)


def _load_sheets(path: Path) -> dict[str, pd.DataFrame]:
    if path.suffix.lower() == ".csv":
        return {"ALL": pd.read_csv(path, encoding="utf-8-sig")}
    book = pd.ExcelFile(path)
    sheets: dict[str, pd.DataFrame] = {}
    for name in book.sheet_names:
        if str(name).startswith("_"):
            continue
        sheets[str(name)] = pd.read_excel(book, sheet_name=name)
    return sheets or {"ALL": pd.DataFrame()}


def _write_sheets(path: Path, sheets: dict[str, pd.DataFrame]) -> None:
    if path.suffix.lower() == ".csv":
        frame = sheets.get("ALL")
        if frame is None:
            frame = next(iter(sheets.values()))
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_csv(path, index=False, encoding="utf-8-sig")
        return
    write_excel_sheets(path, sheets)
    all_sheet = sheets.get("ALL")
    if all_sheet is not None:
        write_parquet_sidecar(all_sheet, path)


def main() -> int:
    ap = argparse.ArgumentParser(description="Freeze CFB kickoff weather and stamp the board")
    ap.add_argument("--input", default="", help="Slate csv/xlsx used to find kickoff dates")
    ap.add_argument("--output", default="", help="Optional copy of --input with weather columns")
    ap.add_argument("--date", default="", help="Slate YYYY-MM-DD; also added to the fetch list")
    args = ap.parse_args()

    frames: dict[str, pd.DataFrame] = {}
    src = Path(args.input) if args.input else None
    if src is not None:
        if not src.is_file():
            print(f"[CFB weather] missing input: {src}")
            return 1
        frames = _load_sheets(src)
    probe = frames.get("ALL")
    if probe is None and frames:
        probe = next(iter(frames.values()))
    if probe is None:
        probe = pd.DataFrame()
    dates = slate_dates(probe, args.date)
    if not dates:
        print("[CFB weather] no dates on the slate")
        return 1

    raw = fetch_cfb_events(dates)
    resolved = []
    for ev in raw:
        row = resolve_weather(ev)
        resolved.append(row)
        if row.get("called_open_meteo"):
            time.sleep(0.05)
    now = datetime.now(timezone.utc)
    locked, counts = lock_events(resolved, sport="CFB", now=now)
    print(
        f"[CFB weather] dates={','.join(dates)} events={len(locked)} "
        f"frozen={counts['frozen']} updated={counts['updated']} kept={counts['kept']} "
        f"after_tip={counts['skipped_after_tip']} unknown={counts['skipped_unknown']}"
    )

    out = Path(args.output) if args.output else src
    if out is not None and frames:
        stamped = {
            name: attach_frozen_weather(frame, sport="CFB", now=now, slate_date=args.date)
            for name, frame in frames.items()
        }
        _write_sheets(out, stamped)
        all_sheet = stamped.get("ALL")
        flagged = unproven = 0
        if all_sheet is not None and "weather_flag" in all_sheet.columns:
            flagged = int(all_sheet["weather_flag"].isin(
                ["dome", "precip", "high_wind", "wind", "calm"]
            ).sum())
            unproven = int((all_sheet["weather_flag"] == "unproven").sum())
        print(f"[CFB weather] stamped {out} flagged={flagged} unproven={unproven}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
