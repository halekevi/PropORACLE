#!/usr/bin/env python3
"""Stamp this scheduled fetch window into line_history + last_fetch_window.json.

Every 9PM / 1AM / 8AM / 9AM / 10:30 / 1PM / 4:30 pull must write a fetched_at
clock even when lines did not move (n_moved=0) or step1 fell back to an older CSV.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.line_history_archive import snapshot_archived, try_archive_lines  # noqa: E402
from utils.bet_windows import (  # noqa: E402
    job_window_label,
    rebuild_bet_windows,
    summarize_fetch_window,
    write_fetch_window_stamp,
)
from utils.pp_fetch_stamp import now_et_iso, stamp_fetched_at  # noqa: E402

def _step1_files() -> tuple[tuple[str, str], ...]:
    """Board-keyed step1 paths. Stamp must not fold period boards into the parent sport."""
    from utils.pp_boards import BOARDS

    rows: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for board in BOARDS:
        rel = board.output_csv().replace("outputs/<date>/", "").replace("\\", "/")
        item = (board.board, rel)
        if item not in seen:
            rows.append(item)
            seen.add(item)
    # Older CBB pulls wrote this name; keep the backup archive able to find it.
    legacy = ("CBB", "cbb/step1_cbb_props.csv")
    if legacy not in seen:
        rows.append(legacy)
    return tuple(rows)


STEP1_FILES: tuple[tuple[str, str], ...] = _step1_files()


def archive_missing_step1s(date: str) -> int:
    """Archive any dated step1 fetch clock that never reached line_history (no restamp)."""
    n = 0
    day = ROOT / "outputs" / date
    for sport, rel in STEP1_FILES:
        path = day / rel.replace("/", os.sep)
        if not path.is_file():
            continue
        try:
            df = pd.read_csv(path)
        except Exception as exc:
            print(f"  [archive] skip {sport}: {exc}")
            continue
        if df is None or df.empty or "fetched_at" not in df.columns:
            continue
        clocks = df["fetched_at"].astype(str).str.strip()
        for clock in sorted({c for c in clocks.unique() if c and c not in ("nan", "None")}):
            if not snapshot_archived(sport, clock):
                print(f"  [archive] {sport} fetched_at={clock} missing from line_history — archiving")
                try_archive_lines(df, sport, only_fetched_at=clock)
                n += 1
    return n


def restamp_dated_step1s(date: str, *, when: str, window: str) -> int:
    n_ok = 0
    day = ROOT / "outputs" / date
    for sport, rel in STEP1_FILES:
        path = day / rel.replace("/", os.sep)
        if not path.is_file():
            continue
        try:
            df = pd.read_csv(path)
        except Exception as exc:
            print(f"  [stamp] skip {sport}: {exc}")
            continue
        if df is None or df.empty:
            continue
        has_fetch_clock = False
        if "fetched_at" in df.columns:
            clocks = df["fetched_at"].astype(str).str.strip()
            has_fetch_clock = bool(clocks.replace({"nan": "", "None": ""}).ne("").any())
        if has_fetch_clock:
            n_ok += 1
            sample = str(df["fetched_at"].iloc[0])
            # The fetch archives itself, but a locked DB used to skip it silently.
            for clock in sorted({c for c in clocks.unique() if c and c not in ("nan", "None")}):
                if not snapshot_archived(sport, clock):
                    print(f"  [stamp] {sport} fetched_at={clock} missing from line_history — archiving")
                    try_archive_lines(df, sport, only_fetched_at=clock)
            print(
                f"  [stamp] {sport} kept step1 fetched_at={sample} rows={len(df)} "
                f"window={window} (no second line_events pass)"
            )
            continue
        df = stamp_fetched_at(df, when=when, overwrite=True)
        df.to_csv(path, index=False)
        try_archive_lines(df, sport, fetched_at=when)
        n_ok += 1
        print(f"  [stamp] {sport} rows={len(df)} fetched_at={when} window={window}")
    return n_ok


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="")
    ap.add_argument("--window", default="")
    ap.add_argument("--write-stamp", action="store_true")
    ap.add_argument("--restamp-csvs", action="store_true")
    ap.add_argument("--archive-missing", action="store_true")
    args = ap.parse_args()
    from datetime import datetime
    from zoneinfo import ZoneInfo

    date_s = str(args.date or datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d"))[:10]
    win = str(args.window or "").strip()
    if win:
        os.environ["PROPORACLE_BET_WINDOW"] = win
    when = now_et_iso()
    if args.restamp_csvs:
        restamp_dated_step1s(date_s, when=when, window=job_window_label(when, explicit=win))
        rebuild_bet_windows(date_s)
    elif args.archive_missing:
        archive_missing_step1s(date_s)
    summary = summarize_fetch_window(date_s, win or None)
    if args.write_stamp:
        write_fetch_window_stamp(summary)
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
