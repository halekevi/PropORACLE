#!/usr/bin/env python3
"""Put a fresh fetch's lines on the board JSON without rescoring.

  py -3.14 scripts/fast_line_update.py --date 2026-12-30 --sport nba   # lines + moves
  py -3.14 scripts/fast_line_update.py --date 2026-12-30 --moves-only  # moves file only

Reads the dated step1 file and data/line_history.db. Makes no PrizePicks request.
Exit 0 = files written, 3 = nothing to do or the fetch was refused, 1 = error.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from utils.line_moves import FILE_NAME, build_line_moves  # noqa: E402
from utils.slate_line_patch import patch_rows  # noqa: E402

STEP1 = {"nba": "nba/step1_pp_props_today.csv"}
OUT_DIRS = ("ui_runner/templates", "ui_runner/runtime")


def _write(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, default=str), encoding="utf-8")
    os.replace(tmp, path)


def write_moves(root: Path, date: str, now: str) -> int:
    db = root / "data" / "line_history.db"
    if not db.is_file():
        print("[fast-lines] no line_history.db -- moves file unchanged")
        return 0
    moves = build_line_moves(db, date)
    _write(root / OUT_DIRS[0] / FILE_NAME, {"date": date, "generated_at": now, "moves": moves})
    print(f"[fast-lines] {len(moves)} Standard lines differ from their first posted line")
    return len(moves)


def update_board(root: Path, date: str, sport: str, now: str) -> bool:
    step1 = root / "outputs" / date / STEP1[sport]
    slate_path = root / OUT_DIRS[0] / "slate_latest.json"
    if not step1.is_file() or not slate_path.is_file():
        print("[fast-lines] missing step1 or slate -- board unchanged")
        return False
    slate = json.loads(slate_path.read_text(encoding="utf-8"))
    if str(slate.get("date") or "")[:10] != date:
        print(f"[fast-lines] board is {slate.get('date')}, fetch is {date} -- board unchanged")
        return False
    df = pd.read_csv(step1, low_memory=False)
    if "game_date" in df.columns:
        df = df[df["game_date"].astype(str).str[:10] == date]
    cols = ["player", "prop_type", "pick_type", "line", "projection_id"]
    rows, info = patch_rows(slate.get("sports", {}).get(sport) or [], df[cols].to_dict("records"))
    print(f"[fast-lines] {sport.upper()} {json.dumps(info)}")
    if not info["ok"] or (info["repriced"] == 0 and info["removed"] == 0):
        return False
    pending = [r for r in rows if r.get("score_pending")]
    try:
        from utils.season_prop_leaders import stamp_board_sea

        stamp_board_sea(pending, as_of=date)
    except Exception as exc:  # the site stamps these again when it serves the row
        print(f"[fast-lines] season hit counts left to the site ({exc})")

    slate["sports"][sport] = rows
    slate["generated_at"] = now
    doc = {"ok": True, "sport": sport, "date": date, "generated_at": now, "rows": rows}
    for rel in OUT_DIRS:
        _write(root / rel / "slate_latest.json", slate)
        _write(root / rel / f"slate_sport_{sport}.json", doc)
    return True


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    ap.add_argument("--sport", default="nba", choices=sorted(STEP1))
    ap.add_argument("--root", default=str(REPO))
    ap.add_argument("--moves-only", action="store_true")
    args = ap.parse_args()
    root = Path(args.root)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    changed = False if args.moves_only else update_board(root, args.date, args.sport, now)
    moves = write_moves(root, args.date, now)
    return 0 if changed or moves else 3


if __name__ == "__main__":
    raise SystemExit(main())
