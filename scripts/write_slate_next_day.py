"""Write slate_next_day.json: the next date's NBA board for the Props Board "Tomorrow" section.

Kept out of slate_latest.json on purpose. Tickets, Goblin-100, the mixer and the
grader all walk slate_latest["sports"], so next-date rows must never land there.

An empty board still writes the file (with no sports) so a stale next-day board
from an earlier window never lingers on the site.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

OUT_NAME = "slate_next_day.json"


def nba_next_rows(step8: Path, date_str: str) -> list[dict]:
    if not step8.is_file():
        return []
    import combined_slate_tickets as cst

    df = cst.load_nba(str(step8))
    if df is None or len(df) == 0:
        return []
    df = cst.enforce_target_date(df, "NBA", date_str)
    return cst.dataframe_to_slate_sport_rows(df)


def build_payload(date_str: str, nba_rows: list[dict]) -> dict:
    sports = {"nba": nba_rows} if nba_rows else {}
    return {
        "date": date_str,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "sports": sports,
    }


def _same_board(path: Path, payload: dict) -> bool:
    try:
        old = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return False
    return old.get("date") == payload.get("date") and old.get("sports") == payload.get("sports")


def write_payload(payload: dict, root: Path = ROOT) -> list[Path]:
    """Write templates + runtime copies. Unchanged boards are left alone (no publish churn)."""
    import combined_slate_tickets as cst

    clean = cst._sanitize_for_json(payload)
    written: list[Path] = []
    for sub in ("templates", "runtime"):
        out_dir = root / "ui_runner" / sub
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / OUT_NAME
        if _same_board(path, clean):
            continue
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(clean, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, path)
        written.append(path)
    return written


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", required=True, help="Next slate date YYYY-MM-DD (Eastern).")
    ap.add_argument("--nba-step8", default="", help="Next-day NBA step8_all_direction_clean.xlsx.")
    args = ap.parse_args()

    date_str = str(args.date).strip()[:10]
    rows: list[dict] = []
    if args.nba_step8:
        try:
            rows = nba_next_rows(Path(args.nba_step8), date_str)
        except Exception as exc:
            print(f"[next-day] NBA board unreadable ({exc}); writing an empty next-day slate")
            rows = []
    paths = write_payload(build_payload(date_str, rows))
    where = ", ".join(str(p) for p in paths) if paths else "unchanged"
    print(f"[next-day] {OUT_NAME} {date_str}: NBA {len(rows)} props -> {where}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
