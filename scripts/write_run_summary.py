"""Write the end-of-run board table and logs/run_summary_<date>.json.

Reads fetch_summary written by Step 1. Does not call PrizePicks.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from utils.pp_boards import BOARDS


def _step8_path(slate: str, folder: str) -> Path:
    return ROOT / "outputs" / slate / folder / f"step8_{folder}_direction_clean.xlsx"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    ap.add_argument("--elapsed-sec", type=int, default=0)
    args = ap.parse_args()
    slate = str(args.date).strip()[:10]
    fetch_path = ROOT / "logs" / f"fetch_summary_{slate}.json"
    fetched: dict[str, dict] = {}
    if fetch_path.is_file():
        try:
            payload = json.loads(fetch_path.read_text(encoding="utf-8"))
            for row in payload.get("boards") or []:
                key = str(row.get("board") or row.get("sport") or "").upper()
                if key:
                    fetched[key] = row
        except Exception:
            fetched = {}

    rows = []
    print("Sport | Board | Fetch | Pipeline | Eligible | Card | Status")
    for board in BOARDS:
        hit = fetched.get(board.board, {})
        fetch_status = str(hit.get("status") or ("OFF" if not board.enabled else "-"))
        step8 = _step8_path(slate, board.output_folder)
        pipeline = "OK" if step8.is_file() else ("-" if not board.enabled else "EMPTY")
        rows_n = int(hit.get("rows") or 0)
        eligible = rows_n
        card = "yes" if step8.is_file() else "no"
        status = fetch_status if fetch_status not in {"", "-"} else pipeline
        print(
            f"{board.sport} | {board.board} | {fetch_status} | {pipeline} | "
            f"{eligible} | {card} | {status}"
        )
        rows.append(
            {
                "sport": board.sport,
                "board": board.board,
                "league_id": board.league_id,
                "fetch": fetch_status,
                "pipeline": pipeline,
                "eligible": eligible,
                "card": card,
                "status": status,
                "rows": rows_n,
            }
        )
    out = ROOT / "logs" / f"run_summary_{slate}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        json.dumps({"date": slate, "elapsed_sec": int(args.elapsed_sec), "boards": rows}, indent=2),
        encoding="utf-8",
    )
    print(f"Wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
