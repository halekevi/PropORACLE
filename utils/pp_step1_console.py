"""ASCII Step 1 summary block and fetch_summary json."""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]


def _pct(part: int, total: int) -> str:
    if total <= 0:
        return "0.0%"
    return f"{(100.0 * part / total):.1f}%"


def pick_counts(df: pd.DataFrame) -> dict[str, int]:
    col = "pick_type" if "pick_type" in df.columns else ("odds_type" if "odds_type" in df.columns else "")
    counts = {"Standard": 0, "Goblin": 0, "Demon": 0, "blank": 0}
    if not col or df is None or df.empty:
        return counts
    for raw in df[col].astype(str):
        text = raw.strip().lower()
        if not text or text in {"nan", "none"}:
            counts["blank"] += 1
        elif "gob" in text:
            counts["Goblin"] += 1
        elif "dem" in text:
            counts["Demon"] += 1
        elif "std" in text or text == "standard":
            counts["Standard"] += 1
        else:
            counts["blank"] += 1
    return counts


def write_prop_types(df: pd.DataFrame, *, board: str, slate: str) -> Path | None:
    col = "prop_type" if df is not None and "prop_type" in df.columns else (
        "stat_type" if df is not None and "stat_type" in df.columns else ""
    )
    if not col or df is None or df.empty:
        return None
    day = (slate or datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d"))[:10]
    path = REPO_ROOT / "logs" / f"{str(board).lower()}_prop_types_{day}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    counts = df[col].astype(str).value_counts().rename_axis("prop_type").reset_index(name="rows")
    counts.to_csv(path, index=False, encoding="utf-8")
    return path


def update_fetch_summary(slate: str, row: dict[str, Any]) -> Path:
    day = (slate or datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d"))[:10]
    path = REPO_ROOT / "logs" / f"fetch_summary_{day}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {"date": day, "boards": []}
    if path.is_file():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                payload = loaded
                payload.setdefault("boards", [])
        except Exception:
            payload = {"date": day, "boards": []}
    boards = [
        item
        for item in payload.get("boards") or []
        if str(item.get("board") or item.get("sport") or "") != str(row.get("board") or "")
    ]
    boards.append(row)
    payload["date"] = day
    payload["boards"] = boards
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path


def print_board_block(
    df: pd.DataFrame,
    *,
    board: str,
    league_id: str,
    output: str,
    slate: str,
    raw_rows: int,
    seconds: float,
    status: str = "OK",
    line_counts: dict[str, int] | None = None,
    pages: int = 0,
) -> None:
    counts = pick_counts(df if df is not None else pd.DataFrame())
    kept = 0 if df is None else len(df)
    players = 0
    if df is not None and not df.empty:
        name_col = "player" if "player" in df.columns else ("player_name" if "player_name" in df.columns else "")
        if name_col:
            players = int(df[name_col].astype(str).str.strip().replace("", pd.NA).dropna().nunique())
    date_ok = 0
    if df is not None and "game_date" in df.columns and slate:
        date_ok = int(df["game_date"].astype(str).str[:10].eq(str(slate)[:10]).sum())
    prop_col = ""
    if df is not None and "prop_type" in df.columns:
        prop_col = "prop_type"
    elif df is not None and "stat_type" in df.columns:
        prop_col = "stat_type"
    top = []
    if prop_col and df is not None and not df.empty:
        top = list(df[prop_col].astype(str).value_counts().head(8).items())
    prop_path = write_prop_types(df if df is not None else pd.DataFrame(), board=board, slate=slate)
    lines = line_counts or {}
    print("-" * 72)
    print(f"  Fetch   pages={pages} rows={raw_rows} time={seconds:.2f}s")
    print(
        f"  Filter  kept={kept}/{raw_rows} date_window={slate or '-'} "
        f"players={players} on_slate={date_ok}"
    )
    print(
        f"  Mix     Std {counts['Standard']} ({_pct(counts['Standard'], kept)}) | "
        f"Gob {counts['Goblin']} ({_pct(counts['Goblin'], kept)}) | "
        f"Dem {counts['Demon']} ({_pct(counts['Demon'], kept)}) | "
        f"Blank {counts['blank']} ({_pct(counts['blank'], kept)})"
    )
    disk_n = kept
    disk_path = Path(output) if output else None
    if disk_path is not None and disk_path.is_file():
        try:
            disk_n = len(pd.read_csv(disk_path))
        except Exception as exc:
            print(f"  Disk    re-read failed: {exc}")
            disk_n = -1
    print(f"  Disk    re-read {output} rows={disk_n}")
    print(
        f"  Lines   +{int(lines.get('appeared') or 0)} "
        f"-{int(lines.get('disappeared') or 0)} "
        f"~{int(lines.get('moved') or 0)} "
        f"cut={int(lines.get('cut') or 0)}"
    )
    if top:
        shown = ", ".join(f"{name}={n}" for name, n in top)
        print(f"  Top     {shown}")
    if prop_path is not None:
        print(f"          full list -> {prop_path}")
    print(f"  Saved   {output}")
    print("-" * 72)
    print(
        f"  {board:<8} {league_id:<6} rows={kept} Std={counts['Standard']} "
        f"Gob={counts['Goblin']} Dem={counts['Demon']} {seconds:.2f}s {status}"
    )
    update_fetch_summary(
        slate,
        {
            "sport": board,
            "board": board,
            "league_id": str(league_id),
            "rows": kept,
            "std": counts["Standard"],
            "gob": counts["Goblin"],
            "dem": counts["Demon"],
            "blank": counts["blank"],
            "seconds": round(float(seconds), 2),
            "status": status,
            "output": str(output),
        },
    )


def emit_board_success(
    df: pd.DataFrame,
    *,
    sport: str,
    board: str,
    league_id: str,
    output: str,
    slate: str,
    raw_rows: int,
    seconds: float,
    status: str = "OK",
    line_counts: dict[str, int] | None = None,
) -> None:
    print_board_block(
        df,
        board=board,
        league_id=str(league_id),
        output=str(output),
        slate=slate,
        raw_rows=int(raw_rows),
        seconds=float(seconds),
        status=status,
        line_counts=line_counts,
    )
    counts = pick_counts(df if df is not None else pd.DataFrame())
    print_run_table(
        [
            {
                "sport": sport,
                "board": board,
                "league_id": str(league_id),
                "rows": 0 if df is None else len(df),
                "std": counts["Standard"],
                "gob": counts["Goblin"],
                "dem": counts["Demon"],
                "seconds": seconds,
                "status": status,
            }
        ]
    )


def print_run_table(rows: list[dict[str, Any]]) -> None:
    print("Sport    Board      League  Rows   Std   Gob   Dem   Time    Status")
    for row in rows:
        print(
            f"{str(row.get('sport') or ''):<8} "
            f"{str(row.get('board') or ''):<10} "
            f"{str(row.get('league_id') or ''):<6} "
            f"{int(row.get('rows') or 0):>5} "
            f"{int(row.get('std') or 0):>5} "
            f"{int(row.get('gob') or 0):>5} "
            f"{int(row.get('dem') or 0):>5} "
            f"{float(row.get('seconds') or 0):>6.1f}s  "
            f"{str(row.get('status') or '')}"
        )


def add_shared_args(parser: Any) -> None:
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the board plan and exit without calling PrizePicks.",
    )
    parser.add_argument(
        "--skip-fetch",
        action="store_true",
        help="Reuse the existing Step 1 CSV and do not call PrizePicks.",
    )
    if not any(getattr(action, "dest", "") == "force_in_game" for action in parser._actions):
        parser.add_argument(
            "--force-in-game",
            action="store_true",
            help="Also pull in_game=true even when the slate date is after today ET.",
        )


def handle_early_exit(args: Any, *, board: str, output: str) -> bool:
    """Return True when the caller should stop before any PrizePicks request."""
    from utils.pp_fetch import dry_run_plan, ensure_utf8_stdio, preflight_imports

    ensure_utf8_stdio()
    if getattr(args, "dry_run", False):
        preflight_imports()
        dry_run_plan(
            slate_date=str(getattr(args, "date", "") or ""),
            force_in_game=bool(getattr(args, "force_in_game", False)),
        )
        print(f"[DRY-RUN] script board={board} output={output}")
        return True
    if getattr(args, "skip_fetch", False):
        path = Path(output)
        if path.is_file():
            try:
                n = len(pd.read_csv(path))
            except Exception:
                n = 0
            print(f"[SKIP-FETCH] reusing {path} rows={n}")
            print(f"[BOARD_OK] ROWS={n} EXIT=0")
            return True
        print(f"[FAIL] --skip-fetch but output is missing: {path}")
        raise SystemExit(1)
    return False


def progress(iterable, **kwargs):
    try:
        from tqdm import tqdm
    except ImportError:
        return iterable
    kwargs.setdefault("ascii", True)
    kwargs.setdefault("disable", not sys.stderr.isatty())
    return tqdm(iterable, **kwargs)
