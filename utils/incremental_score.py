"""Reuse scored rows when a later window sees the same player, prop, line, and pick type.

Game logs do not change between the daytime score passes. A moved line, a new
market, or a removed market still has to be scored. Unchanged rows keep the
previous step4 context and step6 features. Injuries are copied forward from the
fresh step4 pass, and ranking still runs on the full board.
"""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
import unicodedata
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

INJURY_COLS = (
    "usage_vacuum",
    "team_star_out",
    "key_facilitator_out",
    "injury_boost_candidate",
)

# Above this share of dirty rows, a full rebuild is cheaper and simpler.
MAX_DIRTY_SHARE = 0.55


def fold(raw: Any) -> str:
    text = unicodedata.normalize("NFKD", str(raw or ""))
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    return " ".join(text.lower().split())


def canon_line(raw: Any) -> str:
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return str(raw or "").strip()
    if not math.isfinite(val):
        return str(raw or "").strip()
    text = f"{val:.4f}".rstrip("0").rstrip(".")
    return text or "0"


def row_key(row: Any) -> str:
    player = fold(row.get("player", row.get("Player", "")))
    prop = fold(row.get("prop_type", row.get("prop", row.get("Prop", ""))))
    line = canon_line(row.get("line", row.get("Line", "")))
    pick = fold(row.get("pick_type", row.get("Pick Type", row.get("odds_type", ""))))
    return f"{player}|{prop}|{line}|{pick}"


def read_csv(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, low_memory=False, encoding="utf-8-sig")


def keys_of(df: pd.DataFrame) -> list[str]:
    return [row_key(row) for row in df.to_dict(orient="records")]


def reuse_dir(out_dir: Path) -> Path:
    return Path(out_dir) / "score_reuse"


def box_fingerprint(db_path: Path, sport: str = "nba") -> str:
    table = {"nba": "nba", "nba1h": "nba", "nba1q": "nba", "cbb": "cbb"}.get(sport.lower(), "nba")
    if not db_path.is_file():
        return ""
    try:
        con = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True)
        try:
            row = con.execute(f"select max(game_date), count(*) from {table}").fetchone()
        finally:
            con.close()
    except sqlite3.Error:
        return ""
    if not row:
        return ""
    return f"{row[0] or ''}|{int(row[1] or 0)}"


def plan_reuse(
    step1: Path,
    snapshot_step1: Path,
    snapshot_scored: Path,
    *,
    box_fp: str,
    snapshot_meta: Path | None = None,
) -> dict[str, Any]:
    if not step1.is_file():
        return {"action": "full", "reason": "missing_step1"}
    if not snapshot_step1.is_file() or not snapshot_scored.is_file():
        return {"action": "full", "reason": "missing_snapshot"}
    if snapshot_meta and snapshot_meta.is_file():
        try:
            meta = json.loads(snapshot_meta.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            meta = {}
        prev_fp = str(meta.get("box_fp") or "")
        if prev_fp and box_fp and prev_fp != box_fp:
            return {"action": "full", "reason": "box_db_changed", "box_fp": box_fp, "prev_box_fp": prev_fp}
    current = read_csv(step1)
    previous = read_csv(snapshot_step1)
    cur_keys = keys_of(current)
    prev_keys = set(keys_of(previous))
    dirty = [k for k in cur_keys if k not in prev_keys]
    clean = [k for k in cur_keys if k in prev_keys]
    removed = sorted(prev_keys - set(cur_keys))
    n = len(cur_keys)
    dirty_n = len(set(dirty))
    share = (dirty_n / n) if n else 1.0
    if n <= 0:
        return {"action": "full", "reason": "empty_board"}
    if dirty_n == 0 and not removed:
        return {
            "action": "reuse",
            "reason": "board_unchanged",
            "rows": n,
            "dirty": 0,
            "clean": len(set(clean)),
            "removed": 0,
            "dirty_share": 0.0,
        }
    if share > MAX_DIRTY_SHARE:
        return {
            "action": "full",
            "reason": "dirty_share",
            "rows": n,
            "dirty": dirty_n,
            "clean": len(set(clean)),
            "removed": len(removed),
            "dirty_share": round(share, 4),
        }
    return {
        "action": "reuse",
        "reason": "partial_board",
        "rows": n,
        "dirty": dirty_n,
        "clean": len(set(clean)),
        "removed": len(removed),
        "dirty_share": round(share, 4),
        "dirty_keys": sorted(set(dirty)),
    }


def split_dirty(scored: Path, dirty_keys: Iterable[str], dest: Path) -> int:
    df = read_csv(scored)
    wanted = set(dirty_keys)
    mask = [row_key(row) in wanted for row in df.to_dict(orient="records")]
    out = df.loc[mask].copy()
    dest.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(dest, index=False, encoding="utf-8-sig")
    return int(len(out))


def merge_reuse(previous: Path, fresh: Path, board: Path, dest: Path) -> dict[str, int]:
    prev = read_csv(previous)
    new = read_csv(fresh)
    cur = read_csv(board)
    prev_map = {row_key(row): row for row in prev.to_dict(orient="records")}
    new_map = {row_key(row): row for row in new.to_dict(orient="records")}
    rows: list[dict[str, Any]] = []
    reused = 0
    rescored = 0
    missing = 0
    for key in keys_of(cur):
        if key in new_map:
            rows.append(new_map[key])
            rescored += 1
        elif key in prev_map:
            rows.append(prev_map[key])
            reused += 1
        else:
            missing += 1
    if missing:
        raise SystemExit(f"merge missing {missing} board rows")
    out = pd.DataFrame(rows)
    dest.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(dest, index=False, encoding="utf-8-sig")
    return {"rows": len(out), "reused": reused, "rescored": rescored}


def overlay_injuries(scored: Path, stats: Path, dest: Path) -> int:
    base = read_csv(scored)
    donor = read_csv(stats)
    donor_map = {row_key(row): row for row in donor.to_dict(orient="records")}
    updated = 0
    records = base.to_dict(orient="records")
    for row in records:
        src = donor_map.get(row_key(row))
        if not src:
            continue
        changed = False
        for col in INJURY_COLS:
            if col in src:
                row[col] = src[col]
                changed = True
        if "usage_tier" in row and "usage_vacuum" in row:
            try:
                vacuum = float(row.get("usage_vacuum") or 0)
            except (TypeError, ValueError):
                vacuum = 0.0
            tier = str(row.get("usage_tier") or "").strip().lower()
            row["injury_boost_candidate"] = bool(vacuum >= 0.15 and tier in ("high", "star"))
            changed = True
        if changed:
            updated += 1
    out = pd.DataFrame(records)
    dest.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(dest, index=False, encoding="utf-8-sig")
    return updated


def write_snapshot(
    dest_dir: Path,
    *,
    step1: Path,
    files: dict[str, Path],
    box_fp: str,
) -> None:
    dest_dir.mkdir(parents=True, exist_ok=True)
    snap1 = dest_dir / "step1.csv"
    snap1.write_bytes(step1.read_bytes())
    saved = {}
    for name, path in files.items():
        if path.is_file():
            target = dest_dir / name
            target.write_bytes(path.read_bytes())
            saved[name] = str(target)
    meta = {"box_fp": box_fp, "files": saved}
    (dest_dir / "meta.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")


def _cmd_plan(args: argparse.Namespace) -> int:
    reuse = Path(args.reuse_dir)
    plan = plan_reuse(
        Path(args.step1),
        reuse / "step1.csv",
        reuse / args.scored_name,
        box_fp=args.box_fp,
        snapshot_meta=reuse / "meta.json",
    )
    if plan.get("action") == "reuse" and plan.get("dirty_keys") is None:
        # Unchanged board still needs the key file only when a caller asks to split.
        plan["dirty_keys"] = []
    if plan.get("action") == "reuse":
        current = read_csv(Path(args.step1))
        previous = set(keys_of(read_csv(reuse / "step1.csv")))
        dirty = sorted({k for k in keys_of(current) if k not in previous})
        plan["dirty_keys"] = dirty
        (reuse / "dirty_keys.json").write_text(json.dumps(dirty) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in plan.items() if k != "dirty_keys"}))
    return 0 if plan.get("action") == "reuse" else 2


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("plan")
    p.add_argument("--step1", required=True)
    p.add_argument("--reuse-dir", required=True)
    p.add_argument("--scored-name", default="step6e.csv")
    p.add_argument("--box-fp", default="")

    p = sub.add_parser("split")
    p.add_argument("--scored", required=True)
    p.add_argument("--dirty-keys", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("merge")
    p.add_argument("--previous", required=True)
    p.add_argument("--fresh", required=True)
    p.add_argument("--board", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("overlay-injuries")
    p.add_argument("--scored", required=True)
    p.add_argument("--stats", required=True)
    p.add_argument("--out", required=True)

    p = sub.add_parser("snapshot")
    p.add_argument("--reuse-dir", required=True)
    p.add_argument("--step1", required=True)
    p.add_argument("--box-fp", default="")
    p.add_argument("--file", action="append", default=[], help="name=path")

    p = sub.add_parser("box-fp")
    p.add_argument("--db", required=True)
    p.add_argument("--sport", default="nba")

    args = ap.parse_args(argv)
    if args.cmd == "plan":
        return _cmd_plan(args)
    if args.cmd == "split":
        dirty = json.loads(Path(args.dirty_keys).read_text(encoding="utf-8"))
        n = split_dirty(Path(args.scored), dirty, Path(args.out))
        print(json.dumps({"rows": n}))
        return 0
    if args.cmd == "merge":
        info = merge_reuse(Path(args.previous), Path(args.fresh), Path(args.board), Path(args.out))
        print(json.dumps(info))
        return 0
    if args.cmd == "overlay-injuries":
        n = overlay_injuries(Path(args.scored), Path(args.stats), Path(args.out))
        print(json.dumps({"updated": n}))
        return 0
    if args.cmd == "snapshot":
        files = {}
        for item in args.file:
            name, _, path = item.partition("=")
            if name and path:
                files[name] = Path(path)
        write_snapshot(Path(args.reuse_dir), step1=Path(args.step1), files=files, box_fp=args.box_fp)
        print(json.dumps({"ok": True, "files": sorted(files)}))
        return 0
    if args.cmd == "box-fp":
        print(box_fingerprint(Path(args.db), args.sport))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
