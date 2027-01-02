"""Skip Steps 4–8 when step1 has 0 rows or unchanged player/prop/line content.

Compares a stable board hash of the current step1 CSV against the last hash
saved for that sport+slate. No PrizePicks calls.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

_REPO = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class RebuildDecision:
    action: str  # "rebuild" | "skip"
    sport: str
    slate_date: str
    reason: str
    row_count: int = 0
    board_hash: str = ""
    prev_hash: str = ""
    step8_present: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def hash_path(repo: Path, sport: str, slate_date: str) -> Path:
    safe = str(sport or "UNK").strip().upper()
    slate = str(slate_date or "").strip()[:10] or "unknown"
    return Path(repo) / "data" / "cache" / "board_hashes" / f"{safe}_{slate}.json"


def _cell(row: dict[str, Any], *names: str) -> str:
    for n in names:
        if n in row and row[n] not in (None, ""):
            return str(row[n]).strip()
    return ""


def iter_step1_rows(path: Path) -> list[dict[str, str]]:
    p = Path(path)
    if not p.is_file():
        return []
    with p.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        return [dict(r) for r in reader]


def board_content_hash(rows: list[dict[str, Any]]) -> tuple[str, int]:
    """Hash active player|prop|line|pick_type triples (order-independent)."""
    keys: list[str] = []
    for row in rows:
        player = _cell(row, "player", "Player", "name")
        prop = _cell(row, "prop_type", "prop", "stat_type", "Prop")
        line = _cell(row, "line", "Line", "pp_line")
        pick = _cell(row, "pick_type", "odds_type", "Pick Type")
        if not player and not prop:
            continue
        keys.append(f"{player.lower()}|{prop.lower()}|{line}|{pick.lower()}")
    keys.sort()
    digest = hashlib.sha256("\n".join(keys).encode("utf-8")).hexdigest()
    return digest, len(keys)


def read_prev_hash(repo: Path, sport: str, slate_date: str) -> str:
    p = hash_path(repo, sport, slate_date)
    if not p.is_file():
        return ""
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return ""
    return str(data.get("board_hash") or "").strip()


def write_hash(
    repo: Path,
    sport: str,
    slate_date: str,
    board_hash: str,
    *,
    row_count: int = 0,
) -> Path:
    p = hash_path(repo, sport, slate_date)
    p.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "sport": str(sport).strip().upper(),
        "slate_date": str(slate_date).strip()[:10],
        "board_hash": board_hash,
        "row_count": int(row_count),
    }
    p.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return p


def decide_rebuild(
    sport: str,
    slate_date: str,
    step1_path: Path,
    *,
    step8_path: Path | None = None,
    repo: Path | None = None,
    persist: bool = False,
) -> RebuildDecision:
    root = Path(repo) if repo is not None else _REPO
    sport_u = str(sport or "").strip().upper()
    slate = str(slate_date or "").strip()[:10]
    step1 = Path(step1_path)
    step8_ok = bool(step8_path and Path(step8_path).is_file())
    if not step1.is_file():
        return RebuildDecision("rebuild", sport_u, slate, "missing_step1", step8_present=step8_ok)
    rows = iter_step1_rows(step1)
    digest, n = board_content_hash(rows)
    if n <= 0:
        return RebuildDecision(
            "skip",
            sport_u,
            slate,
            "zero_active_rows",
            row_count=0,
            board_hash=digest,
            step8_present=step8_ok,
        )
    prev = read_prev_hash(root, sport_u, slate)
    if prev and prev == digest and step8_ok:
        if persist:
            write_hash(root, sport_u, slate, digest, row_count=n)
        return RebuildDecision(
            "skip",
            sport_u,
            slate,
            "unchanged_board_hash",
            row_count=n,
            board_hash=digest,
            prev_hash=prev,
            step8_present=True,
        )
    # Persist the hash only after a successful score. Writing it here let a
    # killed rebuild look unchanged on the next window.
    reason = "new_or_changed_board" if (not prev or prev != digest) else "missing_step8"
    return RebuildDecision(
        "rebuild",
        sport_u,
        slate,
        reason,
        row_count=n,
        board_hash=digest,
        prev_hash=prev,
        step8_present=step8_ok,
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sport", required=True)
    ap.add_argument("--date", required=True)
    ap.add_argument("--step1", required=True)
    ap.add_argument("--step8", default="")
    ap.add_argument("--repo", default=str(_REPO))
    ap.add_argument("--persist", action="store_true")
    ap.add_argument("--commit", action="store_true", help="Write the current step1 hash after a successful score")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    if args.commit:
        rows = iter_step1_rows(Path(args.step1))
        digest, n = board_content_hash(rows)
        write_hash(Path(args.repo), args.sport, args.date, digest, row_count=n)
        print(f"commit\trows={n}\thash={digest[:12]}")
        return 0
    d = decide_rebuild(
        args.sport,
        args.date,
        Path(args.step1),
        step8_path=Path(args.step8) if args.step8 else None,
        repo=Path(args.repo),
        persist=bool(args.persist),
    )
    if args.json:
        print(json.dumps(d.to_dict(), indent=2))
    else:
        print(f"{d.action}\t{d.reason}\trows={d.row_count}\thash={d.board_hash[:12]}")
    return 0 if d.action == "skip" else 1


if __name__ == "__main__":
    raise SystemExit(main())
