"""Detect whether Grader 3AM already finished yesterday's slate.

Primary signal: data/cache/grader_ok_<YYYY-MM-DD>.flag written by run_grader.ps1.
Secondary: graded_*.xlsx probes for sports that are actually on.
Football NO_ACTUAL holes are warnings — they must not wipe a fresh grader_ok stamp
unless explicitly forced.
"""
from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

_ET = ZoneInfo("America/New_York")
_REPO = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class GraderSkipDecision:
    skip_grader: bool
    slate_date: str
    reason: str
    grader_ok_path: str = ""
    grader_ok_present: bool = False
    missing_graded: list[str] | None = None
    football_holes: bool = False

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["missing_graded"] = list(self.missing_graded or [])
        return d


def et_today(now: datetime | None = None) -> datetime:
    if now is None:
        return datetime.now(_ET)
    if now.tzinfo is None:
        return now.replace(tzinfo=_ET)
    return now.astimezone(_ET)


def grade_slate_date(now: datetime | None = None) -> str:
    """Slate graded by overnight 3AM is yesterday ET."""
    return (et_today(now) - timedelta(days=1)).strftime("%Y-%m-%d")


def grader_ok_path(repo: Path, slate_date: str) -> Path:
    return Path(repo) / "data" / "cache" / f"grader_ok_{slate_date}.flag"


def decide_skip_grader(
    repo: Path,
    *,
    slate_date: str = "",
    active_sports: list[str] | None = None,
    football_holes: bool = False,
    force_football_holes: bool = False,
    now: datetime | None = None,
) -> GraderSkipDecision:
    root = Path(repo)
    slate = (slate_date or grade_slate_date(now)).strip()[:10]
    ok_path = grader_ok_path(root, slate)
    ok_present = ok_path.is_file()

    sports = [str(s).strip().upper() for s in (active_sports or []) if str(s).strip()]
    # Only probe in-season sports that the 5AM wrapper historically cared about.
    probe_map = {
        "MLB": root / "outputs" / slate / f"graded_mlb_{slate}.xlsx",
        "SOCCER": root / "outputs" / slate / f"graded_soccer_{slate}.xlsx",
        "WNBA": root / "outputs" / slate / f"graded_wnba_{slate}.xlsx",
    }
    missing: list[str] = []
    for sp, path in probe_map.items():
        if sports and sp not in sports:
            continue
        if not path.is_file():
            missing.append(str(path))

    if ok_present and football_holes and force_football_holes:
        return GraderSkipDecision(
            False,
            slate,
            "football_holes_force_regrade",
            grader_ok_path=str(ok_path),
            grader_ok_present=True,
            missing_graded=missing,
            football_holes=True,
        )
    if ok_present:
        return GraderSkipDecision(
            True,
            slate,
            "grader_ok_stamp",
            grader_ok_path=str(ok_path),
            grader_ok_present=True,
            missing_graded=missing,
            football_holes=bool(football_holes),
        )
    if not missing:
        return GraderSkipDecision(
            True,
            slate,
            "graded_workbooks_present",
            grader_ok_path=str(ok_path),
            grader_ok_present=False,
            missing_graded=[],
            football_holes=bool(football_holes),
        )
    return GraderSkipDecision(
        False,
        slate,
        "missing_grader_ok_and_workbooks",
        grader_ok_path=str(ok_path),
        grader_ok_present=False,
        missing_graded=missing,
        football_holes=bool(football_holes),
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", default=str(_REPO))
    ap.add_argument("--slate", default="")
    ap.add_argument("--sports", default="", help="Comma sports considered active (MLB,SOCCER,WNBA,…)")
    ap.add_argument("--football-holes", action="store_true")
    ap.add_argument("--force-football-holes", action="store_true")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    sports = [s for s in args.sports.split(",") if s.strip()]
    d = decide_skip_grader(
        Path(args.repo),
        slate_date=args.slate,
        active_sports=sports,
        football_holes=bool(args.football_holes),
        force_football_holes=bool(args.force_football_holes),
    )
    if args.json:
        print(json.dumps(d.to_dict(), indent=2))
    else:
        print(
            f"skip={int(d.skip_grader)} reason={d.reason} slate={d.slate_date} "
            f"ok_present={int(d.grader_ok_present)} football_holes={int(d.football_holes)}"
        )
    return 0 if d.skip_grader else 1


if __name__ == "__main__":
    raise SystemExit(main())
