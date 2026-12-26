#!/usr/bin/env python3
"""
Refresh NFL / CFB ranking reference CSVs when missing or older than the weekly threshold.

  py scripts/refresh_rankings.py --sport all
  py scripts/refresh_rankings.py --sport nfl --force
  py scripts/refresh_rankings.py --sport cfb --season 2025
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
MAX_AGE_DAYS = 7
# CFB board builds fail if any team's updated_at is older than this.
CFB_MAX_AGE_DAYS = 3

NFL_REFERENCE = REPO_ROOT / "data" / "reference" / "nfl_team_defense.csv"
NFL_UNIT_RANKS = REPO_ROOT / "Sports" / "NFL" / "data" / "nfl_team_unit_ranks.csv"
CFB_REFERENCE = (
    REPO_ROOT / "Sports" / "CFB" / "data" / "reference" / "cfb_team_unit_rankings.csv"
)
CFB_ROOT = REPO_ROOT / "Sports" / "CFB"
NFL_PULL_SCRIPT = REPO_ROOT / "Sports" / "NFL" / "scripts" / "pull_nfl_defense_stats.py"
CFB_BUILD_SCRIPT = REPO_ROOT / "Sports" / "CFB" / "scripts" / "build_cfb_unit_rankings.py"


def file_age_days(path: Path) -> float | None:
    if not path.is_file():
        return None
    return (time.time() - path.stat().st_mtime) / 86400.0


def should_refresh(
    path: Path, *, force: bool, max_age_days: float = MAX_AGE_DAYS
) -> tuple[bool, float | None]:
    if force:
        return True, file_age_days(path)
    age = file_age_days(path)
    if age is None:
        return True, None
    return age > max_age_days, age


def _run_subprocess(cmd: list[str], label: str, *, cwd: Path | None = None) -> int:
    print(f"[{label}] refreshing...")
    proc = subprocess.run(cmd, cwd=str(cwd or REPO_ROOT), capture_output=True, text=True)
    if proc.stdout:
        print(proc.stdout.rstrip())
    if proc.stderr:
        print(proc.stderr.rstrip(), file=sys.stderr)
    if proc.returncode != 0:
        print(f"[{label}] WARN: exit {proc.returncode}", file=sys.stderr)
    return int(proc.returncode)


def refresh_nfl(*, force: bool = False, max_age_days: float = MAX_AGE_DAYS) -> int:
    label = "NFL"
    path = NFL_REFERENCE
    stale, age = should_refresh(path, force=force, max_age_days=max_age_days)
    if not stale:
        print(f"[{label}] rankings fresh (age: {age:.1f}d) — skip refresh")
        return 0
    if age is not None:
        print(f"[{label}] rankings stale (age: {age:.1f}d) — refresh")
    else:
        print(f"[{label}] rankings missing — refresh")

    if not NFL_PULL_SCRIPT.is_file():
        print(f"[{label}] ERROR: script not found: {NFL_PULL_SCRIPT}", file=sys.stderr)
        return 1
    rc = _run_subprocess([sys.executable, str(NFL_PULL_SCRIPT)], label)
    if rc == 0 and path.is_file():
        return 0
    # site.api team stats often 403; ESPN byteam table from step4 is the live source.
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    from utils.nfl_prop_defense import last_completed_nfl_season, sync_nfl_reference_defense

    legacy = REPO_ROOT / "Sports" / "NFL" / "data" / "defense_rankings.csv"
    if not legacy.is_file():
        print(f"[{label}] WARN: pull failed and no {legacy} to sync", file=sys.stderr)
        return rc
    df = pd.read_csv(legacy, encoding="utf-8-sig")
    season = last_completed_nfl_season()
    if "season" in df.columns and len(df):
        try:
            season = int(pd.to_numeric(df["season"], errors="coerce").dropna().iloc[0])
        except Exception:
            pass
    sync_nfl_reference_defense(df, season=season, reference_path=path)
    print(f"[{label}] synced reference from {legacy}")
    return 0


def _assert_cfb_updated_at_fresh(path: Path, max_age_days: float) -> int:
    """Fail if any team's updated_at is older than max_age_days."""
    if not path.is_file():
        print(f"[CFB] ERROR: missing {path}", file=sys.stderr)
        return 1
    df = pd.read_csv(path, encoding="utf-8-sig")
    if "updated_at" not in df.columns:
        print("[CFB] ERROR: updated_at column missing after rebuild", file=sys.stderr)
        return 1
    ts = pd.to_datetime(df["updated_at"], utc=True, errors="coerce")
    if ts.isna().all():
        print("[CFB] ERROR: updated_at unparseable", file=sys.stderr)
        return 1
    oldest = ts.min()
    from datetime import datetime, timezone

    age = (datetime.now(timezone.utc) - oldest.to_pydatetime()).total_seconds() / 86400.0
    n = len(df)
    teams = int(df["team_abbr"].nunique()) if "team_abbr" in df.columns else n
    print(
        f"[CFB] source={path.name} rows={n} teams_updated={teams} "
        f"oldest_rank_as_of={oldest.date()} age_days={age:.2f}"
    )
    if age > max_age_days:
        print(
            f"[CFB] ERROR: ranks older than {max_age_days}d (oldest {oldest.date()})",
            file=sys.stderr,
        )
        return 1
    return 0


def refresh_cfb(
    *, force: bool = False, season: int = 0, max_age_days: float = CFB_MAX_AGE_DAYS
) -> int:
    label = "CFB"
    path = CFB_REFERENCE
    # Prefer content updated_at over mtime when present.
    content_stale = True
    if path.is_file() and not force:
        try:
            df = pd.read_csv(path, encoding="utf-8-sig", usecols=["updated_at"])
            ts = pd.to_datetime(df["updated_at"], utc=True, errors="coerce").min()
            if pd.notna(ts):
                from datetime import datetime, timezone

                age = (datetime.now(timezone.utc) - ts.to_pydatetime()).total_seconds() / 86400.0
                content_stale = age > max_age_days
                if not content_stale:
                    print(f"[{label}] rankings fresh (updated_at age: {age:.1f}d) — skip refresh")
                    return _assert_cfb_updated_at_fresh(path, max_age_days)
        except Exception:
            content_stale = True
    stale, age = should_refresh(path, force=force, max_age_days=max_age_days)
    if not force and not content_stale and not stale:
        print(f"[{label}] rankings fresh (age: {age:.1f}d) — skip refresh")
        return _assert_cfb_updated_at_fresh(path, max_age_days)
    if age is not None:
        print(f"[{label}] rankings stale (age: {age:.1f}d) — refresh")
    else:
        print(f"[{label}] rankings missing — refresh")

    if not CFB_BUILD_SCRIPT.is_file():
        print(f"[{label}] ERROR: script not found: {CFB_BUILD_SCRIPT}", file=sys.stderr)
        return 1

    cmd = [sys.executable, str(CFB_BUILD_SCRIPT), "--max-cache-age-days", str(max_age_days)]
    if season:
        cmd.extend(["--season", str(int(season))])
    if force:
        cmd.append("--force")
    cmd.extend(["--out", str(CFB_REFERENCE)])
    rc = _run_subprocess(cmd, label, cwd=CFB_ROOT)
    if rc != 0:
        return rc
    return _assert_cfb_updated_at_fresh(path, max_age_days)


def refresh_nfl_unit_ranks(*, force: bool = False, season: int = 0, as_of: str = "") -> int:
    label = "NFL-unit"
    path = NFL_UNIT_RANKS
    stale, age = should_refresh(path, force=force, max_age_days=CFB_MAX_AGE_DAYS)
    if not stale:
        print(f"[{label}] rankings fresh (age: {age:.1f}d) — skip rebuild")
        return 0
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    from utils.nfl_team_unit_ranks import write_nfl_unit_rank_artifacts

    info = write_nfl_unit_rank_artifacts(
        REPO_ROOT,
        season=int(season) if season else None,
        refresh_games=bool(force),
        as_of=as_of or None,
    )
    print(
        f"[{label}] source={path.name} rows={info['n_teams']} "
        f"teams_updated={info['n_teams']} season={info['season']}"
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Refresh NFL/CFB ranking reference files if stale.")
    ap.add_argument("--sport", choices=("nfl", "cfb", "all"), default="all")
    ap.add_argument("--force", action="store_true", help="Refresh even if file is fresh.")
    ap.add_argument("--season", type=int, default=0, help="CFB/NFL season year (0 = auto).")
    ap.add_argument("--as-of", default="", help="Board date YYYY-MM-DD (no lookahead).")
    ap.add_argument(
        "--max-age-days",
        type=float,
        default=None,
        help="Stale threshold in days (CFB default 3, NFL defense default 7).",
    )
    args = ap.parse_args()

    exit_code = 0
    if args.sport in ("nfl", "all"):
        nfl_age = float(args.max_age_days) if args.max_age_days is not None else MAX_AGE_DAYS
        code = refresh_nfl(force=bool(args.force), max_age_days=nfl_age)
        exit_code = max(exit_code, code)
        code = refresh_nfl_unit_ranks(
            force=bool(args.force), season=int(args.season), as_of=str(args.as_of or "")
        )
        exit_code = max(exit_code, code)
    if args.sport in ("cfb", "all"):
        cfb_age = (
            float(args.max_age_days) if args.max_age_days is not None else CFB_MAX_AGE_DAYS
        )
        code = refresh_cfb(
            force=bool(args.force), season=int(args.season), max_age_days=cfb_age
        )
        exit_code = max(exit_code, code)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
