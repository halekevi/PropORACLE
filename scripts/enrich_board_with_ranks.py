#!/usr/bin/env python3
"""Refresh team ranks (if needed) and attach display columns to step8 / L5=5 files.

  py -3.14 scripts/enrich_board_with_ranks.py --sport NFL --date 2026-11-01
  py -3.14 scripts/enrich_board_with_ranks.py --sport CFB --file path/to/step8.xlsx
  py -3.14 scripts/enrich_board_with_ranks.py --sport NFL --file path.csv --force-refresh

Log line: source, rows, teams updated, oldest rank_as_of.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from utils.board_rank_display import (  # noqa: E402
    DISPLAY_RANK_COLS,
    empty_rank_count,
    enrich_board,
)

SPORTS_WITH_RANK_FILES = {"CFB", "CFB1H", "NFL", "NFLP"}


def _refresh(sport: str, *, force: bool, season: int, as_of: str) -> int:
    sp = sport.upper()
    if sp in {"CFB", "CFB1H"}:
        cmd = [
            sys.executable,
            str(REPO / "scripts" / "refresh_rankings.py"),
            "--sport",
            "cfb",
            "--max-age-days",
            "3",
        ]
        if force:
            cmd.append("--force")
        if season:
            cmd.extend(["--season", str(season)])
        return subprocess.call(cmd, cwd=str(REPO))
    if sp in {"NFL", "NFLP"}:
        # Rebuild unit ranks for current season (national + conf + div).
        from utils.nfl_team_unit_ranks import write_nfl_unit_rank_artifacts

        info = write_nfl_unit_rank_artifacts(
            REPO,
            season=season or None,
            refresh_games=force,
            as_of=as_of or None,
        )
        print(
            f"[NFL ranks] season={info['season']} teams={info['n_teams']} "
            f"games={info['n_games']} -> {info['ranks_path']}"
        )
        # Also refresh defense reference when forced / stale.
        cmd = [
            sys.executable,
            str(REPO / "scripts" / "refresh_rankings.py"),
            "--sport",
            "nfl",
            "--max-age-days",
            "3",
        ]
        if force:
            cmd.append("--force")
        return subprocess.call(cmd, cwd=str(REPO))
    return 0


def _assert_cfb_fresh(max_age_days: float = 3.0) -> None:
    path = REPO / "Sports" / "CFB" / "data" / "reference" / "cfb_team_unit_rankings.csv"
    if not path.is_file():
        raise SystemExit(f"CFB rank file missing: {path}")
    df = pd.read_csv(path, encoding="utf-8-sig", nrows=5)
    if "updated_at" not in df.columns:
        raise SystemExit("CFB rank file missing updated_at — rebuild required")
    full = pd.read_csv(path, encoding="utf-8-sig", usecols=["updated_at", "team_abbr"])
    ts = pd.to_datetime(full["updated_at"], utc=True, errors="coerce")
    oldest = ts.min()
    if pd.isna(oldest):
        raise SystemExit("CFB rank updated_at unparseable")
    age = (datetime.now(timezone.utc) - oldest.to_pydatetime()).total_seconds() / 86400.0
    if age > max_age_days:
        raise SystemExit(
            f"CFB ranks stale: oldest updated_at={oldest.date()} age={age:.1f}d "
            f"(max {max_age_days})"
        )


def _find_default_files(sport: str, slate: str) -> list[Path]:
    sp = sport.lower()
    out: list[Path] = []
    dated = REPO / "outputs" / slate / sp
    sports_out = REPO / "Sports" / sport.upper() / "outputs"
    candidates = [
        dated / f"step8_{sp}_direction_clean_{slate}.xlsx",
        dated / f"step8_{sp}_direction_clean.xlsx",
        sports_out / f"step8_{sp}_direction_clean.xlsx",
        dated / f"l5eq5_all_picks_{slate}.xlsx",
        dated / f"l5eq5_all_picks_{slate}.csv",
        REPO / "data" / "reports" / f"l5eq5_all_picks_{slate}.csv",
        REPO / "data" / "reports" / f"l5eq5_all_picks_{slate}.xlsx",
        REPO / "data" / "reports" / f"l5eq5_all_picks_{slate}.md",
    ]
    for p in candidates:
        if p.is_file() and p not in out:
            out.append(p)
    return out


def _read_any(path: Path) -> tuple[pd.DataFrame, str]:
    suf = path.suffix.lower()
    if suf in {".xlsx", ".xls"}:
        return pd.read_excel(path, sheet_name="ALL" if "step8" in path.name else 0), "xlsx"
    if suf == ".csv":
        return pd.read_csv(path, encoding="utf-8-sig"), "csv"
    if suf == ".md":
        # Prefer sidecar CSV when present
        side = path.with_suffix(".csv")
        if side.is_file():
            return pd.read_csv(side, encoding="utf-8-sig"), "md+csv"
        return pd.DataFrame(), "md"
    if suf == ".parquet":
        return pd.read_parquet(path), "parquet"
    raise SystemExit(f"Unsupported file type: {path}")


def _write_any(df: pd.DataFrame, path: Path, kind: str) -> None:
    if kind == "xlsx":
        try:
            from utils.io_excel import write_excel_sheets

            sheets = {"ALL": df}
            write_excel_sheets(path, sheets)
        except Exception:
            df.to_excel(path, index=False)
    elif kind in {"csv", "md+csv"}:
        csv_path = path if path.suffix.lower() == ".csv" else path.with_suffix(".csv")
        df.to_csv(csv_path, index=False, encoding="utf-8-sig")
        if kind == "md+csv" or path.suffix.lower() == ".md":
            _write_md_sample(df, path.with_suffix(".md"))
    elif kind == "parquet":
        df.to_parquet(path, index=False)
    else:
        df.to_csv(path.with_suffix(".csv"), index=False, encoding="utf-8-sig")


def _write_md_sample(df: pd.DataFrame, path: Path) -> None:
    cols = [
        c
        for c in (
            "sport",
            "bucket",
            "player",
            "Player",
            "team",
            "Team",
            "opp",
            "Opp",
            "prop",
            "Prop",
            "side",
            "Direction",
            "line",
            "Line",
            "own_off_rank_nat",
            "own_off_rank_conf",
            "opp_def_rank_nat",
            "opp_def_rank_conf",
            "pts_off_rank_nat",
            "pts_def_rank_nat",
            "matchup_support",
            "rank_as_of",
            "gap_l5",
            "gap_season",
        )
        if c in df.columns
    ]
    head = df[cols].head(40) if cols else df.head(40)
    lines = [
        f"# Rank-enriched picks ({path.stem})",
        "",
        f"rank_note: {df['rank_note'].iloc[0] if 'rank_note' in df.columns and len(df) else ''}",
        "",
        head.to_markdown(index=False) if hasattr(head, "to_markdown") else head.to_string(index=False),
        "",
    ]
    path.write_text("\n".join(lines), encoding="utf-8")


def _rank_log(sport: str, path: Path, df: pd.DataFrame, empty_before: int) -> dict:
    asof = ""
    if "rank_as_of" in df.columns:
        vals = [str(x)[:10] for x in df["rank_as_of"].dropna().astype(str) if str(x).strip()]
        asof = min(vals) if vals else ""
    unmatched = list(df.attrs.get("unmatched_abbrevs") or [])
    empty_after = empty_rank_count(df)
    teams = 0
    for c in ("team", "Team", "team_abbr"):
        if c in df.columns:
            teams = int(df[c].astype(str).nunique())
            break
    payload = {
        "source": str(path),
        "sport": sport,
        "rows": int(len(df)),
        "teams": teams,
        "empty_ranks_before": empty_before,
        "empty_ranks_after": empty_after,
        "oldest_rank_as_of": asof,
        "unmatched_abbrevs": unmatched,
        "logged_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    print(
        f"[board_ranks] source={path.name} rows={payload['rows']} "
        f"teams={teams} empty {empty_before}->{empty_after} "
        f"oldest_rank_as_of={asof or 'n/a'} unmatched={len(unmatched)}"
    )
    return payload


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sport", required=True)
    ap.add_argument("--date", default="", help="Board / slate date YYYY-MM-DD")
    ap.add_argument("--file", action="append", default=[], help="Explicit board path(s)")
    ap.add_argument("--force-refresh", action="store_true")
    ap.add_argument("--season", type=int, default=0)
    ap.add_argument("--skip-refresh", action="store_true")
    ap.add_argument(
        "--report",
        default="",
        help="Optional JSON report path (default data/reports/board_ranks_<sport>_<date>.json)",
    )
    args = ap.parse_args()
    sport = str(args.sport).strip().upper()
    slate = str(args.date or "").strip() or datetime.now().strftime("%Y-%m-%d")

    if not args.skip_refresh and sport in SPORTS_WITH_RANK_FILES:
        rc = _refresh(sport, force=bool(args.force_refresh), season=int(args.season), as_of=slate)
        if rc != 0:
            print(f"[board_ranks] WARN refresh exit {rc}", file=sys.stderr)
        if sport in {"CFB", "CFB1H"}:
            _assert_cfb_fresh(3.0)

    files = [Path(p) for p in args.file] if args.file else _find_default_files(sport, slate)
    if not files:
        print(f"[board_ranks] No board files found for {sport} {slate}", file=sys.stderr)
        return 1

    reports = []
    for path in files:
        df, kind = _read_any(path)
        if df.empty and kind == "md":
            print(f"[board_ranks] skip empty md {path}")
            continue
        # Normalize opp column for L5eq5 csv (opp vs opp_team)
        if "opp" in df.columns and "opp_team" not in df.columns:
            df["opp_team"] = df["opp"]
        if "side" in df.columns and "direction" not in df.columns:
            df["direction"] = df["side"]
        if "avg" in df.columns and "season_avg" not in df.columns:
            df["season_avg"] = df["avg"]
        empty_before = empty_rank_count(df) if "own_off_rank_nat" in df.columns else len(df)
        enriched = enrich_board(df, sport, repo=REPO)
        # Player-within-team rank when role tables exist
        try:
            from utils.role_context import lookup_team_rank

            pcol = next((c for c in ("player", "Player") if c in enriched.columns), None)
            tcol = next((c for c in ("team", "Team") if c in enriched.columns), None)
            propc = next((c for c in ("prop", "prop_type", "Prop") if c in enriched.columns), None)
            if pcol and tcol and propc:
                tr, tn = [], []
                for _, r in enriched.iterrows():
                    info = lookup_team_rank(
                        sport=sport,
                        player=str(r.get(pcol) or ""),
                        team=str(r.get(tcol) or ""),
                        prop=str(r.get(propc) or ""),
                    )
                    rk, n = info.get("team_rank"), info.get("team_n")
                    tr.append(f"{rk}/{n}" if rk != "" and n != "" else "")
                    tn.append(n)
                enriched["player_team_rank"] = tr
        except Exception as e:
            print(f"[board_ranks] player team rank skip: {e}")
        _write_any(enriched, path, kind)
        reports.append(_rank_log(sport, path, enriched, empty_before))

    out_path = Path(args.report) if args.report else (
        REPO / "data" / "reports" / f"board_ranks_{sport.lower()}_{slate}.json"
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(reports, indent=2), encoding="utf-8")
    print(f"[board_ranks] report -> {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
