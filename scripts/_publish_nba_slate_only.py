#!/usr/bin/env python3
"""Merge refreshed NBA step8 into slate JSON (preserve other sports).

Day-ahead / early combined can publish a thin NBA board (first tips only).
5AM and late-fetch must re-merge full step8 so Prop Explorer / props board
match PrizePicks game coverage. Coverage is verified against step1 teams.
"""
from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "scripts"))
import combined_slate_tickets as cst  # noqa: E402


def _is_combo_team(team: str) -> bool:
    t = (team or "").strip().upper()
    return ("/" in t) or ("+" in t) or (t in {"", "NAN", "NONE", "NULL"})


def _step1_today_teams(step1: Path, date: str) -> set[str]:
    if not step1.is_file():
        return set()
    df = pd.read_csv(step1, low_memory=False)
    if df.empty:
        return set()
    team_col = next((c for c in ("team", "pp_team", "team_abbr") if c in df.columns), None)
    if not team_col:
        return set()
    work = df
    if "game_date" in df.columns:
        gd = df["game_date"].astype(str).str[:10]
        work = df[gd == date]
    elif "start_time" in df.columns:
        st = df["start_time"].astype(str)
        work = df[st.str.startswith(date)]
    teams: set[str] = set()
    for raw in work[team_col].dropna().astype(str):
        t = raw.strip().upper()
        if _is_combo_team(t):
            continue
        teams.add(t)
    return teams


def _rows_teams(rows: list) -> set[str]:
    have: set[str] = set()
    for r in rows:
        if not isinstance(r, dict):
            continue
        for k in ("team", "Team", "team_abbr", "pp_team"):
            v = str(r.get(k) or "").strip().upper()
            if v and not _is_combo_team(v):
                have.add(v)
                break
    return have


def _load_nba(date: str) -> tuple[pd.DataFrame | None, Path | None]:
    candidates = [
        REPO / "outputs" / date / "nba" / "step8_all_direction_clean.xlsx",
        REPO / "outputs" / date / f"step8_nba_direction_clean_{date}.xlsx",
        REPO / "Sports" / "NBA" / "data" / "outputs" / "step8_all_direction_clean.xlsx",
        REPO / "Sports" / "NBA" / "step8_all_direction_clean.xlsx",
    ]
    path = next((p for p in candidates if p.is_file()), None)
    if path is None:
        return None, None
    df = cst.load_nba(str(path))
    if df is None or len(df) == 0:
        return None, path
    df = cst.enforce_target_date(df, "NBA", date, allow_cross_date_fallback=True)
    return df, path


def _write_nba_payload(date: str, rows: list, gen_at: str) -> None:
    out_dirs = [
        REPO / "mobile" / "www",
        REPO / "ui_runner" / "templates",
        REPO / "ui_runner" / "runtime",
    ]
    for outdir in out_dirs:
        outdir.mkdir(parents=True, exist_ok=True)
        slate_path = outdir / "slate_latest.json"
        if slate_path.is_file():
            try:
                payload = json.loads(slate_path.read_text(encoding="utf-8"))
            except Exception:
                payload = {"date": date, "sports": {}}
        else:
            payload = {"date": date, "sports": {}}
        sports = payload.get("sports") if isinstance(payload.get("sports"), dict) else {}
        sports["nba"] = rows
        payload["sports"] = sports
        payload["date"] = date
        payload["generated_at"] = gen_at
        payload = cst._sanitize_for_json(payload)
        slate_path.write_text(
            json.dumps(payload, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
        sport_doc = {
            "ok": True,
            "sport": "nba",
            "date": date,
            "generated_at": gen_at,
            "rows": rows,
        }
        (outdir / "slate_sport_nba.json").write_text(
            json.dumps(sport_doc, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
        total = sum(len(v) for v in sports.values() if isinstance(v, list))
        print(f"  {slate_path}  nba={len(rows)}  all_sports={total}")


def verify_nba_slate_coverage(date: str, rows: list | None = None) -> int:
    """Return non-zero when step1 has current-date teams missing from published slate."""
    step1 = REPO / "outputs" / date / "nba" / "step1_pp_props_today.csv"
    if not step1.is_file():
        step1 = REPO / "Sports" / "NBA" / "data" / "inputs" / "step1_pp_props_today.csv"
    need = _step1_today_teams(step1, date)
    if not need:
        print(f"[verify-nba] no current-date teams in {step1.name} — skip coverage check")
        return 0

    if rows is None:
        slate_path = REPO / "ui_runner" / "templates" / "slate_latest.json"
        if not slate_path.is_file():
            slate_path = REPO / "ui_runner" / "runtime" / "slate_latest.json"
        if not slate_path.is_file():
            print("[verify-nba] FAIL: no slate_latest.json to verify")
            return 2
        try:
            payload = json.loads(slate_path.read_text(encoding="utf-8"))
        except Exception as exc:
            print(f"[verify-nba] FAIL: cannot read slate_latest.json: {exc}")
            return 2
        sports = payload.get("sports") if isinstance(payload.get("sports"), dict) else {}
        rows = sports.get("nba") if isinstance(sports.get("nba"), list) else []

    if not rows:
        print(f"[verify-nba] FAIL: step1 has {len(need)} teams but slate nba has 0 rows")
        return 2

    have = _rows_teams(rows)
    missing = sorted(need - have)
    covered = sorted(need & have)
    print(
        f"[verify-nba] step1_teams={len(need)} slate_teams={len(have)} "
        f"covered={len(covered)} missing={len(missing)}"
    )
    if missing:
        print(f"[verify-nba] FAIL: missing NBA teams on slate: {', '.join(missing[:24])}")
        return 3
    # Soft signal: thin board vs a wide step1 (half the games never made the board).
    if len(need) >= 10 and len(have) < max(8, int(0.75 * len(need))):
        print(
            f"[verify-nba] FAIL: slate NBA too thin vs step1 "
            f"(slate={len(have)} step1={len(need)})"
        )
        return 4
    print("[verify-nba] OK: full step1 team coverage on slate")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = list(argv if argv is not None else sys.argv[1:])
    verify_only = False
    if "--verify-only" in args:
        verify_only = True
        args = [a for a in args if a != "--verify-only"]
    date = (args[0] if args else datetime.now().strftime("%Y-%m-%d")).strip()[:10]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        print(f"Bad date: {date}")
        return 1

    if verify_only:
        return verify_nba_slate_coverage(date)

    gen_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    df, path = _load_nba(date)
    if df is None or path is None or len(df) == 0:
        print(f"Missing readable NBA step8 for {date}")
        return 1

    rows = cst.dataframe_to_slate_sport_rows(df)
    print(f"NBA rows: {len(rows)} from {path}")
    _write_nba_payload(date, rows, gen_at)

    for p in (
        REPO / "mobile" / "www" / "slate_display_date.json",
        REPO / "ui_runner" / "templates" / "slate_display_date.json",
        REPO / "ui_runner" / "runtime" / "slate_display_date.json",
    ):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps({"date": date}, indent=2) + "\n", encoding="utf-8")

    return verify_nba_slate_coverage(date, rows)


if __name__ == "__main__":
    raise SystemExit(main())
