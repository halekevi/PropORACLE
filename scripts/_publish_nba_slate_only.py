#!/usr/bin/env python3
"""Merge refreshed NBA / NBA1H / NBA1Q step8 into slate JSON (preserve other sports).

Day-ahead / early combined can publish a thin or empty period board.
5AM and late-fetch must re-merge full dated step8 so Prop Explorer matches
PrizePicks game coverage. Coverage is verified against each board's step1 teams.
"""
from __future__ import annotations

import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "scripts"))
import combined_slate_tickets as cst  # noqa: E402

SPORT_KEYS = ("nba", "nba1h", "nba1q")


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


def _step1_candidates(sport: str, date: str) -> list[Path]:
    if sport == "nba":
        return [
            REPO / "outputs" / date / "nba" / "step1_pp_props_today.csv",
            REPO / "Sports" / "NBA" / "data" / "inputs" / "step1_pp_props_today.csv",
        ]
    if sport == "nba1h":
        return [
            REPO / "outputs" / date / "nba1h" / "step1_nba1h_props.csv",
            REPO / "Sports" / "NBA" / "data" / "inputs" / "step1_nba1h_props.csv",
        ]
    return [
        REPO / "outputs" / date / "nba1q" / "step1_nba1q_props.csv",
        REPO / "Sports" / "NBA" / "data" / "inputs" / "step1_nba1q_props.csv",
    ]


def _step8_candidates(sport: str, date: str) -> list[Path]:
    if sport == "nba":
        return [
            REPO / "outputs" / date / "nba" / "step8_all_direction_clean.xlsx",
            REPO / "outputs" / date / f"step8_nba_direction_clean_{date}.xlsx",
            REPO / "Sports" / "NBA" / "data" / "outputs" / "step8_all_direction_clean.xlsx",
            REPO / "Sports" / "NBA" / "step8_all_direction_clean.xlsx",
        ]
    if sport == "nba1h":
        return [
            REPO / "outputs" / date / "nba1h" / "step8_nba1h_direction_clean.xlsx",
            REPO / "outputs" / date / f"step8_nba1h_direction_clean_{date}.xlsx",
            REPO / "Sports" / "NBA" / "step8_nba1h_direction_clean.xlsx",
        ]
    return [
        REPO / "outputs" / date / "nba1q" / "step8_nba1q_direction_clean.xlsx",
        REPO / "outputs" / date / f"step8_nba1q_direction_clean_{date}.xlsx",
        REPO / "Sports" / "NBA" / "step8_nba1q_direction_clean.xlsx",
    ]


def _loader_for(sport: str) -> Callable[[str], pd.DataFrame]:
    if sport == "nba":
        return cst.load_nba
    if sport == "nba1h":
        return cst.load_nba1h
    return cst.load_nba1q


def _sport_label(sport: str) -> str:
    return {"nba": "NBA", "nba1h": "NBA1H", "nba1q": "NBA1Q"}[sport]


def _load_sport(sport: str, date: str) -> tuple[pd.DataFrame | None, Path | None]:
    path = next((p for p in _step8_candidates(sport, date) if p.is_file()), None)
    if path is None:
        return None, None
    df = _loader_for(sport)(str(path))
    if df is None or len(df) == 0:
        return None, path
    df = cst.enforce_target_date(df, _sport_label(sport), date, allow_cross_date_fallback=True)
    return df, path


def _write_sport_payload(sport: str, date: str, rows: list, gen_at: str) -> None:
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
        sports[sport] = rows
        payload["sports"] = sports
        payload["date"] = date
        payload["generated_at"] = gen_at
        payload = cst._sanitize_for_json(payload)
        # Windows sometimes returns Errno 22 on in-place overwrite of a large
        # slate_latest.json; write temp then atomic replace.
        text = json.dumps(payload, ensure_ascii=False, default=str)
        tmp = slate_path.with_name(slate_path.name + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, slate_path)
        sport_doc = {
            "ok": True,
            "sport": sport,
            "date": date,
            "generated_at": gen_at,
            "rows": rows,
        }
        sport_path = outdir / f"slate_sport_{sport}.json"
        sport_tmp = sport_path.with_name(sport_path.name + ".tmp")
        sport_tmp.write_text(
            json.dumps(sport_doc, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
        os.replace(sport_tmp, sport_path)
        total = sum(len(v) for v in sports.values() if isinstance(v, list))
        print(f"  {slate_path}  {sport}={len(rows)}  all_sports={total}")


def _read_slate_sport_rows(sport: str) -> list | None:
    for slate_path in (
        REPO / "ui_runner" / "templates" / "slate_latest.json",
        REPO / "ui_runner" / "runtime" / "slate_latest.json",
    ):
        if not slate_path.is_file():
            continue
        try:
            payload = json.loads(slate_path.read_text(encoding="utf-8"))
        except Exception as exc:
            print(f"[verify-{sport}] FAIL: cannot read {slate_path.name}: {exc}")
            return None
        sports = payload.get("sports") if isinstance(payload.get("sports"), dict) else {}
        rows = sports.get(sport)
        return rows if isinstance(rows, list) else []
    print(f"[verify-{sport}] FAIL: no slate_latest.json to verify")
    return None


def verify_sport_coverage(sport: str, date: str, rows: list | None = None) -> int:
    """Return non-zero when step1 has current-date teams missing from published slate."""
    step1 = next((p for p in _step1_candidates(sport, date) if p.is_file()), None)
    if step1 is None:
        print(f"[verify-{sport}] no step1 file — skip coverage check")
        return 0
    need = _step1_today_teams(step1, date)
    if not need:
        print(f"[verify-{sport}] no current-date teams in {step1.name} — skip coverage check")
        return 0

    if rows is None:
        rows = _read_slate_sport_rows(sport)
        if rows is None:
            return 2

    if not rows:
        print(f"[verify-{sport}] FAIL: step1 has {len(need)} teams but slate {sport} has 0 rows")
        return 2

    have = _rows_teams(rows)
    missing = sorted(need - have)
    covered = sorted(need & have)
    print(
        f"[verify-{sport}] step1_teams={len(need)} slate_teams={len(have)} "
        f"covered={len(covered)} missing={len(missing)}"
    )
    if missing:
        print(
            f"[verify-{sport}] FAIL: missing teams on slate: {', '.join(missing[:24])}"
        )
        return 3
    # Full NBA: half-slate day-ahead must not pass (need>=10). Period boards are smaller.
    min_need_for_thin = 10 if sport == "nba" else 6
    if len(need) >= min_need_for_thin and len(have) < max(
        4 if sport != "nba" else 8, int(0.75 * len(need))
    ):
        print(
            f"[verify-{sport}] FAIL: slate too thin vs step1 "
            f"(slate={len(have)} step1={len(need)})"
        )
        return 4
    print(f"[verify-{sport}] OK: full step1 team coverage on slate")
    return 0


def verify_nba_slate_coverage(date: str, rows: list | None = None) -> int:
    """Back-compat: verify full-game NBA only when rows passed; else all boards.

    Period boards (1H/1Q) often lag the full-game rebuild during 5AM. Missing
    period coverage is printed as WARN and does not hard-fail live publish;
    an empty/thin full-game NBA slate still fails.
    """
    if rows is not None:
        return verify_sport_coverage("nba", date, rows)
    worst = verify_sport_coverage("nba", date)
    for sport in SPORT_KEYS:
        if sport == "nba":
            continue
        code = verify_sport_coverage(sport, date)
        if code != 0:
            print(
                f"[verify-{sport}] WARN: period coverage incomplete "
                f"(exit {code}; not blocking publish)"
            )
    return worst


def publish_sport(sport: str, date: str, gen_at: str) -> int:
    df, path = _load_sport(sport, date)
    step1 = next((p for p in _step1_candidates(sport, date) if p.is_file()), None)
    need = _step1_today_teams(step1, date) if step1 else set()

    if df is None or path is None or len(df) == 0:
        if need:
            print(f"Missing readable {_sport_label(sport)} step8 for {date} but step1 has teams")
            return 1
        print(f"No {_sport_label(sport)} step8/step1 for {date} — skip")
        return 0

    rows = cst.dataframe_to_slate_sport_rows(df)
    print(f"{_sport_label(sport)} rows: {len(rows)} from {path}")
    _write_sport_payload(sport, date, rows, gen_at)
    return verify_sport_coverage(sport, date, rows)


def main(argv: list[str] | None = None) -> int:
    args = list(argv if argv is not None else sys.argv[1:])
    verify_only = False
    if "--verify-only" in args:
        verify_only = True
        args = [a for a in args if a != "--verify-only"]

    sports = list(SPORT_KEYS)
    if "--sport" in args:
        i = args.index("--sport")
        if i + 1 >= len(args):
            print("Missing value for --sport")
            return 1
        raw = args[i + 1].strip().lower()
        args = args[:i] + args[i + 2 :]
        if raw not in SPORT_KEYS:
            print(f"Bad --sport {raw}; expected one of {', '.join(SPORT_KEYS)}")
            return 1
        sports = [raw]

    date = (args[0] if args else datetime.now().strftime("%Y-%m-%d")).strip()[:10]
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        print(f"Bad date: {date}")
        return 1

    if verify_only:
        if sports == list(SPORT_KEYS):
            return verify_nba_slate_coverage(date)
        worst = 0
        for sport in sports:
            code = verify_sport_coverage(sport, date)
            if code > worst:
                worst = code
        return worst

    gen_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    worst = 0
    published = 0
    for sport in sports:
        code = publish_sport(sport, date, gen_at)
        if code == 0:
            published += 1
        if code > worst:
            worst = code

    if published:
        date_text = json.dumps({"date": date}, indent=2) + "\n"
        for p in (
            REPO / "mobile" / "www" / "slate_display_date.json",
            REPO / "ui_runner" / "templates" / "slate_display_date.json",
            REPO / "ui_runner" / "runtime" / "slate_display_date.json",
        ):
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_name(p.name + ".tmp")
            tmp.write_text(date_text, encoding="utf-8")
            os.replace(tmp, p)

    # Period coverage lags should not fail a successful full-game NBA publish.
    if sports == list(SPORT_KEYS):
        return verify_sport_coverage("nba", date)
    return worst


if __name__ == "__main__":
    raise SystemExit(main())
