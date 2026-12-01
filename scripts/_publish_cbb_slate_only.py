#!/usr/bin/env python3
"""Merge refreshed CBB/WCBB step8 into slate JSON (preserve other sports).

Used after late-fetch -CBBOnly -SkipCombined so Prop Explorer / props board
see today's event props without waiting for a full combined write-web.
"""
from __future__ import annotations

import json
import subprocess
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "scripts"))
import combined_slate_tickets as cst  # noqa: E402


def _is_valid_xlsx(path: Path) -> bool:
    try:
        with zipfile.ZipFile(path, "r") as zf:
            return any(n.startswith("xl/") for n in zf.namelist())
    except (OSError, zipfile.BadZipFile):
        return False


def _step1_today_teams(step1: Path, date: str) -> set[str]:
    if not step1.is_file():
        return set()
    df = pd.read_csv(step1, low_memory=False)
    if "start_time" not in df.columns:
        return set()
    st = df["start_time"].astype(str)
    today = df[st.str.startswith(date)]
    team_col = next((c for c in ("team", "pp_team", "team_abbr") if c in today.columns), None)
    if not team_col:
        return set()
    return {str(t).strip().upper() for t in today[team_col].dropna() if str(t).strip()}


def _load_sport(sport: str, date: str) -> tuple[pd.DataFrame | None, Path | None]:
    key = sport.lower()
    if key == "cbb":
        candidates = [
            REPO / "outputs" / date / "cbb" / "step8_cbb_direction_clean.xlsx",
            REPO / "outputs" / date / f"step8_cbb_direction_clean_{date}.xlsx",
            REPO / "Sports" / "CBB" / "step8_cbb_direction_clean.xlsx",
        ]
        loader = cst.load_cbb
    else:
        candidates = [
            REPO / "outputs" / date / "wcbb" / "step8_wcbb_direction_clean.xlsx",
            REPO / "outputs" / date / f"step8_wcbb_direction_clean_{date}.xlsx",
        ]
        loader = cst.load_wcbb
    path = next((p for p in candidates if p.is_file() and _is_valid_xlsx(p)), None)
    if path is None:
        return None, None
    df = loader(str(path))
    df = cst.enforce_target_date(df, sport.upper(), date, allow_cross_date_fallback=True)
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
        slate_path.write_text(
            json.dumps(payload, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
        sport_doc = {
            "ok": True,
            "sport": sport,
            "date": date,
            "generated_at": gen_at,
            "rows": rows,
        }
        (outdir / f"slate_sport_{sport}.json").write_text(
            json.dumps(sport_doc, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
        total = sum(len(v) for v in sports.values() if isinstance(v, list))
        print(f"  {slate_path}  {sport}={len(rows)}  all_sports={total}")


def _verify_today_coverage(date: str, rows: list) -> int:
    """Return non-zero when step1 has current-date teams missing from published slate."""
    step1 = REPO / "outputs" / date / "cbb" / "step1_cbb.csv"
    need = _step1_today_teams(step1, date)
    if not need:
        print(f"[verify] no current-date teams in {step1.name} — skip coverage check")
        return 0
    if not rows:
        print(f"[verify] FAIL: step1 has {len(need)} current-date teams but slate has 0 rows")
        return 2
    have = set()
    for r in rows:
        for k in ("team", "Team", "team_abbr", "pp_team"):
            v = str(r.get(k) or "").strip().upper()
            if v:
                have.add(v)
                break
    missing = sorted(need - have)
    covered = sorted(need & have)
    print(
        f"[verify] current-date teams step1={len(need)} slate={len(have)} "
        f"covered={len(covered)} missing={len(missing)}"
    )
    if missing:
        print(f"[verify] FAIL: missing current-date teams on slate: {', '.join(missing[:20])}")
        return 3
    return 0


def main() -> int:
    date = (sys.argv[1] if len(sys.argv) > 1 else datetime.now().strftime("%Y-%m-%d")).strip()[:10]
    gen_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    published = 0
    cbb_rows: list = []

    for sport in ("cbb", "wcbb"):
        df, path = _load_sport(sport, date)
        if df is None or path is None:
            print(f"Missing readable {sport.upper()} step8 for {date}")
            continue
        rows = cst.dataframe_to_slate_sport_rows(df)
        print(f"{sport.upper()} rows: {len(rows)} from {path}")
        _write_sport_payload(sport, date, rows, gen_at)
        published += 1
        if sport == "cbb":
            cbb_rows = rows

    if published == 0:
        return 1

    for p in (
        REPO / "mobile" / "www" / "slate_display_date.json",
        REPO / "ui_runner" / "templates" / "slate_display_date.json",
        REPO / "ui_runner" / "runtime" / "slate_display_date.json",
    ):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps({"date": date}, indent=2) + "\n", encoding="utf-8")

    me_script = REPO / "scripts" / "build_matchup_edge_json.py"
    if me_script.is_file() and cbb_rows:
        print("  rebuilding cbb_matchup_edge.json …")
        proc = subprocess.run(
            [sys.executable, str(me_script), "--sport", "cbb"],
            cwd=str(REPO),
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            print(f"  WARN: build_matchup_edge_json cbb exit {proc.returncode}")
            if proc.stderr:
                print(proc.stderr[:500])
        else:
            print((proc.stdout or "").strip() or "  cbb_matchup_edge.json OK")

    return _verify_today_coverage(date, cbb_rows)


if __name__ == "__main__":
    raise SystemExit(main())
