"""Refresh PP→log id maps for WNBA/tennis/golf/NHL/soccer (side path).

Harvests ids from recent step4 boards when present, merges into sport map CSVs,
rewrites data/reference/pp_player_id_map.csv, and writes match rates + unmatched
names under data/reports/. Does not change nightly pipeline wiring.

  py -3.14 scripts/refresh_pp_id_maps_side.py
"""
from __future__ import annotations

import csv
import json
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from utils.pp_player_ids import (  # noqa: E402
    PlayerIdRow,
    fold_name,
    load_sport_map,
    write_unified,
)
from scripts.build_pp_player_id_map import (  # noqa: E402
    SPORTS,
    _latest_step1,
    collect_unified_rows,
    match_rate,
)

_ET = ZoneInfo("America/New_York")

TARGETS = {
    "WNBA": {
        "path": _REPO / "Sports" / "WNBA" / "data" / "reference" / "pp_to_espn_id_map_wnba.csv",
        "log_col": "espn_athlete_id",
        "system": "espn",
        "step4_globs": ["outputs/*/wnba/step4*.csv", "Sports/WNBA/**/step4*.csv"],
        "id_cols": ("nba_player_id", "espn_athlete_id", "espn_player_id", "athlete_id"),
    },
    "TENNIS": {
        "path": _REPO / "Sports" / "Tennis" / "data" / "reference" / "pp_to_espn_id_map_tennis.csv",
        "log_col": "espn_athlete_id",
        "system": "espn",
        "step4_globs": ["outputs/*/tennis/step4*.csv", "Sports/Tennis/**/step4*.csv"],
        "id_cols": ("espn_athlete_id", "espn_player_id", "athlete_id", "player_espn_id"),
    },
    "NHL": {
        "path": _REPO / "Sports" / "NHL" / "data" / "reference" / "pp_to_nhl_id_map.csv",
        "log_col": "nhl_player_id",
        "system": "nhl",
        "step4_globs": ["outputs/*/nhl/step4*.csv", "Sports/NHL/**/step4*.csv"],
        "id_cols": ("nhl_player_id", "nhl_id", "athlete_id"),
    },
    "SOCCER": {
        "path": _REPO / "Sports" / "Soccer" / "data" / "reference" / "pp_to_espn_id_map_soccer.csv",
        "log_col": "espn_athlete_id",
        "system": "espn",
        "step4_globs": ["outputs/*/soccer/step4*.csv", "Sports/Soccer/**/step4*.csv"],
        "id_cols": ("espn_athlete_id", "espn_player_id", "athlete_id"),
    },
    "GOLF": {
        "path": _REPO / "Sports" / "Golf" / "data" / "reference" / "pp_to_espn_id_map_golf.csv",
        "log_col": "espn_athlete_id",
        "system": "espn",
        "step4_globs": ["outputs/*/golf/step4*.csv", "Sports/Golf/**/step4*.csv"],
        "id_cols": ("espn_athlete_id", "espn_player_id", "athlete_id", "pga_player_id"),
    },
}


def _load_existing(path: Path, log_col: str) -> dict[str, dict]:
    if not path.is_file():
        return {}
    out = {}
    with path.open(encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            pp = str(row.get("pp_player_id") or "").strip()
            log_id = str(row.get(log_col) or "").strip()
            if pp and log_id and log_id.lower() not in {"nan", "none"}:
                out[pp] = row
    return out


def _harvest(sport: str, cfg: dict) -> dict[str, dict]:
    found: dict[str, dict] = {}
    paths: list[Path] = []
    for g in cfg["step4_globs"]:
        paths.extend(_REPO.glob(g))
    paths = [p for p in paths if p.is_file() and p.stat().st_size > 200]
    paths.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    stamp = datetime.now(_ET).strftime("%Y-%m-%d")
    for path in paths[:6]:
        try:
            df = pd.read_csv(path, low_memory=False)
        except Exception:
            continue
        pp_col = next((c for c in ("player_id", "pp_player_id") if c in df.columns), None)
        name_col = next((c for c in ("player", "player_name", "name") if c in df.columns), None)
        team_col = next((c for c in ("team", "team_abbr") if c in df.columns), None)
        log_col = next((c for c in cfg["id_cols"] if c in df.columns), None)
        if not pp_col or not log_col:
            continue
        for _, r in df[[c for c in (pp_col, log_col, name_col, team_col) if c]].drop_duplicates().iterrows():
            pp = str(r.get(pp_col) or "").strip().split(".")[0]
            log_id = str(r.get(log_col) or "").strip().split(".")[0]
            if not pp or not log_id or log_id.lower() in {"nan", "none", ""}:
                continue
            found[pp] = {
                "pp_player_id": pp,
                cfg["log_col"]: log_id,
                "player_name": str(r.get(name_col) or "") if name_col else "",
                "team_abbr": str(r.get(team_col) or "") if team_col else "",
                "source": path.name,
                "updated_at": stamp,
            }
    return found


def _write_map(path: Path, log_col: str, rows: dict[str, dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = ["pp_player_id", log_col, "player_name", "team_abbr", "source", "updated_at"]
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for pp in sorted(rows, key=lambda x: int(x) if x.isdigit() else x):
            r = rows[pp]
            w.writerow({k: r.get(k, "") for k in fields})
    return len(rows)


def _unmatched(sport: str, df: pd.DataFrame) -> list[dict]:
    if df.empty:
        return []
    m = load_sport_map(sport)
    pp_col = next((c for c in ("player_id", "pp_player_id") if c in df.columns), "")
    name_col = next((c for c in ("player", "player_name", "name") if c in df.columns), "")
    team_col = next((c for c in ("team", "team_abbr") if c in df.columns), "")
    keys = df[[c for c in (pp_col, name_col, team_col) if c]].drop_duplicates()
    out = []
    for _, row in keys.iterrows():
        pp = str(row[pp_col]).strip().split(".")[0] if pp_col else ""
        name = str(row[name_col]).strip() if name_col else ""
        if pp and pp in m and m[pp].pp_player_id:
            continue
        if f"name:{fold_name(name)}" in m:
            continue
        out.append({
            "sport": sport,
            "pp_player_id": pp,
            "player": name,
            "team": str(row[team_col]).strip() if team_col else "",
        })
    return out


def main() -> int:
    harvest_notes = {}
    for sport, cfg in TARGETS.items():
        existing = _load_existing(cfg["path"], cfg["log_col"])
        before_n = len(existing)
        harvested = _harvest(sport, cfg)
        existing.update(harvested)
        n = _write_map(cfg["path"], cfg["log_col"], existing)
        harvest_notes[sport] = {
            "path": str(cfg["path"].relative_to(_REPO)).replace("\\", "/"),
            "before": before_n,
            "harvested_new": max(0, n - before_n),
            "after": n,
            "harvest_keys": len(harvested),
        }
        print(f"[{sport}] map {before_n} -> {n} (+{max(0,n-before_n)}) path={cfg['path'].name}")

    rows = collect_unified_rows()
    path = write_unified(rows)
    print(f"unified {path} rows={len(rows)}")

    rates = []
    unmatched: list[dict] = []
    print(f"{'sport':8} {'n':>6} {'id%':>7} {'name%':>7} {'any%':>7} {'miss':>6}")
    for sport in ["WNBA", "TENNIS", "GOLF", "NHL", "SOCCER"]:
        df = _latest_step1(sport)
        rate = match_rate(sport, df)
        rates.append(rate)
        print(
            f"{sport:8} {rate['n']:6} "
            f"{rate['by_id_pct'] if rate['by_id_pct'] is not None else '-':>7} "
            f"{rate['by_name_pct'] if rate['by_name_pct'] is not None else '-':>7} "
            f"{rate['any_pct'] if rate['any_pct'] is not None else '-':>7} "
            f"{rate['miss']:6}"
        )
        unmatched.extend(_unmatched(sport, df))

    out = {
        "updated_at": datetime.now(_ET).isoformat(timespec="seconds"),
        "harvest": harvest_notes,
        "unified_rows": len(rows),
        "unified_path": str(path),
        "match_rates": rates,
        "unmatched_n": len(unmatched),
        "unmatched": unmatched[:500],
    }
    rep = _REPO / "data" / "reports" / "pp_id_maps_side_refresh.json"
    rep.write_text(json.dumps(out, indent=2), encoding="utf-8")
    names = _REPO / "data" / "reports" / "pp_id_maps_unmatched.csv"
    with names.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["sport", "pp_player_id", "player", "team"])
        w.writeheader()
        for row in unmatched:
            w.writerow(row)
    print(f"WROTE {rep}")
    print(f"WROTE {names} unmatched={len(unmatched)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
