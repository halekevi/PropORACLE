"""One PrizePicks player_id → game-log id map, keyed by IDs not names.

Layer rule: props carry pp_player_id. The reference layer (boxes / game logs)
joins on espn_athlete_id / mlb_player_id / nhl_player_id. This module is the
bridge. Name fold is a fill for missing ids only — never the primary key once
both sides have ids.
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

_REPO = Path(__file__).resolve().parents[1]
_ET = ZoneInfo("America/New_York")
_UNIFIED = _REPO / "data" / "reference" / "pp_player_id_map.csv"

# sport -> (path, pp_col, log_id_col, log_system)
_SOURCES: dict[str, tuple[Path, str, str, str]] = {
    "CBB": (
        _REPO / "Sports" / "CBB" / "data" / "reference" / "pp_to_espn_id_map.csv",
        "pp_player_id",
        "espn_athlete_id",
        "espn",
    ),
    "WCBB": (
        _REPO / "Sports" / "CBB" / "data" / "reference" / "pp_to_espn_id_map.csv",
        "pp_player_id",
        "espn_athlete_id",
        "espn",
    ),
    "CFB": (
        _REPO / "Sports" / "CFB" / "data" / "reference" / "pp_to_espn_id_map.csv",
        "pp_player_id",
        "espn_athlete_id",
        "espn",
    ),
    "NFL": (
        _REPO / "data" / "reference" / "pp_to_espn_id_map_nfl.csv",
        "pp_player_id",
        "espn_athlete_id",
        "espn",
    ),
    "SOCCER": (
        _REPO / "Sports" / "Soccer" / "data" / "reference" / "pp_to_espn_id_map_soccer.csv",
        "pp_player_id",
        "espn_athlete_id",
        "espn",
    ),
    "WNBA": (
        _REPO / "Sports" / "WNBA" / "data" / "reference" / "pp_to_espn_id_map_wnba.csv",
        "pp_player_id",
        "espn_athlete_id",
        "espn",
    ),
    "NHL": (
        _REPO / "Sports" / "NHL" / "data" / "reference" / "pp_to_nhl_id_map.csv",
        "pp_player_id",
        "nhl_player_id",
        "nhl",
    ),
    "TENNIS": (
        _REPO / "Sports" / "Tennis" / "data" / "reference" / "pp_to_espn_id_map_tennis.csv",
        "pp_player_id",
        "espn_athlete_id",
        "espn",
    ),
    "GOLF": (
        _REPO / "Sports" / "Golf" / "data" / "reference" / "pp_to_espn_id_map_golf.csv",
        "pp_player_id",
        "espn_athlete_id",
        "espn",
    ),
}


@dataclass(frozen=True)
class PlayerIdRow:
    sport: str
    pp_player_id: str
    log_player_id: str
    log_system: str  # espn | mlb | nhl | sackmann
    player_name: str = ""
    team: str = ""
    source: str = ""


def fold_name(value: object) -> str:
    return "".join(ch for ch in str(value or "").lower() if ch.isalnum())


def unified_path() -> Path:
    return _UNIFIED


def _read_csv(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        return []
    with path.open(encoding="utf-8-sig", newline="") as fh:
        return [{k: str(v or "").strip() for k, v in row.items()} for row in csv.DictReader(fh)]


def load_sport_map(sport: str) -> dict[str, PlayerIdRow]:
    """pp_player_id -> row for one sport (and name-norm fallbacks under name:)."""
    sport_u = str(sport or "").strip().upper()
    out: dict[str, PlayerIdRow] = {}

    if sport_u in _SOURCES:
        path, pp_col, log_col, system = _SOURCES[sport_u]
        for row in _read_csv(path):
            pp = str(row.get(pp_col) or "").strip()
            log_id = str(row.get(log_col) or "").strip()
            if not pp or not log_id or log_id.lower() in {"nan", "none"}:
                continue
            name = str(row.get("player_name") or row.get("name") or "").strip()
            team = str(row.get("team_abbr") or row.get("team") or "").strip()
            rec = PlayerIdRow(
                sport=sport_u,
                pp_player_id=pp,
                log_player_id=log_id,
                log_system=system,
                player_name=name,
                team=team,
                source=str(row.get("source") or path.name),
            )
            out[pp] = rec
            if name:
                out[f"name:{fold_name(name)}"] = rec

    if sport_u == "MLB":
        for row in _read_csv(_REPO / "Sports" / "MLB" / "mlb_id_cache.csv"):
            name = str(row.get("player_norm") or "").strip()
            log_id = str(row.get("mlb_player_id") or "").strip()
            if not name or not log_id:
                continue
            rec = PlayerIdRow("MLB", "", log_id, "mlb", name, source="mlb_id_cache")
            out[f"name:{fold_name(name)}"] = rec

    if sport_u == "NHL":
        for row in _read_csv(_REPO / "Sports" / "NHL" / "nhl_id_cache.csv"):
            name = str(row.get("player_name") or "").strip()
            log_id = str(row.get("nhl_player_id") or "").strip()
            if not name or not log_id:
                continue
            rec = PlayerIdRow("NHL", "", log_id, "nhl", name, source="nhl_id_cache")
            out[f"name:{fold_name(name)}"] = rec

    if sport_u == "SOCCER":
        for row in _read_csv(_REPO / "Sports" / "Soccer" / "soccer_espn_id_cache.csv"):
            name = str(row.get("player_norm") or "").strip()
            log_id = str(row.get("espn_athlete_id") or "").strip()
            if not name or not log_id:
                continue
            rec = PlayerIdRow("SOCCER", "", log_id, "espn", name, source="soccer_espn_id_cache")
            out[f"name:{fold_name(name)}"] = rec

    # Unified file overlays sport maps (ID keys win).
    if _UNIFIED.is_file():
        for row in _read_csv(_UNIFIED):
            if str(row.get("sport") or "").upper() != sport_u:
                continue
            pp = str(row.get("pp_player_id") or "").strip()
            log_id = str(row.get("log_player_id") or "").strip()
            if not pp or not log_id:
                continue
            rec = PlayerIdRow(
                sport=sport_u,
                pp_player_id=pp,
                log_player_id=log_id,
                log_system=str(row.get("log_system") or "espn"),
                player_name=str(row.get("player_name") or ""),
                team=str(row.get("team") or ""),
                source=str(row.get("source") or "unified"),
            )
            out[pp] = rec

    return out


def resolve(
    sport: str,
    *,
    pp_player_id: object = "",
    player_name: object = "",
) -> PlayerIdRow | None:
    """Resolve by PP id first, then folded name."""
    m = load_sport_map(sport)
    pp = str(pp_player_id or "").strip()
    if pp and pp in m:
        return m[pp]
    key = f"name:{fold_name(player_name)}"
    if key in m:
        return m[key]
    return None


def write_unified(rows: list[PlayerIdRow]) -> Path:
    _UNIFIED.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(_ET).strftime("%Y-%m-%dT%H:%M:%S")
    with _UNIFIED.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(
            fh,
            fieldnames=[
                "sport",
                "pp_player_id",
                "log_player_id",
                "log_system",
                "player_name",
                "team",
                "source",
                "updated_at",
            ],
        )
        w.writeheader()
        for row in sorted(rows, key=lambda r: (r.sport, r.pp_player_id or r.player_name)):
            if not row.pp_player_id and not row.log_player_id:
                continue
            w.writerow({
                "sport": row.sport,
                "pp_player_id": row.pp_player_id,
                "log_player_id": row.log_player_id,
                "log_system": row.log_system,
                "player_name": row.player_name,
                "team": row.team,
                "source": row.source,
                "updated_at": stamp,
            })
    return _UNIFIED
