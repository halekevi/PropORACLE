"""Durable per-fetch prop-type mix log (no extra PrizePicks calls).

Appends one JSON line per step1 board stamp so the 3:45 / day-ahead
windows can be audited for late NBA shooting markets.
"""
from __future__ import annotations

import json
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping
from zoneinfo import ZoneInfo

_ET = ZoneInfo("America/New_York")
_REPO = Path(__file__).resolve().parents[1]
DEFAULT_LOG = _REPO / "data" / "reports" / "pp_fetch_prop_mix.jsonl"

# Matches the Nov-20+ NBA posting study: core vs shooting/volume.
_CORE_KEYS = frozenset(
    {
        "points",
        "rebounds",
        "assists",
        "threes",
        "steals",
        "blocks",
        "turnovers",
        "pts_reb",
        "pts_ast",
        "reb_ast",
        "pts_reb_ast",
        "stl_blk",
        "points_combo",
        "rebounds_combo",
        "assists_combo",
        "threes_combo",
        "steals_combo",
        "blocks_combo",
        "turnovers_combo",
        "pts_reb_combo",
        "pts_ast_combo",
        "reb_ast_combo",
        "pts_reb_ast_combo",
    }
)
_SHOOTING_KEYS = frozenset(
    {
        "fga",
        "fgm",
        "fta",
        "ftm",
        "threes_att",
        "fg2a",
        "fg2m",
        "pf",
        "fouls",
        "fga_combo",
        "fgm_combo",
        "fta_combo",
        "ftm_combo",
        "threes_att_combo",
        "fg2a_combo",
        "fg2m_combo",
    }
)


def _stamp() -> str:
    return datetime.now(_ET).strftime("%Y-%m-%dT%H:%M:%S%z")


def _prop_key(raw: Any, sport: str) -> str:
    try:
        from utils.prop_norm import prop_key

        hit = prop_key(raw, sport)
        if hit:
            return str(hit)
    except Exception:
        pass
    text = str(raw or "").strip().lower()
    return text or "unknown"


def classify_prop_group(key: str) -> str:
    k = str(key or "").strip().lower()
    if k in _CORE_KEYS or k.endswith("_combo") and k[: -len("_combo")] in _CORE_KEYS:
        return "core"
    if k in _SHOOTING_KEYS:
        return "shooting_volume"
    # Combos of shooting keys
    base = k[: -len("_combo")] if k.endswith("_combo") else k
    if base in _SHOOTING_KEYS:
        return "shooting_volume"
    if base in _CORE_KEYS:
        return "core"
    return "other"


def prop_mix_from_props(
    props: Iterable[Any],
    *,
    sport: str = "NBA",
) -> dict[str, Any]:
    """Count raw prop labels, canonical keys, and core/shooting/other groups."""
    props_list = list(props)
    by_raw: Counter[str] = Counter()
    by_key: Counter[str] = Counter()
    by_group: Counter[str] = Counter({"core": 0, "shooting_volume": 0, "other": 0})
    for raw in props_list:
        label = str(raw or "").strip() or "unknown"
        by_raw[label] += 1
        key = _prop_key(raw, sport)
        by_key[key] += 1
        by_group[classify_prop_group(key)] += 1
    return {
        "n_rows": len(props_list),
        "n_prop_types": len(by_raw),
        "by_group": dict(by_group),
        "by_prop_key": dict(sorted(by_key.items(), key=lambda kv: (-kv[1], kv[0]))),
        "by_prop_type": dict(sorted(by_raw.items(), key=lambda kv: (-kv[1], kv[0]))),
        "has_core": int(by_group.get("core") or 0) > 0,
        "has_shooting_volume": int(by_group.get("shooting_volume") or 0) > 0,
    }


def append_prop_mix(
    props: Iterable[Any],
    *,
    sport: str,
    source: str = "step1",
    slate_date: str = "",
    league_id: str = "",
    extra: Mapping[str, Any] | None = None,
    log_path: Path | None = None,
) -> dict[str, Any]:
    """Append one JSONL row and return the payload."""
    mix = prop_mix_from_props(props, sport=sport)
    payload: dict[str, Any] = {
        "ts_et": _stamp(),
        "sport": str(sport or "").strip().upper(),
        "source": str(source or "step1"),
        "slate_date": str(slate_date or "").strip(),
        "league_id": str(league_id or "").strip(),
        **mix,
    }
    if extra:
        payload["extra"] = dict(extra)
    path = Path(log_path) if log_path else DEFAULT_LOG
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    g = mix["by_group"]
    print(
        f"  [prop-mix {payload['sport']}] rows={mix['n_rows']} "
        f"core={g.get('core', 0)} shooting={g.get('shooting_volume', 0)} "
        f"other={g.get('other', 0)} -> {path.name}"
    )
    return payload


def window_bucket(ts_et: str) -> str:
    """Map an ET stamp into the study windows (day-before night / early AM / mid AM)."""
    raw = str(ts_et or "").strip()
    if not raw:
        return "unknown"
    try:
        # Accept with or without offset
        if len(raw) >= 19 and ("+" in raw[19:] or raw.endswith("Z")):
            dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        else:
            dt = datetime.strptime(raw[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=_ET)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_ET)
        local = dt.astimezone(_ET)
    except ValueError:
        return "unknown"
    h = local.hour + local.minute / 60.0
    # Day-ahead / overnight: 21:00 → 01:00 next calendar day
    if h >= 21.0 or h < 1.0:
        return "9pm_to_1am"
    if 1.0 <= h < 6.0:
        return "2am_to_6am"
    if 6.0 <= h < 11.0:
        return "6am_to_11am"
    return "other"


def load_mix_rows(log_path: Path | None = None) -> list[dict[str, Any]]:
    path = Path(log_path) if log_path else DEFAULT_LOG
    if not path.is_file():
        return []
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


def report_nba_fetch(
    *,
    slate_date: str = "",
    after_ts: str = "",
    log_path: Path | None = None,
) -> list[dict[str, Any]]:
    """Return NBA mix rows, optionally filtered, with window bucket attached."""
    out: list[dict[str, Any]] = []
    for row in load_mix_rows(log_path):
        if str(row.get("sport") or "").upper() not in {"NBA", "NBAP"}:
            continue
        if slate_date and str(row.get("slate_date") or "") not in {"", slate_date}:
            # Keep rows with empty slate_date if they fall after_ts filter
            if str(row.get("slate_date") or "") and str(row.get("slate_date")) != slate_date:
                continue
        ts = str(row.get("ts_et") or "")
        if after_ts and ts < after_ts:
            continue
        item = dict(row)
        item["window"] = window_bucket(ts)
        out.append(item)
    return out
