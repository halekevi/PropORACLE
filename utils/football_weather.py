"""Pre-tip weather for NFL and CFB.

One row per ESPN event. Readings update until kickoff, and only when the
reading can be flagged (dome, precip, wind, or calm). After kickoff the
stored row stays. A game with no pre-tip row is never filled from archive
weather.

ESPN's weather object is used when it has wind or precipitation. Otherwise
Open-Meteo supplies the kickoff hour. Domes are recorded and not sent to
Open-Meteo.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
CFB_FREEZE = _REPO / "Sports" / "CFB" / "data" / "cfb_weather_freeze.json"
NFL_FREEZE = _REPO / "Sports" / "NFL" / "data" / "nfl_weather_freeze.json"

CFB_SCOREBOARD = (
    "https://site.api.espn.com/apis/site/v2/sports/football/college-football/scoreboard"
)
OPEN_METEO = "https://api.open-meteo.com/v1/forecast"

WIND_PASS_MPH = 15.0
WIND_HIGH_MPH = 20.0
PRECIP_MM = 0.5
_PRECIP_WORDS = ("rain", "snow", "storm", "shower", "drizzle")
_ET = ZoneInfo("America/New_York")
_NUM_RE = re.compile(r"-?\d+(?:\.\d+)?")

FREEZE_FLAGS = frozenset({"dome", "precip", "high_wind", "wind", "calm"})
OpenMeteo = Callable[[float, float, str], dict[str, float | None]]


def num_or_none(value: object) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        if number != number:
            return None
        return number
    match = _NUM_RE.search(str(value))
    if not match:
        return None
    try:
        return float(match.group(0))
    except ValueError:
        return None


def as_bool(value: object) -> bool | None:
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    text = str(value).strip().lower()
    if text in {"", "nan", "none"}:
        return None
    if text in {"1", "true", "yes", "y"}:
        return True
    if text in {"0", "false", "no", "n"}:
        return False
    return None


def weather_flag(
    *,
    indoor: bool,
    wind_mph: float | None,
    precip_mm: float | None,
    condition: str = "",
) -> str:
    if indoor:
        return "dome"
    condition_l = str(condition or "").strip().lower()
    if precip_mm is not None and precip_mm >= PRECIP_MM:
        return "precip"
    if any(word in condition_l for word in _PRECIP_WORDS):
        return "precip"
    if wind_mph is None:
        return "unknown"
    if wind_mph >= WIND_HIGH_MPH:
        return "high_wind"
    if wind_mph >= WIND_PASS_MPH:
        return "wind"
    return "calm"


def sport_family(sport: object) -> str:
    text = str(sport or "").strip().upper()
    if text.startswith("CFB"):
        return "CFB"
    if text.startswith("NFL"):
        return "NFL"
    return text


def freeze_path(sport: object) -> Path:
    family = sport_family(sport)
    if family == "CFB":
        return CFB_FREEZE
    if family == "NFL":
        return NFL_FREEZE
    raise ValueError(f"no weather freeze for {sport}")


def et_date(value: object) -> str:
    text = str(value or "").strip()
    if not text or text.lower() in {"nan", "none", "nat"}:
        return ""
    if len(text) >= 10 and text[4] == "-" and "T" not in text[:11] and " " not in text[:11]:
        return text[:10]
    ts = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(ts):
        return text[:10] if len(text) >= 10 and text[4] == "-" else ""
    try:
        return ts.tz_convert(_ET).strftime("%Y-%m-%d")
    except Exception:
        return str(ts)[:10]


def parse_kickoff(value: object) -> datetime | None:
    text = str(value or "").strip()
    if not text or text.lower() in {"nan", "none", "nat"}:
        return None
    ts = pd.to_datetime(value, utc=True, errors="coerce")
    if pd.isna(ts):
        return None
    dt = ts.to_pydatetime()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def before_kickoff(kickoff: object, now: datetime) -> bool:
    kt = parse_kickoff(kickoff)
    if kt is None:
        return False
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc) < kt


def _get_json(url: str, params: dict | None = None, timeout: float = 25.0) -> dict:
    full = url if not params else f"{url}?{urlencode(params)}"
    req = Request(full, headers={"User-Agent": "PropOracle/1.0", "Accept": "application/json"})
    with urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return payload if isinstance(payload, dict) else {}


def open_meteo_hour(lat: float, lon: float, kickoff_iso: str) -> dict[str, float | None]:
    empty = {"temp_f": None, "wind_mph": None, "precip_mm": None}
    kt = parse_kickoff(kickoff_iso)
    if kt is None:
        return empty
    hour = kt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:00")
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": "temperature_2m,precipitation,wind_speed_10m",
        "temperature_unit": "fahrenheit",
        "wind_speed_unit": "mph",
        "precipitation_unit": "mm",
        "timezone": "UTC",
        "start_hour": hour,
        "end_hour": hour,
    }
    try:
        data = _get_json(OPEN_METEO, params=params, timeout=20.0)
    except Exception:
        return empty
    hourly = data.get("hourly") or {}
    times = hourly.get("time") or []
    idx = times.index(hour) if hour in times else 0

    def _at(key: str) -> float | None:
        vals = hourly.get(key) or []
        if idx >= len(vals):
            return None
        return num_or_none(vals[idx])

    return {
        "temp_f": _at("temperature_2m"),
        "wind_mph": _at("wind_speed_10m"),
        "precip_mm": _at("precipitation"),
    }


def _coords(event: dict[str, Any]) -> tuple[float, float] | None:
    lat = num_or_none(event.get("lat"))
    lon = num_or_none(event.get("lon"))
    if lat is None or lon is None:
        return None
    return lat, lon


def _espn_usable(wind: float | None, precip: float | None, condition: str) -> bool:
    if wind is not None:
        return True
    if precip is not None and precip >= PRECIP_MM:
        return True
    return any(word in condition for word in _PRECIP_WORDS)


def resolve_weather(event: dict[str, Any], *, open_meteo: OpenMeteo | None = None) -> dict[str, Any]:
    """Fill wind, temp, precip, and weather_flag. Domes skip Open-Meteo."""
    rec = dict(event)
    condition = str(rec.get("condition") or "").strip()
    name = str(rec.get("venue_name") or "")
    indoor = as_bool(rec.get("indoor"))
    if indoor is None and "dome" in name.lower():
        indoor = True
    dome = bool(indoor)
    wind = num_or_none(rec.get("wind_mph_espn"))
    temp = num_or_none(rec.get("temp_f_espn"))
    precip = num_or_none(rec.get("precip_mm_espn"))
    called = False
    used_om = False
    condition_l = condition.lower()
    if dome:
        source = "dome"
        wind = temp = precip = None
    elif _espn_usable(wind, precip, condition_l):
        source = "espn"
    else:
        coords = _coords(rec)
        fetcher = open_meteo or open_meteo_hour
        om = {"temp_f": None, "wind_mph": None, "precip_mm": None}
        if coords is not None and rec.get("kickoff"):
            called = True
            om = fetcher(coords[0], coords[1], str(rec.get("kickoff")))
        if wind is None and om.get("wind_mph") is not None:
            wind = om.get("wind_mph")
            used_om = True
        if temp is None and om.get("temp_f") is not None:
            temp = om.get("temp_f")
            used_om = True
        if precip is None and om.get("precip_mm") is not None:
            precip = om.get("precip_mm")
            used_om = True
        used_espn = any(v is not None for v in (
            num_or_none(rec.get("wind_mph_espn")),
            num_or_none(rec.get("temp_f_espn")),
            num_or_none(rec.get("precip_mm_espn")),
        )) or bool(condition)
        if used_om and used_espn:
            source = "espn+open_meteo"
        elif used_om:
            source = "open_meteo"
        elif used_espn:
            source = "espn"
        else:
            source = "none"
    if wind is not None:
        wind = round(float(wind), 1)
    if temp is not None:
        temp = round(float(temp), 1)
    if precip is not None:
        precip = round(float(precip), 2)
    rec["indoor"] = dome
    rec["dome"] = dome
    rec["wind_mph"] = wind
    rec["temp_f"] = temp
    rec["precip_mm"] = precip
    rec["condition"] = condition
    rec["weather_flag"] = weather_flag(
        indoor=dome,
        wind_mph=None if dome else wind,
        precip_mm=None if dome else precip,
        condition="" if dome else condition,
    )
    rec["source"] = source
    rec["called_open_meteo"] = called
    return rec


def _norm_abbr(sport: str, abbr: object) -> str:
    family = sport_family(sport)
    if family == "NFL":
        from utils.nfl_espn_context import canon_nfl_abbr

        return canon_nfl_abbr(abbr)
    from utils.cfb_playoff_metadata import norm_cfb_team_abbr

    raw = str(abbr or "").strip().upper()
    if not raw or raw in {"NAN", "NONE"}:
        return ""
    return norm_cfb_team_abbr(raw) or raw


def team_keys(sport: str, abbr: object) -> set[str]:
    family = sport_family(sport)
    if family == "NFL":
        key = _norm_abbr(sport, abbr)
        return {key} if key else set()
    from utils.cfb_playoff_metadata import cfb_abbr_lookup_keys

    keys = {k.strip().upper() for k in cfb_abbr_lookup_keys(abbr) if str(k).strip()}
    norm = _norm_abbr(sport, abbr)
    if norm:
        keys.add(norm)
    raw = str(abbr or "").strip().upper()
    if raw and raw not in {"NAN", "NONE"}:
        keys.add(raw)
    return keys


def parse_scoreboard_events(payload: dict, *, sport: str) -> list[dict[str, Any]]:
    """ESPN scoreboard events to home/away/venue/weather rows."""
    family = sport_family(sport)
    out: list[dict[str, Any]] = []
    for ev in payload.get("events") or []:
        if not isinstance(ev, dict):
            continue
        comps = ev.get("competitions") or []
        if not comps or not isinstance(comps[0], dict):
            continue
        comp = comps[0]
        home = away = ""
        for c in comp.get("competitors") or []:
            if not isinstance(c, dict):
                continue
            abbr = _norm_abbr(family, (c.get("team") or {}).get("abbreviation"))
            if not abbr:
                continue
            if str(c.get("homeAway") or "").lower() == "home":
                home = abbr
            else:
                away = abbr
        if not home or not away:
            continue
        venue = comp.get("venue") or {}
        if not isinstance(venue, dict):
            venue = {}
        addr = venue.get("address") or {}
        if not isinstance(addr, dict):
            addr = {}
        indoor = as_bool(venue.get("indoor")) if "indoor" in venue else None
        wx = comp.get("weather") or {}
        if not isinstance(wx, dict):
            wx = {}
        wind_raw = wx.get("windSpeed")
        if wind_raw in (None, ""):
            wind_raw = wx.get("wind")
        if wind_raw in (None, ""):
            wind_raw = wx.get("gust")
        out.append(
            {
                "event_id": str(ev.get("id") or comp.get("id") or "").strip(),
                "sport": family,
                "home": home,
                "away": away,
                "kickoff": str(comp.get("date") or ev.get("date") or ""),
                "indoor": indoor,
                "venue_name": str(venue.get("fullName") or venue.get("name") or ""),
                "lat": venue.get("latitude") or addr.get("latitude"),
                "lon": venue.get("longitude") or addr.get("longitude"),
                "condition": str(wx.get("displayValue") or ""),
                "temp_f_espn": num_or_none(wx.get("temperature")),
                "wind_mph_espn": num_or_none(wind_raw),
                "precip_mm_espn": num_or_none(wx.get("precipitation") or wx.get("precip")),
            }
        )
    return out


def fetch_cfb_events(dates: list[str]) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    seen: set[str] = set()
    for day in dates:
        ds = str(day or "").strip()[:10].replace("-", "")
        if len(ds) != 8 or ds in seen:
            continue
        seen.add(ds)
        try:
            payload = _get_json(CFB_SCOREBOARD, params={"dates": ds, "limit": "1000"})
        except Exception as exc:
            print(f"[CFB weather] scoreboard {ds} failed: {exc}")
            continue
        events.extend(parse_scoreboard_events(payload, sport="CFB"))
    return events


def freeze_row(event: dict[str, Any], *, sport: str, frozen_at: str) -> dict[str, Any]:
    family = sport_family(sport)
    kick = str(event.get("kickoff") or "")
    eid = str(event.get("event_id") or "").strip()
    if not eid:
        eid = f"{family}|{et_date(kick)}|{event.get('away')}|{event.get('home')}"
    return {
        "event_id": eid,
        "sport": family,
        "game_date": et_date(kick),
        "kickoff": kick,
        "home": event.get("home") or "",
        "away": event.get("away") or "",
        "venue_name": event.get("venue_name") or "",
        "dome": bool(event.get("dome")),
        "temp_f": event.get("temp_f"),
        "wind_mph": event.get("wind_mph"),
        "precip_mm": event.get("precip_mm"),
        "condition": event.get("condition") or "",
        "weather_flag": event.get("weather_flag") or "",
        "source": event.get("source") or "",
        "frozen": True,
        "frozen_at": frozen_at,
    }


def load_freeze(path: Path) -> dict[str, dict[str, Any]]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}
    events = payload.get("events") if isinstance(payload, dict) else None
    if not isinstance(events, dict):
        return {}
    out: dict[str, dict[str, Any]] = {}
    for key, row in events.items():
        if isinstance(row, dict) and row.get("frozen"):
            out[str(row.get("event_id") or key)] = row
    return out


def save_freeze(path: Path, events: dict[str, dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    body = {
        "events": {k: events[k] for k in sorted(events)},
    }
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(body, indent=2), encoding="utf-8")
    tmp.replace(path)


def _apply(event: dict[str, Any], row: dict[str, Any]) -> dict[str, Any]:
    rec = dict(event)
    rec["event_id"] = row.get("event_id") or rec.get("event_id")
    rec["wind_mph"] = row.get("wind_mph")
    rec["temp_f"] = row.get("temp_f")
    rec["precip_mm"] = row.get("precip_mm")
    rec["weather_flag"] = row.get("weather_flag")
    rec["dome"] = bool(row.get("dome"))
    rec["indoor"] = bool(row.get("dome"))
    rec["source"] = row.get("source") or rec.get("source")
    rec["venue_name"] = row.get("venue_name") or rec.get("venue_name")
    rec["frozen"] = True
    return rec


def _mark_unproven(event: dict[str, Any]) -> dict[str, Any]:
    rec = dict(event)
    rec["wind_mph"] = None
    rec["temp_f"] = None
    rec["precip_mm"] = None
    rec["weather_flag"] = "unproven"
    rec["source"] = "no_pre_tip_freeze"
    rec["frozen"] = False
    return rec


def lock_events(
    events: list[dict[str, Any]],
    *,
    sport: str,
    path: Path | None = None,
    now: datetime | None = None,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Keep the first pre-tip reading. Do not create rows after kickoff."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    dest = path or freeze_path(sport)
    store = load_freeze(dest)
    stamped: list[dict[str, Any]] = []
    counts = {"frozen": 0, "updated": 0, "kept": 0, "skipped_after_tip": 0, "skipped_unknown": 0}
    stamp = now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for ev in events:
        row = freeze_row(ev, sport=sport, frozen_at=stamp)
        eid = row["event_id"]
        existing = store.get(eid)
        pre_tip = before_kickoff(row.get("kickoff"), now)
        flag = str(row.get("weather_flag") or "")
        # Last pre-tip reading wins. After kickoff the stored row stays.
        if pre_tip and flag in FREEZE_FLAGS:
            if existing and existing.get("frozen"):
                counts["updated"] = counts.get("updated", 0) + 1
            else:
                counts["frozen"] += 1
            store[eid] = row
            stamped.append(_apply(ev, row))
            continue
        if existing and existing.get("frozen"):
            counts["kept"] += 1
            stamped.append(_apply(ev, existing))
            continue
        if not pre_tip:
            counts["skipped_after_tip"] += 1
            stamped.append(_mark_unproven(ev))
            continue
        counts["skipped_unknown"] += 1
        rec = dict(ev)
        rec["frozen"] = False
        stamped.append(rec)
    save_freeze(dest, store)
    return stamped, counts


def _index(events: dict[str, dict[str, Any]], sport: str) -> dict[tuple[str, str], dict[str, Any] | None]:
    family = sport_family(sport)
    index: dict[tuple[str, str], dict[str, Any] | None] = {}
    for row in events.values():
        if sport_family(row.get("sport")) != family or not row.get("frozen"):
            continue
        day = str(row.get("game_date") or "")[:10]
        if len(day) != 10:
            continue
        for side in (row.get("home"), row.get("away")):
            for key in team_keys(family, side):
                slot = (day, key)
                prev = index.get(slot, "MISSING")
                if prev == "MISSING":
                    index[slot] = row
                elif prev is None or str(prev.get("event_id")) != str(row.get("event_id")):
                    index[slot] = None
    return index


def _unique(rows: list[dict[str, Any] | None]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        if not row:
            continue
        eid = str(row.get("event_id") or "")
        if not eid or eid in seen:
            continue
        seen.add(eid)
        out.append(row)
    return out


def lookup_event(
    events: dict[str, dict[str, Any]],
    *,
    sport: str,
    team: object,
    when: object,
    window_days: int = 0,
    index: dict[tuple[str, str], dict[str, Any] | None] | None = None,
) -> dict[str, Any] | None:
    if index is None:
        index = _index(events, sport)
    keys = team_keys(sport, team)
    day = et_date(when)
    if not keys or len(day) != 10:
        return None
    exact = _unique([index.get((day, key)) for key in keys])
    if len(exact) == 1:
        return exact[0]
    if window_days <= 0:
        return None
    start = datetime.fromisoformat(day).date()
    found: list[dict[str, Any] | None] = []
    for offset in range(0, window_days + 1):
        probe = (start + timedelta(days=offset)).isoformat()
        for key in keys:
            found.append(index.get((probe, key)))
    uniq = _unique(found)
    if len(uniq) == 1:
        return uniq[0]
    return None


def _blank_weather() -> dict[str, Any]:
    return {
        "weather_flag": "unknown",
        "wind_mph": None,
        "temp_f": None,
        "precip_mm": None,
        "dome": None,
        "weather_event_id": "",
        "weather_source": "",
    }


def _from_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "weather_flag": row.get("weather_flag") or "unknown",
        "wind_mph": row.get("wind_mph"),
        "temp_f": row.get("temp_f"),
        "precip_mm": row.get("precip_mm"),
        "dome": bool(row.get("dome")),
        "weather_event_id": row.get("event_id") or "",
        "weather_source": row.get("source") or "",
    }


def attach_frozen_weather(
    df: pd.DataFrame,
    *,
    sport: str,
    now: datetime | None = None,
    slate_date: str = "",
    path: Path | None = None,
    window_days: int = 0,
) -> pd.DataFrame:
    """Stamp freeze rows onto a board. Past games with no freeze stay unproven."""
    if df is None or df.empty:
        return df
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    store = load_freeze(path or freeze_path(sport))
    index = _index(store, sport)
    team_cols = [c for c in ("team", "team_abbr", "Team") if c in df.columns]
    start_cols = [c for c in ("start_time", "Game Time", "game_time") if c in df.columns]
    flags: list[Any] = []
    winds: list[Any] = []
    temps: list[Any] = []
    precips: list[Any] = []
    domes: list[Any] = []
    eids: list[Any] = []
    sources: list[Any] = []
    for i in range(len(df)):
        row = df.iloc[i]
        team = ""
        for col in team_cols:
            text = str(row[col] or "").strip()
            if text and text.lower() not in {"nan", "none"}:
                team = row[col]
                break
        start = slate_date
        for col in start_cols:
            text = str(row[col] or "").strip()
            if text and text.lower() not in {"nan", "none"}:
                start = row[col]
                break
        hit = lookup_event(store, sport=sport, team=team, when=start, window_days=0, index=index)
        if hit is None and window_days and slate_date:
            hit = lookup_event(
                store, sport=sport, team=team, when=slate_date, window_days=window_days, index=index
            )
        if hit is not None:
            filled = _from_row(hit)
        else:
            filled = _blank_weather()
            text = str(start or "")
            kick = parse_kickoff(start) if ("T" in text or ":" in text) else None
            if kick is not None and now >= kick:
                filled["weather_flag"] = "unproven"
        flags.append(filled["weather_flag"])
        winds.append(filled["wind_mph"])
        temps.append(filled["temp_f"])
        precips.append(filled["precip_mm"])
        domes.append(filled["dome"])
        eids.append(filled["weather_event_id"])
        sources.append(filled["weather_source"])
    out = df.copy()
    out["weather_flag"] = flags
    out["wind_mph"] = winds
    out["temp_f"] = temps
    out["precip_mm"] = precips
    out["dome"] = domes
    out["weather_event_id"] = eids
    out["weather_source"] = sources
    return out


def slate_dates(df: pd.DataFrame, date_arg: str = "") -> list[str]:
    found: list[str] = []
    seen: set[str] = set()
    if str(date_arg or "").strip()[:10]:
        day = str(date_arg).strip()[:10]
        seen.add(day)
        found.append(day)
    if df is not None and not df.empty:
        for col in ("start_time", "Game Time", "game_time"):
            if col not in df.columns:
                continue
            for raw in df[col].tolist():
                day = et_date(raw)
                if len(day) == 10 and day not in seen:
                    seen.add(day)
                    found.append(day)
    return found
