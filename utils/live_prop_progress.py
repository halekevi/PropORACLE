"""Live in-game progress for Manual-slip / ticket legs (NBA full-game first cut).

Polls ESPN scoreboard + boxscore summaries and maps current counting stats
onto PrizePicks-style prop lines. Period boards (NBA1H/1Q) are unsupported here.
"""
from __future__ import annotations

import re
import time
import unicodedata
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

import requests

ET = ZoneInfo("America/New_York")
HEADERS = {
    # Browser-like UA — bare bot strings often get ESPN 403 from cloud IPs.
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json,text/plain,*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.espn.com/",
    "Origin": "https://www.espn.com",
}
SCOREBOARD_URL = (
    "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard"
    "?dates={date}&limit=100"
)
SUMMARY_URL = (
    "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/summary"
    "?event={event_id}"
)

# Short TTL — Manual slip polls ~45s; keep pressure off ESPN.
_CACHE_TTL_SEC = 25.0
_scoreboard_cache: dict[str, Any] = {"key": "", "expires": 0.0, "events": []}
_summary_cache: dict[str, dict[str, Any]] = {}

_NBA_SPORTS = frozenset({"NBA", "NBAP"})

_PROP_ALIASES: dict[str, str] = {
    "points": "PTS",
    "pts": "PTS",
    "rebounds": "REB",
    "reb": "REB",
    "treb": "REB",
    "assists": "AST",
    "ast": "AST",
    "steals": "STL",
    "stl": "STL",
    "blocks": "BLK",
    "blk": "BLK",
    "turnovers": "TO",
    "to": "TO",
    "tov": "TO",
    "3-pt made": "3PM",
    "3pt made": "3PM",
    "three pointers made": "3PM",
    "threes": "3PM",
    "fg made": "FGM",
    "field goals made": "FGM",
    "pts+rebs+asts": "PRA",
    "pts+reb+ast": "PRA",
    "pts-rebs-asts": "PRA",
    "pra": "PRA",
    "pts+rebs": "PR",
    "pts+reb": "PR",
    "pts-rebs": "PR",
    "pts+asts": "PA",
    "pts+ast": "PA",
    "rebs+asts": "RA",
    "reb+ast": "RA",
    "blks+stls": "BS",
    "blocks+steals": "BS",
    "fantasy score": "FS",
    "fantasy": "FS",
}


def _norm_name(raw: object) -> str:
    s = unicodedata.normalize("NFKD", str(raw or ""))
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = s.lower().replace(".", " ")
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def _norm_prop_key(raw: object) -> str:
    s = str(raw or "").strip().lower()
    s = s.replace("–", "-").replace("—", "-")
    s = re.sub(r"\s+", " ", s)
    return s


def prop_to_stat_key(prop: object) -> str | None:
    key = _norm_prop_key(prop)
    if not key:
        return None
    if key in _PROP_ALIASES:
        return _PROP_ALIASES[key]
    compact = key.replace(" ", "").replace("-", "+")
    for alias, canon in _PROP_ALIASES.items():
        if alias.replace(" ", "").replace("-", "+") == compact:
            return canon
    return None


def _eastern_today() -> str:
    return datetime.now(ET).strftime("%Y-%m-%d")


def _parse_made_att(raw: object) -> tuple[float | None, float | None]:
    text = str(raw or "").strip()
    if "-" not in text:
        return None, None
    left, right = text.split("-", 1)
    try:
        return float(left), float(right)
    except (TypeError, ValueError):
        return None, None


def _fantasy_score(
    pts: float | None,
    reb: float | None,
    ast: float | None,
    stl: float | None,
    blk: float | None,
    tov: float | None,
) -> float | None:
    vals = [pts, reb, ast, stl, blk, tov]
    if any(v is None for v in vals):
        return None
    # PrizePicks-style: PTS+REB*1.2+AST*1.5+STL*3+BLK*3-TO
    return float(pts) + float(reb) * 1.2 + float(ast) * 1.5 + float(stl) * 3.0 + float(blk) * 3.0 - float(tov)


def _athlete_stats(labels: list, stats_raw: list) -> dict[str, float]:
    raw_map: dict[str, Any] = {}
    sm: dict[str, float] = {}
    for label, val in zip(labels, stats_raw):
        raw_map[str(label)] = val
        try:
            sm[str(label)] = float(val)
        except (TypeError, ValueError):
            pass
    for src_keys, made_key, att_key in (
        (["FG", "FGM-A", "FGMA"], "FGM", "FGA"),
        (["3PT", "3FG", "3PTM-A"], "3PM", "3PA"),
        (["FT", "FTM-A"], "FTM", "FTA"),
    ):
        for k in src_keys:
            m, a = _parse_made_att(raw_map.get(k))
            if m is not None:
                sm[made_key] = m
                sm[att_key] = a
                break
    alias_map = {
        "PTS": ["PTS"],
        "REB": ["REB", "TREB"],
        "AST": ["AST"],
        "BLK": ["BLK"],
        "STL": ["STL"],
        "TO": ["TO", "TOV"],
        "FGM": ["FGM"],
        "3PM": ["3PM", "FG3M"],
        "MIN": ["MIN"],
    }
    out: dict[str, float] = {}
    for canon, aliases in alias_map.items():
        for alias in aliases:
            if alias in sm:
                out[canon] = sm[alias]
                break
    pts, reb, ast = out.get("PTS"), out.get("REB"), out.get("AST")
    stl, blk, tov = out.get("STL"), out.get("BLK"), out.get("TO")
    if pts is not None and reb is not None and ast is not None:
        out["PRA"] = pts + reb + ast
        out["PR"] = pts + reb
        out["PA"] = pts + ast
        out["RA"] = reb + ast
    if blk is not None and stl is not None:
        out["BS"] = blk + stl
    fs = _fantasy_score(pts, reb, ast, stl, blk, tov)
    if fs is not None:
        out["FS"] = round(fs, 2)
    return out


def _fetch_json(url: str, *, timeout: float = 12.0) -> dict:
    r = requests.get(url, headers=HEADERS, timeout=timeout)
    r.raise_for_status()
    body = r.json()
    return body if isinstance(body, dict) else {}


def _load_scoreboard(date_ymd: str) -> list[dict]:
    now = time.time()
    if (
        _scoreboard_cache.get("key") == date_ymd
        and float(_scoreboard_cache.get("expires") or 0) > now
    ):
        return list(_scoreboard_cache.get("events") or [])
    payload = _fetch_json(SCOREBOARD_URL.format(date=date_ymd.replace("-", "")))
    events = [e for e in (payload.get("events") or []) if isinstance(e, dict)]
    _scoreboard_cache["key"] = date_ymd
    _scoreboard_cache["expires"] = now + _CACHE_TTL_SEC
    _scoreboard_cache["events"] = events
    return events


def _load_summary(event_id: str) -> dict:
    eid = str(event_id or "").strip()
    now = time.time()
    hit = _summary_cache.get(eid)
    if hit and float(hit.get("expires") or 0) > now:
        return dict(hit.get("payload") or {})
    payload = _fetch_json(SUMMARY_URL.format(event_id=eid))
    _summary_cache[eid] = {"expires": now + _CACHE_TTL_SEC, "payload": payload}
    # Cap cache size.
    if len(_summary_cache) > 40:
        oldest = sorted(_summary_cache.items(), key=lambda kv: kv[1].get("expires", 0))[:10]
        for k, _ in oldest:
            _summary_cache.pop(k, None)
    return payload


def _event_clock(event: dict) -> dict[str, Any]:
    status = (event.get("status") or {}).get("type") or {}
    state = str(status.get("state") or "").lower()  # pre / in / post
    detail = str(status.get("detail") or status.get("shortDetail") or "").strip()
    competitions = event.get("competitions") or []
    comp = competitions[0] if competitions else {}
    clock = ""
    period = None
    try:
        st = comp.get("status") or event.get("status") or {}
        clock = str((st.get("displayClock") or "")).strip()
        period = st.get("period")
        if not detail:
            detail = str(((st.get("type") or {}).get("shortDetail") or "")).strip()
    except Exception:
        pass
    return {
        "state": state or "unknown",
        "detail": detail,
        "clock": clock,
        "period": period,
        "event_id": str(event.get("id") or ""),
        "name": str(event.get("name") or event.get("shortName") or ""),
    }


def _players_from_summary(summary: dict) -> dict[str, dict[str, Any]]:
    """Map normalized player name -> {name, team, stats}."""
    out: dict[str, dict[str, Any]] = {}
    box = summary.get("boxscore") or {}
    for bteam in box.get("players") or []:
        if not isinstance(bteam, dict):
            continue
        team = str(((bteam.get("team") or {}).get("abbreviation") or "")).upper()
        for sg in bteam.get("statistics") or []:
            if not isinstance(sg, dict):
                continue
            labels = list(sg.get("labels") or [])
            for ath in sg.get("athletes") or []:
                if not isinstance(ath, dict):
                    continue
                athlete = ath.get("athlete") or {}
                name = str(athlete.get("displayName") or athlete.get("fullName") or "").strip()
                if not name:
                    continue
                stats_raw = list(ath.get("stats") or [])
                if not stats_raw or all(s in ("--", "", None) for s in stats_raw):
                    continue
                stats = _athlete_stats(labels, stats_raw)
                if not stats:
                    continue
                key = _norm_name(name)
                out[key] = {"name": name, "team": team, "stats": stats}
    by_last: dict[str, list[dict[str, Any]]] = {}
    for k, row in out.items():
        parts = k.split()
        if len(parts) >= 2:
            by_last.setdefault(parts[-1], []).append(row)
    for last, rows in by_last.items():
        if len(rows) == 1:
            out[f"__last__:{last}"] = {**rows[0], "ambiguous": False}
        else:
            out[f"__last__:{last}"] = {"ambiguous": True, "candidates": len(rows)}
    return out


def _match_player(players: dict[str, dict[str, Any]], player: str) -> dict[str, Any] | None:
    key = _norm_name(player)
    if not key:
        return None
    if key in players and not str(key).startswith("__last__:"):
        return players[key]
    # "First Last" vs "F. Last"
    parts = key.split()
    if len(parts) >= 2:
        last = parts[-1]
        first = parts[0]
        for k, row in players.items():
            if k.startswith("__last__:"):
                continue
            kp = k.split()
            if len(kp) >= 2 and kp[-1] == last and kp[0][:1] == first[:1]:
                return row
        last_row = players.get(f"__last__:{last}")
        if last_row and not last_row.get("ambiguous"):
            return last_row
    return None


def _status_for_leg(
    *,
    current: float | None,
    line: float | None,
    direction: str,
    game_state: str,
) -> str:
    if current is None or line is None:
        return "unknown"
    d = direction.upper()
    if d == "OVER":
        if current > line:
            return "hit" if game_state == "post" else "cleared"
        if game_state == "post":
            return "miss"
        gap = line - current
        return "close" if gap <= 2.0 else "behind"
    if d == "UNDER":
        if game_state == "post":
            return "hit" if current < line else "miss"
        if current >= line:
            return "busted"
        gap = line - current
        return "safe" if gap >= 2.0 else "tight"
    return "unknown"


def progress_for_legs(
    legs: list[dict[str, Any]],
    *,
    date_ymd: str | None = None,
) -> dict[str, Any]:
    """Return live progress rows aligned to input legs (same order/index)."""
    date_s = (date_ymd or _eastern_today())[:10]
    results: list[dict[str, Any]] = []
    nba_idxs: list[int] = []
    for i, leg in enumerate(legs or []):
        sport = str((leg or {}).get("sport") or "").strip().upper()
        player = str((leg or {}).get("player") or "").strip()
        prop = str((leg or {}).get("prop_type") or (leg or {}).get("prop") or "").strip()
        direction = str((leg or {}).get("direction") or (leg or {}).get("dir") or "").strip().upper()
        if direction == "LOWER":
            direction = "UNDER"
        try:
            line = float((leg or {}).get("line"))
        except (TypeError, ValueError):
            line = None
        base = {
            "index": i,
            "sport": sport,
            "player": player,
            "prop_type": prop,
            "direction": direction,
            "line": line,
            "supported": False,
            "status": "unsupported",
            "current": None,
            "stat_key": None,
            "game": None,
            "note": "",
        }
        non_nba = sport and sport not in _NBA_SPORTS and not sport.startswith("NBA")
        if non_nba or (sport.startswith("NBA1") if sport else False):
            base["note"] = "Live progress is NBA full-game only for now"
            results.append(base)
            continue
        if not player or direction not in {"OVER", "UNDER"} or line is None:
            base["note"] = "Need player, OVER/UNDER, and line"
            results.append(base)
            continue
        stat_key = prop_to_stat_key(prop)
        if not stat_key:
            base["note"] = f"Prop not mapped for live track: {prop or '?'}"
            results.append(base)
            continue
        base["supported"] = True
        base["stat_key"] = stat_key
        base["status"] = "pending"
        results.append(base)
        nba_idxs.append(i)

    if not nba_idxs:
        return {"date": date_s, "updated_at": datetime.now(ET).isoformat(), "legs": results}

    # Try requested slate date, then ET today / yesterday (day-ahead slate vs tip night).
    from datetime import timedelta

    today = _eastern_today()
    yday = (datetime.now(ET).date() - timedelta(days=1)).strftime("%Y-%m-%d")
    date_tries: list[str] = []
    for d in (date_s, today, yday):
        if d and d not in date_tries:
            date_tries.append(d)

    events: list[dict] = []
    feed_error = ""
    used_date = date_s
    for d in date_tries:
        try:
            events = _load_scoreboard(d)
            used_date = d
            feed_error = ""
            if events:
                break
        except Exception as exc:
            feed_error = str(exc)
            events = []

    if feed_error and not events:
        # Soft fail — never spam Manual slip / block logging. Live track is optional.
        for i in nba_idxs:
            results[i]["status"] = "offline"
            results[i]["note"] = ""
        return {
            "date": used_date,
            "updated_at": datetime.now(ET).isoformat(),
            "feed_error": feed_error,
            "legs": results,
        }

    # Build per-event player maps lazily.
    event_players: dict[str, dict[str, dict[str, Any]]] = {}
    event_meta: dict[str, dict[str, Any]] = {}
    for ev in events:
        meta = _event_clock(ev)
        eid = meta.get("event_id") or ""
        if not eid:
            continue
        event_meta[eid] = meta
        state = meta.get("state") or ""
        if state == "pre":
            continue
        try:
            summary = _load_summary(eid)
            event_players[eid] = _players_from_summary(summary)
        except Exception:
            event_players[eid] = {}

    for i in nba_idxs:
        row = results[i]
        player = row["player"]
        matched_eid = None
        matched_player = None
        for eid, players in event_players.items():
            hit = _match_player(players, player)
            if hit:
                matched_eid = eid
                matched_player = hit
                break
        if not matched_player:
            # Still scheduled?
            pre_names = []
            for eid, meta in event_meta.items():
                if meta.get("state") == "pre":
                    pre_names.append(meta.get("name") or eid)
            row["status"] = "not_started" if pre_names else "not_found"
            row["note"] = "Game not started or player not in a live/final box yet"
            continue
        meta = event_meta.get(matched_eid or "", {})
        stats = matched_player.get("stats") or {}
        current = stats.get(row["stat_key"])
        try:
            current_f = float(current) if current is not None else None
        except (TypeError, ValueError):
            current_f = None
        row["current"] = current_f
        row["game"] = {
            "event_id": matched_eid,
            "name": meta.get("name"),
            "state": meta.get("state"),
            "detail": meta.get("detail"),
            "clock": meta.get("clock"),
            "period": meta.get("period"),
            "team": matched_player.get("team"),
        }
        row["status"] = _status_for_leg(
            current=current_f,
            line=row.get("line"),
            direction=str(row.get("direction") or ""),
            game_state=str(meta.get("state") or ""),
        )
        if current_f is None:
            row["note"] = "Box row found but stat empty"
        else:
            row["note"] = ""

    return {"date": date_s, "updated_at": datetime.now(ET).isoformat(), "legs": results}
