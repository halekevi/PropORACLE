#!/usr/bin/env python3
"""
NFL step1 — PrizePicks fetch for game (9), preseason NFLP (44), and NFLSZN (163).

Writes: Sports/NFL/data/step1_pp_nfl_{YYYY-MM-DD}.csv
Season-long rows skip the same-day game-date filter. Use --no-season / --no-preseason
to drop boards. --include-halves adds NFL1H/2H/1Q/4Q when those boards are live.

Usage:
  py Sports/NFL/scripts/step1_fetch_prizepicks_nfl.py --date today
  py Sports/NFL/scripts/step1_fetch_prizepicks_nfl.py --date 2026-09-07 --replace
"""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Tuple
from zoneinfo import ZoneInfo

import pandas as pd
import requests

_CURL_IMPERSONATE = (os.environ.get("PROPORACLE_CURL_IMPERSONATE") or "chrome131").strip()
try:
    from curl_cffi.requests import Session as _CurlCffiSession

    _CURL_CFFI_AVAILABLE = True
except ImportError:
    _CurlCffiSession = None  # type: ignore[misc, assignment]
    _CURL_CFFI_AVAILABLE = False

_HTTP_BACKEND_LOGGED = False

_SCRIPT_DIR = Path(__file__).resolve().parent
_NFL_ROOT = _SCRIPT_DIR.parent
_REPO_ROOT = _SCRIPT_DIR.resolve().parents[2]
_NFL_DATA_DIR = _NFL_ROOT / "data"
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
if str(_NFL_ROOT) not in sys.path:
    sys.path.insert(0, str(_NFL_ROOT))

from utils.step1_slate_date_filter import apply_game_date_filter, no_props_log_line
from utils.pp_fetch_stamp import extract_pp_updated_at, now_et_iso, stamp_fetched_at
from scripts.line_history_archive import try_archive_lines
from prizepicks_league_ids import (
    DEFAULT_NFL_BOARDS,
    NFL as NFL_LEAGUE_ID,
    PERIOD_BOARDS,
    SEASON_BOARD_IDS,
)

LEAGUE_ID = NFL_LEAGUE_ID
DEFAULT_TZ = "America/New_York"
BOARD_SIZE_MIN = 5

OUTPUT_COLS = [
    "projection_id",
    "player_id",
    "player_name",
    "team",
    "opp_team",
    "prop_type",
    "line",
    "line_score",
    "standard_line",
    "pick_type",
    "start_time",
    "game_date",
    "game_id",
    "position",
    "league",
    "league_id",
    "fetch_date",
    "fetched_at",
    "pp_updated_at",
]

PICKTYPE_MAP = {"standard": "Standard", "goblin": "Goblin", "demon": "Demon"}


def norm_nfl_pick_type(raw: object) -> str:
    """PrizePicks odds_type -> Standard / Goblin / Demon. Blank defaults to Standard."""
    key = str(raw or "standard").strip().lower()
    if "gob" in key:
        return "Goblin"
    if "dem" in key:
        return "Demon"
    return PICKTYPE_MAP.get(key, "Standard")

# Explicit PP display names → snake_case (unmapped → lowercased + underscored)
NFL_PROP_TYPE_MAP: Dict[str, str] = {
    "passing yards": "passing_yards",
    "pass yards": "passing_yards",
    "rushing yards": "rushing_yards",
    "rush yards": "rushing_yards",
    "receiving yards": "receiving_yards",
    "rec yards": "receiving_yards",
    "receptions": "receptions",
    "rec": "receptions",
    "touchdowns": "touchdowns",
    "tds": "touchdowns",
    "pass attempts": "pass_attempts",
    "passing attempts": "pass_attempts",
    "pass completions": "pass_completions",
    "completions": "pass_completions",
    "interceptions thrown": "interceptions_thrown",
    "interceptions": "interceptions_thrown",
    "sacks": "sacks",
    "passing tds": "passing_tds",
    "pass tds": "passing_tds",
    "rushing tds": "rushing_tds",
    "receiving tds": "receiving_tds",
    "kicking points": "kicking_points",
    "fantasy score": "fantasy_score",
    "tackles assists": "tackles_assists",
    "tackles + assists": "tackles_assists",
}

BASE_URL = "https://api.prizepicks.com/projections"
PARTNER_URL = "https://partner-api.prizepicks.com/projections"
DEFAULT_SESSION_JITTER: Tuple[float, float] = (5.0, 12.0)
DEFAULT_INTER_PAGE_DELAY: Tuple[float, float] = (6.0, 14.0)
DEFAULT_WAVE_GAP: Tuple[float, float] = (12.0, 28.0)

_BROWSER_PROFILES: List[Dict[str, str]] = [
    {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0.0.0 Safari/537.36"
        ),
        "Sec-Ch-Ua": '"Google Chrome";v="120", "Chromium";v="120", "Not_A Brand";v="24"',
        "Sec-Ch-Ua-Mobile": "?0",
        "Sec-Ch-Ua-Platform": '"Windows"',
    },
    {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        "Sec-Ch-Ua": '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
        "Sec-Ch-Ua-Mobile": "?0",
        "Sec-Ch-Ua-Platform": '"Windows"',
    },
]


def _new_http_session() -> Any:
    if _CURL_CFFI_AVAILABLE and _CurlCffiSession is not None:
        return _CurlCffiSession(impersonate=_CURL_IMPERSONATE)
    return requests.Session()


def _log_http_backend_once() -> None:
    global _HTTP_BACKEND_LOGGED
    if _HTTP_BACKEND_LOGGED:
        return
    _HTTP_BACKEND_LOGGED = True
    if _CURL_CFFI_AVAILABLE:
        print(f"  [NFL PP] HTTP: curl_cffi impersonate={_CURL_IMPERSONATE!r}")
    else:
        print("  [NFL PP] HTTP: requests (pip install curl-cffi recommended)")


def _ensure_utf8_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconf = getattr(stream, "reconfigure", None)
        if callable(reconf):
            try:
                reconf(encoding="utf-8", errors="replace")
            except Exception:
                pass


def _default_et_date_str() -> str:
    return datetime.now(ZoneInfo(DEFAULT_TZ)).date().isoformat()


def _resolve_date_arg(raw: str) -> str:
    s = str(raw or "").strip()
    if not s or s.lower() == "today":
        return _default_et_date_str()
    return s


def _default_output_path(fetch_date: str) -> Path:
    return _NFL_DATA_DIR / f"step1_pp_nfl_{fetch_date}.csv"


def norm_nfl_prop_type(raw: str) -> str:
    key = re.sub(r"\s+", " ", str(raw or "").strip().lower())
    if key in NFL_PROP_TYPE_MAP:
        return NFL_PROP_TYPE_MAP[key]
    s = re.sub(r"[^a-z0-9]+", "_", key)
    return re.sub(r"_+", "_", s).strip("_")


def _tls_chrome_major_from_impersonate() -> int | None:
    m = re.search(r"(?i)chrome[_-]?(\d+)", _CURL_IMPERSONATE)
    if not m:
        return None
    try:
        return int(m.group(1))
    except ValueError:
        return None


def _profiles_for_current_transport() -> List[Dict[str, str]]:
    if not _CURL_CFFI_AVAILABLE:
        return list(_BROWSER_PROFILES)
    major = _tls_chrome_major_from_impersonate()
    if major is None:
        return list(_BROWSER_PROFILES)
    needle = f"Chrome/{major}."
    matched = [p for p in _BROWSER_PROFILES if needle in p.get("User-Agent", "")]
    return matched or list(_BROWSER_PROFILES)


def _browser_headers_from_profile(profile: Dict[str, str]) -> Dict[str, str]:
    return {
        **profile,
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Referer": "https://app.prizepicks.com/",
        "Origin": "https://app.prizepicks.com",
        "Connection": "keep-alive",
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-site",
        "Priority": "u=1, i",
    }


def _random_browser_headers() -> Dict[str, str]:
    return _browser_headers_from_profile(random.choice(_profiles_for_current_transport()))


def _rotate_session_headers(session: Any) -> None:
    session.headers.clear()
    session.headers.update(_random_browser_headers())


def _make_session(session_jitter: Tuple[float, float] | None = None) -> Any:
    _log_http_backend_once()
    s = _new_http_session()
    _rotate_session_headers(s)
    lo, hi = session_jitter if session_jitter is not None else DEFAULT_SESSION_JITTER
    time.sleep(random.uniform(lo, hi))
    return s


def _api_get(
    session: Any,
    url: str,
    params: dict,
    retries: int = 5,
    timeout: Tuple[float, float] = (10.0, 30.0),
) -> dict:
    import urllib.parse

    full_url = f"{url}?{urllib.parse.urlencode(params)}" if params else url
    last_exc = None
    consecutive_403 = 0
    try:
        from utils.prizepicks_cdp import assert_prizepicks_fetch_allowed

        assert_prizepicks_fetch_allowed()
    except Exception as _gate_exc:
        name = type(_gate_exc).__name__
        if name in {"PrizePicksFetchBlocked", "RuntimeError"} or "cooldown" in str(_gate_exc).lower() or "refresh.lock" in str(_gate_exc).lower():
            raise RuntimeError(f"HTTP_403_COOLDOWN_ACTIVE: {_gate_exc}") from _gate_exc
        raise RuntimeError(f"HTTP_403_COOLDOWN_ACTIVE: fetch gate failed ({_gate_exc})") from _gate_exc
    for attempt in range(1, retries + 1):
        try:
            if attempt > 1:
                time.sleep(random.uniform(2.5, 6.5) + min(5.0, attempt * 0.45))
            r = session.get(full_url, timeout=timeout)
            if r.status_code == 429:
                wait = random.uniform(60.0, 120.0)
                print(f"  [429] Rate limited — waiting {wait:.0f}s ({attempt}/{retries})")
                time.sleep(wait)
                continue
            if r.status_code == 403:
                consecutive_403 += 1
                try:
                    session.cookies.clear()
                except Exception:
                    pass
                if consecutive_403 >= 2:
                    _rotate_session_headers(session)
                wait = random.uniform(10.0 + attempt * 3.0, 26.0 + attempt * 4.0)
                print(f"  [403] Backing off {wait:.1f}s ({attempt}/{retries})")
                time.sleep(wait)
                continue
            if r.status_code >= 500:
                wait = min(60.0, (2 ** (attempt - 1)) * 3.0) + random.uniform(1.0, 4.0)
                print(f"  [{r.status_code}] Server error — wait {wait:.1f}s")
                time.sleep(wait)
                continue
            r.raise_for_status()
            return r.json()
        except Exception as e:
            last_exc = e
            time.sleep(min(30.0, (2 ** (attempt - 1)) * 2.0) + random.uniform(1.0, 3.0))
    raise RuntimeError(f"API GET failed after {retries} retries: {url} | last={last_exc}")


def fetch_projections(
    league_id: str,
    per_page: int = 250,
    max_pages: int = 10,
    retries: int = 5,
    *,
    first_page_waves: int = 3,
    include_in_game: bool = True,
) -> Tuple[List[dict], List[dict]]:
    from utils.pp_fetch import fetch_projections as _shared_fetch_projections

    return _shared_fetch_projections(
        str(league_id),
        per_page=per_page,
        max_pages=max_pages,
        include_in_game=include_in_game,
    )
    try:
        print("  Trying partner-api.prizepicks.com ...")
        data, included = _fetch_projections_from(
            PARTNER_URL,
            league_id,
            per_page=per_page,
            max_pages=max_pages,
            retries=max(2, min(retries, 3)),
            first_page_waves=1,
        )
        return data, included
    except Exception as e:
        print(f"  [WARN] partner-api failed ({e}); falling back to api.prizepicks.com")
    return _fetch_projections_from(
        BASE_URL,
        league_id,
        per_page=per_page,
        max_pages=max_pages,
        retries=retries,
        first_page_waves=first_page_waves,
    )


def _fetch_projections_from(
    base_url: str,
    league_id: str,
    per_page: int = 250,
    max_pages: int = 10,
    retries: int = 5,
    *,
    first_page_waves: int = 3,
) -> Tuple[List[dict], List[dict]]:
    all_data: List[dict] = []
    all_included: List[dict] = []
    seen_ids: set = set()
    params = {
        "league_id": league_id,
        "per_page": per_page,
        "single_stat": "true",
        "in_game": "false",
    }
    waves = max(1, int(first_page_waves))
    session: Any | None = None
    payload: dict | None = None
    for wave in range(waves):
        if session is not None:
            try:
                session.close()
            except Exception:
                pass
            session = None
        if wave > 0:
            gap = random.uniform(*DEFAULT_WAVE_GAP)
            print(f"  [session-wave {wave + 1}/{waves}] New session; pausing {gap:.0f}s...")
            time.sleep(gap)
        jitter = DEFAULT_SESSION_JITTER if wave == 0 else (2.0, 6.5)
        session = _make_session(session_jitter=jitter)
        print(f"  Fetching page 1 (league_id={league_id}, wave {wave + 1}/{waves})...")
        try:
            payload = _api_get(session, base_url, params, retries=retries)
            break
        except RuntimeError as e:
            if wave + 1 >= waves:
                raise
            print(f"  [WARN] Page 1 wave failed ({wave + 1}/{waves}): {e}")
    if payload is None or session is None:
        raise RuntimeError("fetch_projections: no payload after first-page waves")
    data = payload.get("data") or []
    included = payload.get("included") or []
    for obj in data:
        oid = str(obj.get("id", ""))
        if oid not in seen_ids:
            all_data.append(obj)
            seen_ids.add(oid)
    all_included.extend(included)
    print(f"    page 1 → {len(data)} projections")
    links = payload.get("links") or {}
    page = 2
    while links.get("next") and page <= max_pages:
        next_url = links["next"]
        print(f"  Fetching page {page}...")
        time.sleep(random.uniform(*DEFAULT_INTER_PAGE_DELAY))
        try:
            payload = _api_get(session, next_url, {}, retries=retries)
            new_data = payload.get("data") or []
            all_included.extend(payload.get("included") or [])
            added = 0
            for obj in new_data:
                oid = str(obj.get("id", ""))
                if oid not in seen_ids:
                    all_data.append(obj)
                    seen_ids.add(oid)
                    added += 1
            print(f"    page {page} → {len(new_data)} ({added} new)")
            links = payload.get("links") or {}
            if not new_data:
                break
        except Exception as e:
            print(f"  [WARN] Page {page} failed: {e}")
            break
        page += 1
    try:
        session.close()
    except Exception:
        pass
    return all_data, all_included


def _safe_get(d: Any, path: list, default: Any = "") -> Any:
    cur = d
    for p in path:
        if not isinstance(cur, dict) or p not in cur:
            return default
        cur = cur[p]
    return cur if cur is not None else default


def _norm_team(s: Any) -> str:
    return str(s or "").strip().upper()


def _included_index(included: List[dict]) -> Dict[Tuple[str, str], dict]:
    idx: Dict[Tuple[str, str], dict] = {}
    for obj in included or []:
        t = str(obj.get("type", "")).strip()
        i = str(obj.get("id", "")).strip()
        if t and i:
            idx[(t, i)] = obj
    return idx


def build_nfl_rows(
    data: List[dict],
    included: List[dict],
    *,
    fetch_date: str,
    league_id: str,
    league: str,
) -> List[dict]:
    inc = _included_index(included)
    rows: List[dict] = []

    for d in data:
        if not isinstance(d, dict):
            continue
        pid = str(d.get("id", "")).strip()
        attrs = d.get("attributes") or {}
        rel = d.get("relationships") or {}

        raw_prop = str(attrs.get("stat_type", attrs.get("projection_type", attrs.get("name", "")))).strip()
        prop_type = norm_nfl_prop_type(raw_prop)
        line = attrs.get("line_score", attrs.get("line"))
        try:
            line_f = float(line) if line is not None and str(line).strip() != "" else None
        except (TypeError, ValueError):
            line_f = None
        # Face must land on disk. Week 1 2026 never stored odds_type, so every row
        # graded as Standard even when only a Goblin / Demon rung was on the board.
        pick_type = norm_nfl_pick_type(attrs.get("odds_type") or attrs.get("pick_type") or "standard")
        std_line = attrs.get("standard_line", attrs.get("flash_sale_line"))
        try:
            std_line_f = float(std_line) if std_line is not None and str(std_line).strip() != "" else None
        except (TypeError, ValueError):
            std_line_f = None
        if pick_type == "Standard" and std_line_f is None:
            std_line_f = line_f

        player_id = _safe_get(rel, ["new_player", "data", "id"], "") or ""
        player_type = _safe_get(rel, ["new_player", "data", "type"], "new_player")
        player_obj = inc.get((str(player_type), str(player_id))) if player_id else None

        player_name = position = team = ""
        if isinstance(player_obj, dict):
            pa = player_obj.get("attributes") or {}
            player_name = str(pa.get("display_name", pa.get("name", ""))).strip()
            position = str(pa.get("position", "")).strip()
            team = _norm_team(pa.get("team", ""))

        game_id = _safe_get(rel, ["new_game", "data", "id"], "") or _safe_get(rel, ["game", "data", "id"], "")
        game_type = _safe_get(rel, ["new_game", "data", "type"], "") or _safe_get(rel, ["game", "data", "type"], "")
        game_obj = inc.get((str(game_type), str(game_id))) if game_id and game_type else None

        home = away = start_time = ""
        if isinstance(game_obj, dict):
            ga = game_obj.get("attributes") or {}
            home = _norm_team(ga.get("home_team", ""))
            away = _norm_team(ga.get("away_team", ""))
            start_time = str(ga.get("start_time", "")).strip()
        if not start_time:
            start_time = str(attrs.get("start_time", "")).strip()

        opp_team = ""
        if team and home and away:
            opp_team = away if team == home else (home if team == away else "")
        elif not opp_team:
            desc = str(attrs.get("description", "") or "")
            m = re.search(r"\bvs\.?\s+([A-Za-z]{2,4})\b", desc)
            if m:
                opp_team = _norm_team(m.group(1))

        rows.append(
            {
                "projection_id": pid,
                "player_id": str(player_id).strip(),
                "player_name": player_name,
                "team": team,
                "opp_team": opp_team,
                "prop_type": prop_type,
                "line": line_f if line_f is not None else line,
                "line_score": line_f if line_f is not None else line,
                "standard_line": std_line_f,
                "pick_type": pick_type,
                "start_time": start_time,
                "game_id": str(game_id or "").strip(),
                "position": position,
                "league": league,
                "league_id": str(league_id),
                "fetch_date": fetch_date,
                "pp_updated_at": extract_pp_updated_at(attrs),
            }
        )
    return rows


def _write_empty(out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(columns=OUTPUT_COLS).to_csv(out_path, index=False, encoding="utf-8-sig")


def _log_health(df: pd.DataFrame) -> None:
    n = len(df)
    n_players = df["player_name"].astype(str).replace("", pd.NA).dropna().nunique() if n else 0
    print(f"\n[NFL step1] Health: total_props={n} unique_players={n_players}")
    if n and "league" in df.columns:
        leagues = df["league"].astype(str).value_counts().to_dict()
        print(f"[NFL step1] Boards: {leagues}")
    if n and "pick_type" in df.columns:
        picks = (
            df["pick_type"]
            .astype(str)
            .str.strip()
            .replace({"": "Standard", "nan": "Standard", "None": "Standard"})
            .value_counts()
            .to_dict()
        )
        print(f"[NFL step1] pick_type breakdown: {picks}")
    if n:
        breakdown = df["prop_type"].value_counts().to_dict()
        print(f"[NFL step1] Prop type breakdown ({len(breakdown)} types):")
        for prop, cnt in sorted(breakdown.items(), key=lambda x: (-x[1], x[0])):
            print(f"    {prop}: {cnt}")


def assert_pick_type_persisted(
    out_path: Path,
    *,
    min_rows_for_mixed: int = 100,
    allow_standard_only: bool = False,
    min_goblin_share: float = 0.05,
) -> dict[str, int]:
    """Re-read the CSV and refuse to continue if pick_type was not stored.

    Week 1 hole: odds_type never landed on disk, so every row looked Standard and
    Goblin / Demon rungs graded as Standard UNDER faces that were never offered.
    """
    if not out_path.is_file():
        raise SystemExit(f"[NFL step1] FATAL: output missing after write -> {out_path}")
    disk = pd.read_csv(out_path, encoding="utf-8-sig")
    if "pick_type" not in disk.columns:
        raise SystemExit(
            f"[NFL step1] FATAL: pick_type column missing on disk -> {out_path}. "
            "Do not continue the pipeline."
        )
    raw = disk["pick_type"].astype(str).str.strip()
    blank = raw.isin(["", "nan", "None", "NaN", "<NA>"])
    if len(disk) and int(blank.sum()) == len(disk):
        raise SystemExit(
            f"[NFL step1] FATAL: pick_type is all empty on disk -> {out_path}. "
            "Do not continue the pipeline."
        )
    counts = {"Standard": 0, "Goblin": 0, "Demon": 0}
    for v in raw:
        if str(v) in ("", "nan", "None", "NaN", "<NA>"):
            counts["Standard"] += 1
        else:
            key = norm_nfl_pick_type(v)
            counts[key] = counts.get(key, 0) + 1
    n = len(disk)
    shares = {k: (100.0 * v / n if n else 0.0) for k, v in counts.items()}
    print(
        f"[NFL step1] pick_type ON DISK (re-read): {counts} "
        f"({shares['Standard']:.1f}%S / {shares['Goblin']:.1f}%G / {shares['Demon']:.1f}%D) "
        f"-> {out_path}"
    )
    if (
        not allow_standard_only
        and n >= int(min_rows_for_mixed)
        and counts.get("Goblin", 0) == 0
        and counts.get("Demon", 0) == 0
    ):
        raise SystemExit(
            f"[NFL step1] FATAL: {n} rows on disk but pick_type is 100% Standard "
            "(no Goblin/Demon). Refusing to continue — this is the Week 1 hole. "
            "Re-fetch with odds_type wired, or pass --allow-standard-only for a known "
            "Standard-only board."
        )
    goblin_share = (counts.get("Goblin", 0) / n) if n else 0.0
    if (
        not allow_standard_only
        and n >= int(min_rows_for_mixed)
        and goblin_share < float(min_goblin_share)
    ):
        print(
            f"[NFL step1] WARN: Goblin share {100.0 * goblin_share:.1f}% "
            f"(n={counts.get('Goblin', 0)}) is below the ~15% live-board mix "
            f"(floor {100.0 * min_goblin_share:.0f}%). Inspect odds_type before step2."
        )
    return counts


def main() -> int:
    ap = argparse.ArgumentParser(
        description="NFL PrizePicks step1 — NFL (9) + NFLP preseason (44) + NFLSZN (163)"
    )
    ap.add_argument("--output", default="", help="Output CSV (default: Sports/NFL/data/step1_pp_nfl_{date}.csv)")
    ap.add_argument("--date", default="today", help="Target slate date (YYYY-MM-DD or 'today')")
    ap.add_argument("--tz", default=DEFAULT_TZ)
    ap.add_argument("--per_page", type=int, default=250)
    ap.add_argument("--max_pages", type=int, default=10)
    ap.add_argument("--retries", type=int, default=5)
    ap.add_argument(
        "--allow-nearest-future",
        action="store_true",
        help="Skip same-day date filter (keep full API board; explicit opt-in only).",
    )
    ap.add_argument(
        "--include-tomorrow",
        action="store_true",
        help="Also keep Eastern tomorrow (Sat→Sun). Prefer --horizon-days for NFL week boards.",
    )
    ap.add_argument(
        "--horizon-days",
        type=int,
        default=0,
        help="Keep tips from --date through +N Eastern days (NFL week = 7 covers Thu/Sun/Mon).",
    )
    ap.add_argument(
        "--allow-standard-only",
        action="store_true",
        help="Allow a step1 CSV with no Goblin/Demon pick_type (skip the Week-1-hole gate).",
    )
    ap.add_argument(
        "--merge",
        "--merge-existing",
        dest="merge_existing",
        action="store_true",
        help="Keep prior projection_ids not in this fetch when output exists.",
    )
    ap.add_argument("--replace", action="store_true", help="Overwrite output with this fetch only.")
    ap.add_argument("--raw_json", default="", help="Optional raw API JSON dump path")
    ap.add_argument("--fail-fast", action="store_true")
    ap.add_argument("--cdp", default="")
    ap.add_argument("--playwright", action="store_true")
    ap.add_argument("--no-season", action="store_true", help="Skip NFLSZN season-long board 163.")
    ap.add_argument("--no-preseason", action="store_true", help="Skip NFLP preseason board 44.")
    ap.add_argument("--include-halves", action="store_true", help="Also fetch NFL1H/2H/1Q/4Q boards.")
    ap.add_argument("--league_id", default="", help="Fetch a single league_id only.")
    from utils.pp_step1_console import add_shared_args, handle_early_exit

    add_shared_args(ap)
    args = ap.parse_args()
    _ensure_utf8_stdio()
    from utils.pp_fetch import preflight_imports

    preflight_imports()
    _early_out = str(args.output).strip() or "step1_pp_props_today.csv"
    if handle_early_exit(args, board="NFL", output=_early_out):
        return 0

    fetch_date = _resolve_date_arg(args.date)
    out_path = Path(args.output) if str(args.output).strip() else _default_output_path(fetch_date)
    if not out_path.is_absolute():
        out_path = (_REPO_ROOT / out_path).resolve() if str(out_path).startswith("Sports") else (_NFL_ROOT / out_path).resolve()

    boards = dict(DEFAULT_NFL_BOARDS)
    # NFLSZN stays in the id map but is off unless --league_id 163 asks for it.
    boards = {k: v for k, v in boards.items() if k not in SEASON_BOARD_IDS}
    if args.no_season:
        boards = {k: v for k, v in boards.items() if k not in SEASON_BOARD_IDS}
    if args.no_preseason:
        boards = {k: v for k, v in boards.items() if v != "NFLP"}
    if args.include_halves:
        print("[NFL step1] --include-halves does not merge period boards into the full-game CSV")
        print("[NFL step1] fetch NFL1Q/NFL1H with --league_id 245 or 35 and a period output path")
    single = str(args.league_id or "").strip()
    if single:
        name = (
            PERIOD_BOARDS.get(single)
            or DEFAULT_NFL_BOARDS.get(single)
            or boards.get(single)
            or f"NFL_{single}"
        )
        boards = {single: name}

    cdp_url = str(args.cdp or "").strip()
    from utils.pp_fetch import defer_cdp, include_in_game_for_slate

    if defer_cdp():
        cdp_url = ""
        args.playwright = False
    include_in_game = include_in_game_for_slate(
        fetch_date, force=bool(getattr(args, "force_in_game", False))
    )
    if cdp_url and not single:
        from utils.prizepicks_cdp import shared_league_counts

        counts = shared_league_counts(cdp_url=cdp_url)
        if counts:
            kept_boards = {}
            for lid, league_name in boards.items():
                n = counts.get(str(lid))
                if n == 0 and str(lid) != str(NFL_LEAGUE_ID):
                    print(f"[NFL step1] skip {league_name} league_id={lid} projections_count=0")
                    continue
                kept_boards[lid] = league_name
            if kept_boards:
                boards = kept_boards

    print(f"[NFL step1] PrizePicks fetch | boards={boards} | date={fetch_date}")
    print(f"[NFL step1] Output -> {out_path}")
    from utils.pp_fetch import Fetch403, FetchTimeout, fetch_boards_http_then_cdp, include_in_game_for_slate

    include_in_game = include_in_game_for_slate(
        fetch_date, force=bool(getattr(args, "force_in_game", False))
    )
    fetch_started = time.perf_counter()

    all_rows: List[dict] = []
    raw_dump: dict[str, Any] = {}
    any_fetch_ok = False
    if cdp_url or args.playwright:
        for board_i, (lid, league_name) in enumerate(boards.items()):
            if board_i:
                from utils.pp_fetch import board_gap

                board_gap()
            print(f"[NFL step1] --- board {league_name} league_id={lid} ---")
            try:
                from utils.prizepicks_cdp import session_fetch_projections

                data, included, _st = session_fetch_projections(
                    lid,
                    cdp_url=cdp_url,
                    playwright=bool(args.playwright) and not cdp_url,
                    per_page=int(args.per_page),
                    max_pages=int(args.max_pages),
                    include_in_game=include_in_game,
                )
                any_fetch_ok = True
            except Exception as e:
                print(f"[NFL step1] WARN: {league_name} fetch failed ({e})")
                if args.fail_fast and not any_fetch_ok:
                    print(f"[NFL step1] fetch failed ({e})")
                    sys.exit(1)
                continue
            print(f"[NFL step1] {league_name}: {len(data)} projections")
            if args.raw_json:
                raw_dump[lid] = {"league": league_name, "data": data, "included": included}
            all_rows.extend(
                build_nfl_rows(
                    data, included, fetch_date=fetch_date, league_id=lid, league=league_name
                )
            )
    else:
        pages = int(args.max_pages)
        if args.fail_fast:
            pages = min(4, pages)
        try:
            pulls = fetch_boards_http_then_cdp(
                [(str(lid), str(name)) for lid, name in boards.items()],
                include_in_game=include_in_game,
                per_page=int(args.per_page),
                max_pages=pages,
                cdp_url=cdp_url,
            )
        except Fetch403 as e:
            print(f"[NFL step1] fetch failed ({e})")
            sys.exit(1)
        except FetchTimeout as e:
            print(f"[NFL step1] fetch failed ({e})")
            sys.exit(1)
        for pull in pulls:
            lid = str(pull.get("league_id") or "")
            league_name = str(pull.get("name") or "")
            data = list(pull.get("data") or [])
            included = list(pull.get("included") or [])
            if pull.get("status") == "OFF":
                continue
            any_fetch_ok = True
            print(f"[NFL step1] {league_name}: {len(data)} projections")
            if args.raw_json:
                raw_dump[lid] = {"league": league_name, "data": data, "included": included}
            all_rows.extend(
                build_nfl_rows(
                    data, included, fetch_date=fetch_date, league_id=lid, league=league_name
                )
            )

    if not all_rows:
        if (args.fail_fast or cdp_url or args.playwright) and not any_fetch_ok:
            print("[NFL step1] fetch failed on all boards")
            sys.exit(1)
        print("[NFL step1] WARN: empty board — API returned 0 projections (off-season or no lines)")
        _write_empty(out_path)
        return 0

    if args.raw_json:
        try:
            with open(args.raw_json, "w", encoding="utf-8") as f:
                json.dump(raw_dump, f, ensure_ascii=False)
            print(f"[NFL step1] Raw JSON → {args.raw_json}")
        except Exception as e:
            print(f"  [WARN] raw_json write failed: {e}")

    df = pd.DataFrame(all_rows).fillna("")
    if "projection_id" in df.columns:
        df = df.drop_duplicates(subset=["projection_id"], keep="first").reset_index(drop=True)
    pull_ts = now_et_iso()
    df = stamp_fetched_at(df, when=pull_ts, overwrite=True)

    fetched_rows = len(df)
    szn_mask = df.get("league_id", pd.Series("", index=df.index)).astype(str).isin(SEASON_BOARD_IDS)
    szn_df = df.loc[szn_mask].copy() if bool(szn_mask.any()) else df.iloc[0:0].copy()
    game_df = df.loc[~szn_mask].copy() if bool((~szn_mask).any()) else df.iloc[0:0].copy()
    horizon = max(0, int(args.horizon_days or 0))
    if bool(args.include_tomorrow) and horizon < 1:
        horizon = 1
    if len(game_df):
        game_df, _fallback = apply_game_date_filter(
            game_df,
            target_date=fetch_date,
            tz_name=str(args.tz).strip() or DEFAULT_TZ,
            allow_nearest_future=bool(args.allow_nearest_future),
            include_tomorrow=bool(args.include_tomorrow),
            horizon_days=horizon,
        )
    df = pd.concat([game_df, szn_df], ignore_index=True)
    if horizon:
        date_window = f"{fetch_date}..+{horizon}d"
    elif args.include_tomorrow:
        date_window = f"{fetch_date}+tomorrow"
    else:
        date_window = fetch_date
    print(
        f"[NFL step1] Date filter {date_window}: fetched={fetched_rows} "
        f"game_survived={len(game_df)} season_kept={len(szn_df)}"
    )
    if len(szn_df):
        print(f"[NFL step1] NFLSZN kept without game-date filter ({len(szn_df)} rows)")

    if len(df) == 0:
        print(no_props_log_line("NFL", fetch_date))
        _write_empty(out_path)
        return 0

    # Merge / replace (uses projection_id)
    merge_default = out_path.is_file() and not args.replace
    do_merge = bool(args.merge_existing or merge_default) and not args.replace
    if do_merge and out_path.is_file():
        try:
            old = pd.read_csv(out_path, encoding="utf-8-sig")
            if "projection_id" not in old.columns:
                old["projection_id"] = ""
            new_ids = set(df["projection_id"].astype(str).str.strip())
            kept = old[~old["projection_id"].astype(str).str.strip().isin(new_ids)]
            if len(kept):
                for c in df.columns:
                    if c not in kept.columns:
                        kept[c] = ""
                df = pd.concat([df, kept[df.columns.intersection(kept.columns)]], ignore_index=True)
                print(f"[NFL step1] Merged +{len(kept)} prior-only rows → {len(df)} total")
        except Exception as e:
            print(f"  [WARN] merge skipped: {e}")
    elif args.replace:
        print("[NFL step1] --replace: fetch-only write")

    n_props = len(df)
    if n_props < BOARD_SIZE_MIN:
        print(
            f"[NFL step1] WARN: board below minimum ({n_props} < {BOARD_SIZE_MIN}) — "
            "writing CSV anyway (off-season / light board)"
        )

    out_df = df[[c for c in OUTPUT_COLS if c in df.columns]].copy()
    for c in OUTPUT_COLS:
        if c not in out_df.columns:
            out_df[c] = ""
    out_df = out_df[OUTPUT_COLS]
    out_df = stamp_fetched_at(out_df, when=pull_ts, overwrite=True)
    try_archive_lines(out_df, sport="NFL", only_fetched_at=pull_ts, split_boards=True)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_df.to_csv(out_path, index=False, encoding="utf-8-sig")
    _log_health(out_df)
    print(f"\n[NFL step1] Saved -> {out_path} ({len(out_df)} rows)")
    from utils.pp_step1_console import emit_board_success

    board_name = next(iter(boards.values()), "NFL")
    emit_board_success(
        out_df,
        sport="NFL",
        board=str(board_name),
        league_id=str(next(iter(boards.keys()), "9")),
        output=str(out_path),
        slate=fetch_date,
        raw_rows=int(fetched_rows),
        seconds=time.perf_counter() - fetch_started,
    )
    print(f"[BOARD_OK] ROWS={len(out_df)} EXIT=0")
    assert_pick_type_persisted(
        out_path,
        allow_standard_only=bool(args.allow_standard_only),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
