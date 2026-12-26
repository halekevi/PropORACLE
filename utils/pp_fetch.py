"""Shared PrizePicks Step 1 HTTP fetch.

One curl_cffi session (chrome131) per process. Timeouts stay short. A 403
stamps the shared cooldown and never falls through to CDP. Timeouts and other
eligible failures are raised so the caller can queue one CDP batch after every
HTTP board in that run has finished.
"""
from __future__ import annotations

import json
import os
import random
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from utils.pp_boards import board_for_league_id, board_for_name, enabled_boards, is_optional_league

REPO_ROOT = Path(__file__).resolve().parents[1]
HTTP_TIMEOUT = 12.0
HTTP_RETRIES = 2
BOARD_GAP = (20.0, 45.0)
PARTNER_URL = "https://partner-api.prizepicks.com/projections"
API_URL = "https://api.prizepicks.com/projections"
IMPERSONATE = (os.environ.get("PROPORACLE_CURL_IMPERSONATE") or "chrome131").strip() or "chrome131"

_SESSION: Any = None
_SESSION_LOGGED = False


class Fetch403(RuntimeError):
    """DataDome / forbidden. Cooldown is already stamped."""


class Fetch429(RuntimeError):
    """Rate limited after the allowed retry."""


class FetchTimeout(RuntimeError):
    """HTTP timed out or another eligible transport failure."""


def ensure_utf8_stdio() -> None:
    os.environ["PYTHONIOENCODING"] = "utf-8"
    for stream in (sys.stdout, sys.stderr):
        reconf = getattr(stream, "reconfigure", None)
        if callable(reconf):
            try:
                reconf(encoding="utf-8", errors="replace")
            except Exception:
                pass


def preflight_imports(extra: tuple[str, ...] = ()) -> None:
    """Put the repo root on sys.path and import required utils before any request."""
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    required = (
        "utils.pp_boards",
        "utils.pp_leagues",
        "utils.pp_fetch_stamp",
        "utils.step1_slate_date_filter",
        "utils.pick_type_persist",
        "utils.step1_board_reconcile",
        "utils.pp_category_reconcile",
        "utils.prizepicks_cdp",
        *extra,
    )
    missing: list[str] = []
    for name in required:
        try:
            __import__(name)
        except Exception as exc:
            missing.append(f"{name}: {exc}")
    if missing:
        print("[FAIL] preflight import check failed:")
        for item in missing:
            print(f"  {item}")
        raise SystemExit(2)


def eastern_today() -> str:
    from datetime import datetime

    return datetime.now(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")


def include_in_game_for_slate(slate_date: str, *, force: bool = False) -> bool:
    if force:
        return True
    day = str(slate_date or "").strip()[:10]
    today = eastern_today()
    if day and today and day > today:
        return False
    return True


def shared_session() -> Any:
    global _SESSION, _SESSION_LOGGED
    if _SESSION is not None:
        return _SESSION
    try:
        from curl_cffi.requests import Session as CurlSession

        _SESSION = CurlSession(impersonate=IMPERSONATE)
        backend = f"curl_cffi impersonate={IMPERSONATE}"
    except ImportError:
        import requests

        _SESSION = requests.Session()
        backend = "requests"
    if not _SESSION_LOGGED:
        print(f"  [PP] HTTP transport: {backend}")
        _SESSION_LOGGED = True
    return _SESSION


def close_shared_session() -> None:
    global _SESSION
    if _SESSION is None:
        return
    try:
        _SESSION.close()
    except Exception:
        pass
    _SESSION = None


def _assert_fetch_allowed() -> None:
    from utils.prizepicks_cdp import assert_prizepicks_fetch_allowed

    try:
        assert_prizepicks_fetch_allowed()
    except Exception as exc:
        raise Fetch403(f"HTTP_403_COOLDOWN_ACTIVE: {exc}") from exc


def _stamp_403() -> None:
    try:
        from utils.prizepicks_cdp import mark_datadome_cooldown

        mark_datadome_cooldown(minutes=240)
    except Exception as exc:
        print(f"  [DataDome] could not write cooldown stamp: {exc}")


def _get_json(url: str, params: dict[str, Any], *, optional: bool) -> dict[str, Any]:
    _assert_fetch_allowed()
    session = shared_session()
    query = urllib.parse.urlencode(params)
    full = f"{url}?{query}" if query else url
    last_exc: Exception | None = None
    attempts = 1 + HTTP_RETRIES
    retried_429 = False
    for attempt in range(1, attempts + 1):
        try:
            if attempt > 1:
                time.sleep(random.uniform(1.0, 2.5))
            response = session.get(full, timeout=HTTP_TIMEOUT)
            status = int(getattr(response, "status_code", 0) or 0)
            if status == 403:
                _stamp_403()
                print("  [403] Forbidden - stop immediately (cooldown stamped; no CDP fallback)")
                raise Fetch403(f"HTTP_403_FAIL_FAST: {url}")
            if status == 429:
                if optional:
                    print("  [429] Optional board rate limited - skip")
                    raise Fetch429(f"HTTP_429_SKIP: {url}")
                if not retried_429:
                    retried_429 = True
                    wait = random.uniform(8.0, 15.0)
                    print(f"  [429] Rate limited - one backoff {wait:.0f}s")
                    time.sleep(wait)
                    continue
                raise Fetch429(f"HTTP_429_FAIL_FAST: {url}")
            if status >= 500:
                last_exc = FetchTimeout(f"HTTP_{status}: {url}")
                print(f"  [{status}] Server error attempt {attempt}/{attempts}")
                continue
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise FetchTimeout(f"non-object JSON from {url}")
            return payload
        except (Fetch403, Fetch429):
            raise
        except Exception as exc:
            last_exc = exc
            name = type(exc).__name__
            print(f"  [TIMEOUT] {name} attempt {attempt}/{attempts}: {exc}")
            if attempt >= attempts:
                break
    raise FetchTimeout(f"HTTP failed after {attempts} attempts: {url} | last={last_exc}")


def _pages(
    url: str,
    league_id: str,
    *,
    in_game: str,
    per_page: int,
    max_pages: int,
    optional: bool,
) -> tuple[list[dict], list[dict]]:
    params = {
        "league_id": str(league_id),
        "per_page": str(per_page),
        "single_stat": "true",
        "in_game": in_game,
    }
    payload = _get_json(url, params, optional=optional)
    data = list(payload.get("data") or [])
    included = list(payload.get("included") or [])
    page = 2
    links = payload.get("links") or {}
    while links.get("next") and page <= max_pages:
        params["page"] = str(page)
        try:
            payload = _get_json(url, params, optional=optional)
        except (Fetch403, Fetch429):
            raise
        except FetchTimeout as exc:
            print(f"  [WARN] page {page} failed: {exc}")
            break
        new_data = list(payload.get("data") or [])
        if not new_data:
            break
        data.extend(new_data)
        included.extend(payload.get("included") or [])
        links = payload.get("links") or {}
        page += 1
    return data, included


def fetch_projections(
    league_id: str,
    per_page: int = 250,
    max_pages: int = 20,
    retries: int = 2,
    *,
    include_in_game: bool = True,
    optional: bool | None = None,
    prefer_partner: bool = True,
    **_legacy: Any,
) -> tuple[list[dict], list[dict]]:
    """Fetch one league. Legacy kwargs from older sport scripts are ignored."""
    del retries
    lid = str(league_id or "").strip()
    if optional is None:
        optional = is_optional_league(lid)
    board = board_for_league_id(lid)
    label = board.board if board else lid
    print(f"  Fetching {label} league_id={lid} in_game=false")
    bases = [PARTNER_URL, API_URL] if prefer_partner else [API_URL]
    last_exc: Exception | None = None
    data: list[dict] = []
    included: list[dict] = []
    for base in bases:
        try:
            data, included = _pages(
                base,
                lid,
                in_game="false",
                per_page=int(per_page),
                max_pages=int(max_pages),
                optional=bool(optional),
            )
            last_exc = None
            break
        except Fetch403:
            raise
        except Fetch429:
            raise
        except Exception as exc:
            last_exc = exc
            print(f"  [WARN] {base} failed ({exc})")
    if last_exc is not None and not data:
        raise FetchTimeout(str(last_exc))
    if include_in_game:
        print("  Supplementing in_game=true")
        try:
            live, live_inc = _pages(
                API_URL,
                lid,
                in_game="true",
                per_page=int(per_page),
                max_pages=int(max_pages),
                optional=bool(optional),
            )
            seen = {str(row.get("id") or "") for row in data}
            for row in live:
                oid = str(row.get("id") or "")
                if oid and oid not in seen:
                    data.append(row)
                    seen.add(oid)
            included.extend(live_inc)
        except Fetch403:
            raise
        except Fetch429:
            raise
        except Exception as exc:
            print(f"  [WARN] in_game=true failed ({exc})")
    else:
        print("  in_game=true -> SKIPPED (future slate)")
    print(f"  {label}: {len(data)} projections")
    return data, included


def board_gap() -> float:
    gap = random.uniform(*BOARD_GAP)
    print(f"  Board gap {gap:.0f}s")
    time.sleep(gap)
    return gap


def cdp_fetch_projections(
    league_id: str,
    *,
    cdp_url: str,
    per_page: int = 250,
    max_pages: int = 20,
    include_in_game: bool = True,
) -> tuple[list[dict], list[dict]]:
    from utils.prizepicks_cdp import session_fetch_projections

    data, included, _status = session_fetch_projections(
        str(league_id),
        cdp_url=cdp_url,
        per_page=int(per_page),
        max_pages=int(max_pages),
        include_in_game=include_in_game,
    )
    return list(data or []), list(included or [])


def dry_run_plan(*, slate_date: str = "", force_in_game: bool = False) -> list[dict[str, Any]]:
    """Print the enabled-board plan. Does not call PrizePicks."""
    ensure_utf8_stdio()
    boards = tuple(row for row in enabled_boards() if not board_disabled(row.board))
    in_game = include_in_game_for_slate(slate_date, force=force_in_game)
    print("[DRY-RUN] PrizePicks Step 1 plan (no HTTP, no CDP)")
    print(f"  slate={slate_date or eastern_today()} in_game={'yes' if in_game else 'skip'}")
    print(f"  timeout={HTTP_TIMEOUT:.0f}s retries={HTTP_RETRIES} gap={BOARD_GAP[0]:.0f}-{BOARD_GAP[1]:.0f}s")
    plan: list[dict[str, Any]] = []
    for index, board in enumerate(boards, start=1):
        gap = "0" if index == 1 else f"{BOARD_GAP[0]:.0f}-{BOARD_GAP[1]:.0f}s"
        print(
            f"  {index:02d} {board.board:<10} league={board.league_id:<4} "
            f"folder={board.output_folder:<8} gap_before={gap} optional={board.optional}"
        )
        plan.append(
            {
                "order": index,
                "board": board.board,
                "league_id": board.league_id,
                "folder": board.output_folder,
                "gap_before": gap,
            }
        )
    disabled = [row.board for row in __import__("utils.pp_boards", fromlist=["BOARDS"]).BOARDS if not row.enabled]
    if disabled:
        print("  disabled: " + ", ".join(disabled))
    return plan


def streak_path() -> Path:
    return REPO_ROOT / "logs" / "pp_board_streaks.json"


def defer_cdp() -> bool:
    return os.environ.get("PROPORACLE_PP_DEFER_CDP", "").strip().lower() in {"1", "true", "yes", "on"}


def ready_cdp_url(explicit: str = "") -> str:
    """Return a CDP URL only when Chrome is already listening. Never launches Chrome."""
    url = (explicit or os.environ.get("PROPORACLE_PP_CDP") or "http://127.0.0.1:9222").strip()
    if not url:
        return ""
    probe = url.rstrip("/") + "/json/version"
    try:
        import urllib.request

        with urllib.request.urlopen(probe, timeout=1.0) as resp:
            if int(getattr(resp, "status", 200) or 200) < 400:
                return url
    except Exception:
        return ""
    return ""


def fetch_boards_http_then_cdp(
    boards: list[tuple[str, str]],
    *,
    include_in_game: bool,
    per_page: int = 250,
    max_pages: int = 20,
    cdp_url: str = "",
) -> list[dict[str, Any]]:
    """HTTP every board first. Queue timeouts, then one CDP batch if allowed.

    403 aborts immediately and is never queued. During the scheduled HTTP pass
    (`PROPORACLE_PP_DEFER_CDP=1`) this function does not touch Chrome; the
    cascade runs one CDP batch after every league has finished HTTP.
    """
    results: list[dict[str, Any]] = []
    queue: list[tuple[str, str, str]] = []
    for index, (league_id, name) in enumerate(boards):
        if index:
            board_gap()
        row = board_for_league_id(league_id)
        label = row.board if row else str(name or league_id)
        if row and board_disabled(row.board):
            print(f"  [OFF] {label} skipped (disabled after repeated empty/429 runs)")
            results.append(
                {"league_id": str(league_id), "name": name, "data": [], "included": [], "status": "OFF", "via": "skip"}
            )
            continue
        try:
            data, included = fetch_projections(
                str(league_id),
                per_page=int(per_page),
                max_pages=int(max_pages),
                include_in_game=include_in_game,
            )
            status = "OK" if data else "EMPTY"
            note_board_result(label, rows=len(data), status=status)
            results.append(
                {
                    "league_id": str(league_id),
                    "name": name,
                    "data": data,
                    "included": included,
                    "status": status,
                    "via": "HTTP",
                }
            )
        except Fetch403:
            note_board_result(label, rows=0, status="403")
            raise
        except Fetch429 as exc:
            note_board_result(label, rows=0, status="429")
            if is_optional_league(league_id):
                print(f"  [429] {label} optional board skipped: {exc}")
                results.append(
                    {"league_id": str(league_id), "name": name, "data": [], "included": [], "status": "429", "via": "HTTP"}
                )
                continue
            raise
        except FetchTimeout as exc:
            print(f"  [TIMEOUT] {label} queued for CDP after HTTP: {exc}")
            queue.append((str(league_id), str(name), label))
            results.append(
                {"league_id": str(league_id), "name": name, "data": [], "included": [], "status": "TIMEOUT", "via": "HTTP"}
            )
    if not queue:
        return results
    if defer_cdp():
        names = ", ".join(label for _lid, _name, label in queue)
        print(f"  [CDP] deferred until every league finishes HTTP: {names}")
        raise FetchTimeout(f"HTTP timeout queued for deferred CDP: {names}")
    endpoint = ready_cdp_url(cdp_url)
    if not endpoint:
        names = ", ".join(label for _lid, _name, label in queue)
        raise FetchTimeout(f"HTTP timeout and CDP is not already up: {names}")
    print(f"  [CDP] one batch after HTTP for {len(queue)} board(s) at {endpoint}")
    by_id = {item["league_id"]: item for item in results}
    for league_id, name, label in queue:
        data, included = cdp_fetch_projections(
            league_id,
            cdp_url=endpoint,
            per_page=int(per_page),
            max_pages=int(max_pages),
            include_in_game=include_in_game,
        )
        status = "CDP" if data else "EMPTY"
        note_board_result(label, rows=len(data), status="OK" if data else "EMPTY")
        by_id[league_id].update(
            {"data": data, "included": included, "status": status, "via": "CDP", "name": name}
        )
    return results


def note_board_result(board: str, *, rows: int, status: str) -> str:
    """Auto-disable an optional board after 2 empty or 429 runs. Core boards stay on."""
    path = streak_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    payload: dict[str, Any] = {}
    if path.is_file():
        try:
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                payload = loaded
        except Exception:
            payload = {}
    key = str(board or "").strip().upper()
    rec = payload.get(key) if isinstance(payload.get(key), dict) else {}
    bad = status == "429" or int(rows or 0) <= 0
    streak = int(rec.get("streak") or 0) + 1 if bad else 0
    disabled = bool(rec.get("disabled"))
    row = board_for_name(key)
    if row and row.optional and streak >= 2:
        disabled = True
        print(f"  [OFF] {key} disabled after {streak} consecutive empty/429 runs")
    if not bad:
        disabled = False
    payload[key] = {"streak": streak, "disabled": disabled, "status": status, "rows": int(rows or 0)}
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return "OFF" if disabled else status


def board_disabled(board: str) -> bool:
    path = streak_path()
    if not path.is_file():
        return False
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return False
    rec = payload.get(str(board or "").strip().upper()) if isinstance(payload, dict) else None
    return bool(isinstance(rec, dict) and rec.get("disabled"))
