"""
Shared PrizePicks HTTP helpers (curl_cffi chrome131, WNBA/MLB-style).

Used by NHL, Soccer, CBB, CFB step1 scripts and any sport that needs
Cloudflare-resistant TLS without a browser.
"""
from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Tuple

DEFAULT_IMPERSONATE = "chrome131"
_HTTP_BACKEND_LOGGED = False


def curl_impersonate() -> str:
    return (os.environ.get("PROPORACLE_CURL_IMPERSONATE") or DEFAULT_IMPERSONATE).strip()


def ensure_chrome131() -> None:
    if not (os.environ.get("PROPORACLE_CURL_IMPERSONATE") or "").strip():
        os.environ["PROPORACLE_CURL_IMPERSONATE"] = DEFAULT_IMPERSONATE


def force_http_board_fetch(args: Any) -> None:
    """Board pulls stay on HTTP. CDP and Playwright flags are ignored."""
    cdp = str(getattr(args, "cdp", "") or "").strip()
    playwright = bool(getattr(args, "playwright", False))
    if cdp or playwright:
        print("[PP] Board fetch stays HTTP -- CDP/Playwright ignored")
    if hasattr(args, "cdp"):
        args.cdp = ""
    if hasattr(args, "playwright"):
        args.playwright = False


def log_http_backend_once() -> None:
    global _HTTP_BACKEND_LOGGED
    if _HTTP_BACKEND_LOGGED:
        return
    _HTTP_BACKEND_LOGGED = True
    imp = curl_impersonate()
    try:
        from curl_cffi.requests import Session  # noqa: F401

        print(f"  [PP] HTTP transport: curl_cffi impersonate={imp!r} (browser TLS/JA3)")
    except ImportError:
        print(
            "  [PP] HTTP transport: requests (install curl-cffi for Cloudflare-resistant TLS; "
            "pip install curl-cffi)"
        )


def make_pp_session(headers: Dict[str, str] | None = None) -> Any:
    """curl_cffi Session when available, else requests.Session."""
    ensure_chrome131()
    log_http_backend_once()
    hdrs = dict(headers or {})
    try:
        from curl_cffi.requests import Session as CurlSession

        session = CurlSession(impersonate=curl_impersonate())
    except ImportError:
        import requests

        session = requests.Session()
    if hdrs:
        session.headers.update(hdrs)
    return session


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def load_pp_api_module():
    root = _repo_root()
    candidates = [
        root / "Sports" / "NBA" / "scripts" / "step1_fetch_prizepicks_api.py",
        root / "NBA" / "scripts" / "step1_fetch_prizepicks_api.py",
    ]
    path = next((c for c in candidates if c.exists()), candidates[0])
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    spec = importlib.util.spec_from_file_location("pp_fetch_api_shared", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(
            "Cannot load PrizePicks API module. Tried: "
            + ", ".join(str(c) for c in candidates)
        )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch_pp_projections(
    league_id: str,
    *,
    per_page: int = 250,
    max_pages: int = 10,
    retries: int = 5,
    first_page_waves: int = 3,
    forbid_cooldown_threshold: int = 5,
    forbid_cooldown_seconds: float = 90.0,
    forbid_cooldown_jitter: Tuple[float, float] = (12.0, 40.0),
    forbid_max_cooldown_windows: int = 3,
    inter_page_delay: Tuple[float, float] | None = (2.0, 6.0),
    session_jitter: Tuple[float, float] | None = (5.0, 12.0),
    wave_gap_seconds: Tuple[float, float] | None = (22.0, 48.0),
    fail_fast: bool = False,
) -> Tuple[List[dict], List[dict]]:
    """Fetch projections via Sports/NBA/scripts/step1_fetch_prizepicks_api.py."""
    ensure_chrome131()
    log_http_backend_once()
    mod = load_pp_api_module()
    return mod.fetch_projections(
        league_id=str(league_id),
        per_page=per_page,
        max_pages=max_pages,
        retries=retries,
        inter_page_delay=inter_page_delay,
        session_jitter=session_jitter,
        first_page_waves=first_page_waves,
        wave_gap_seconds=wave_gap_seconds,
        forbid_cooldown_threshold=forbid_cooldown_threshold,
        forbid_cooldown_seconds=forbid_cooldown_seconds,
        forbid_cooldown_jitter=forbid_cooldown_jitter,
        forbid_max_cooldown_windows=forbid_max_cooldown_windows,
        fail_fast=fail_fast,
    )


def fetch_pp_board_pages(
    league_id: str,
    *,
    per_page: int = 250,
    max_pages: int = 20,
    retries: int = 2,
    single_stat: bool = False,
) -> Tuple[List[dict], List[dict]]:
    """NBA/NFL HTTP client for boards that still need combo markets.

    Uses the NBA curl_cffi chrome131 session, partner-api first, 12s timeout,
    2 retries, and an immediate 403 stop. ``single_stat`` stays off by default
    so CBB/CFB keep Pts+Rebs and other combo props that NBA/NFL drop.
    """
    import random
    import time

    from utils.pp_boards import require_league_fetch_allowed, skip_in_game_supplement

    require_league_fetch_allowed(league_id)
    ensure_chrome131()
    log_http_backend_once()
    nba = load_pp_api_module()
    pages = max(1, int(max_pages or 20))
    tries = max(1, min(int(retries or 2), 2))
    params: Dict[str, Any] = {
        "league_id": str(league_id),
        "per_page": int(per_page),
        "in_game": "false",
    }
    if single_stat:
        params["single_stat"] = "true"

    def _pull(api_url: str) -> Tuple[List[dict], List[dict]]:
        session = nba._make_session(session_jitter=(0.2, 0.8))
        try:
            print(f"  Fetching page 1 (league_id={league_id}, per_page={per_page})...")
            payload = nba._api_get(
                session,
                api_url,
                params,
                retries=tries,
                fail_fast=True,
                forbid_max_cooldown_windows=0,
            )
            data = list(payload.get("data") or [])
            included = list(payload.get("included") or [])
            seen = {str(obj.get("id", "")) for obj in data}
            print(f"    page 1 → {len(data)} projections")
            links = payload.get("links") or {}
            page = 2
            while links.get("next") and page <= pages:
                time.sleep(random.uniform(0.4, 1.0))
                print(f"  Fetching page {page}...")
                payload = nba._api_get(
                    session,
                    links["next"],
                    {},
                    retries=tries,
                    fail_fast=True,
                    forbid_max_cooldown_windows=0,
                )
                new_data = payload.get("data") or []
                added = 0
                for obj in new_data:
                    oid = str(obj.get("id", ""))
                    if oid and oid not in seen:
                        data.append(obj)
                        seen.add(oid)
                        added += 1
                included.extend(payload.get("included") or [])
                print(f"    page {page} → {len(new_data)} projections ({added} new)")
                links = payload.get("links") or {}
                if not new_data:
                    break
                page += 1

            if skip_in_game_supplement():
                print("  Skipping in_game=true -- future slate / overnight window")
                return data, included
            print("  Supplementing in_game=true (live markets)...")
            live_params = dict(params)
            live_params["in_game"] = "true"
            try:
                live_payload = nba._api_get(
                    session,
                    api_url,
                    live_params,
                    retries=tries,
                    fail_fast=True,
                    forbid_max_cooldown_windows=0,
                )
            except Exception as live_exc:
                live_msg = str(live_exc).upper()
                if "403" in live_msg or "COOLDOWN" in live_msg or "DATADOME" in live_msg:
                    raise
                # Keep the pregame board already pulled; a 429 here must not
                # throw it away and send the next request to the other host.
                print(f"  [WARN] in_game=true supplement skipped: {live_exc}")
                return data, included
            added = 0
            for obj in live_payload.get("data") or []:
                oid = str(obj.get("id", ""))
                if oid and oid not in seen:
                    data.append(obj)
                    seen.add(oid)
                    added += 1
            included.extend(live_payload.get("included") or [])
            if added:
                print(f"    in_game=true → {added} new projections")
            return data, included
        finally:
            try:
                session.close()
            except Exception:
                pass

    try:
        print("  Trying partner-api.prizepicks.com ...")
        return _pull(nba.PARTNER_URL)
    except Exception as exc:
        msg = str(exc).upper()
        if "403" in msg or "COOLDOWN" in msg or "DATADOME" in msg or "BOARD_FETCH" in msg:
            raise
        if "429" in msg:
            # Every 429 -> api.prizepicks.com fallback this month ended in a 403 + 4h cooldown.
            print(f"  [429] partner-api rate limited ({exc}); skipping this board, no host fallback")
            raise
        print(f"  [WARN] partner-api failed ({exc}); falling back to api.prizepicks.com")
        return _pull(nba.BASE_URL)
