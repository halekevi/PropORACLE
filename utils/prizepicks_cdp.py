"""Shared PrizePicks CDP (Chrome DevTools) in-page fetch helpers.

Used when HTTP is blocked by DataDome. Attach to an already-warmed Chrome on
--remote-debugging-port (default 9222), then call api.prizepicks.com via the
page's authenticated fetch().

DataDome hardening (default ON — do not weaken without Kevin saying so):
  - Never open a new PP tab from automation (PROPORACLE_PP_ALLOW_NEW_TAB=1 to override).
  - Never navigate to /board?league_id=… (league hops trip the challenge;
    PROPORACLE_PP_ALLOW_NAVIGATE=1 to override).
  - If the "Access is temporarily restricted" page is visible, abort and set a
    cooldown so other sports stop hammering the same IP.
"""
from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any


def connect_over_cdp(playwright: Any, cdp_url: str, *, timeout_ms: int = 30_000):
    """Attach to Chrome. Explicit timeout avoids Playwright's 180s default hang."""
    cdp = (cdp_url or "").strip()
    if not cdp:
        raise ValueError("cdp_url is required")
    print(f"🌐 Connecting to existing Chrome via CDP: {cdp} (timeout={timeout_ms}ms)")
    return playwright.chromium.connect_over_cdp(cdp, timeout=int(timeout_ms))


def disconnect_cdp_browser(browser: Any) -> None:
    """Detach the Playwright CDP client without killing the persistent Chrome window.

    Prefer this over ``browser.close()`` for attach sessions so the human PP
    profile/tab stays alive. Safe to call on None / already-detached handles.
    """
    if browser is None:
        return
    # Prefer disconnect() when present (Playwright CDP connect).
    for meth in ("disconnect", "close"):
        fn = getattr(browser, meth, None)
        if not callable(fn):
            continue
        try:
            fn()
            return
        except Exception:
            continue


def _env_flag(name: str, default: bool = False) -> bool:
    raw = str(os.environ.get(name, "") or "").strip().lower()
    if not raw:
        return default
    return raw in {"1", "true", "yes", "on"}


def allow_pp_new_tab() -> bool:
    return _env_flag("PROPORACLE_PP_ALLOW_NEW_TAB", False)


def allow_pp_navigate() -> bool:
    return _env_flag("PROPORACLE_PP_ALLOW_NAVIGATE", False)


# Full-game NBA + period boards need a long evaluate wall (2–4s gaps × many pages).
_NBA_FAMILY_LEAGUE_IDS = frozenset({"7", "84", "192"})


def board_eval_timeout_ms(league_id: str | int | None = None) -> int:
    """Playwright evaluate wall for in-page projection pulls.

    Non-NBA boards: 120s (stuck/captcha pages must not sit for 10 minutes).
    NBA / NBA1H / NBA1Q: 10 minutes so a healthy large board is not cut off.
    """
    lid = str(league_id or "").strip()
    if lid in _NBA_FAMILY_LEAGUE_IDS:
        raw = str(os.environ.get("PROPORACLE_PP_NBA_EVAL_MS", "") or "").strip()
        if raw.isdigit():
            return max(60_000, int(raw))
        return 10 * 60 * 1000
    raw = str(os.environ.get("PROPORACLE_PP_EVAL_MS", "") or "").strip()
    if raw.isdigit():
        return max(30_000, int(raw))
    return 120_000


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _datadome_cooldown_path() -> Path:
    return _repo_root() / "data" / "cache" / "pp_datadome_cooldown.stamp"


def refresh_lock_path() -> Path:
    return _repo_root() / "data" / "cache" / "refresh.lock"


class PrizePicksFetchBlocked(RuntimeError):
    """Raised when cooldown or refresh.lock forbids any PrizePicks call."""


def log_pp_403(
    *,
    sport: str = "",
    league_id: str | int | None = None,
    path: str = "",
    status: int = 403,
    requests_before: int | None = None,
    detail: str = "",
) -> None:
    """Append one 403/block event for weekly soft-pull analysis."""
    import json
    from datetime import datetime, timezone

    log_path = _repo_root() / "data" / "reports" / "pp_403_log.jsonl"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    rec = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "sport": str(sport or ""),
        "league_id": str(league_id) if league_id is not None else "",
        "path": str(path or ""),
        "status": int(status),
        "requests_before": requests_before,
        "detail": str(detail or "")[:400],
    }
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(
        f"  [PP-403] sport={rec['sport'] or '?'} status={status} "
        f"requests_before={requests_before} path={path or '-'}"
    )


def mark_datadome_cooldown(*, minutes: int = 240, sport: str = "", detail: str = "") -> None:
    """Stop further PP pulls from this machine for a while after a block.

    Default is hours, not minutes: retries and TLS-profile rotation after a
    403 were the main traffic burst. Every scheduled task should check
    ``datadome_cooldown_active`` before any PrizePicks request.
    """
    path = _datadome_cooldown_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    until = time.time() + max(5, int(minutes)) * 60
    path.write_text(str(until), encoding="utf-8")
    try:
        log_pp_403(sport=sport, status=403, detail=detail or f"cooldown_{minutes}m")
    except Exception:
        pass
    print(
        f"  [DataDome] cooldown {minutes}m — other sports should skip PP pulls "
        f"(stamp {path})"
    )


def clear_datadome_cooldown() -> None:
    path = _datadome_cooldown_path()
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


def datadome_cooldown_active() -> tuple[bool, int]:
    """Return (active, seconds_remaining)."""
    path = _datadome_cooldown_path()
    if not path.is_file():
        return False, 0
    try:
        until = float(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return False, 0
    left = int(until - time.time())
    if left <= 0:
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass
        return False, 0
    return True, left


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, int(pid))
        if handle:
            ctypes.windll.kernel32.CloseHandle(handle)
            return True
        return False
    try:
        os.kill(int(pid), 0)
        return True
    except OSError:
        return False


def _win_parent_map() -> dict[int, int]:
    """pid -> parent_pid on Windows (empty on failure / non-Windows)."""
    if os.name != "nt":
        return {}
    import ctypes
    from ctypes import wintypes

    TH32CS_SNAPPROCESS = 0x00000002

    class PROCESSENTRY32W(ctypes.Structure):
        _fields_ = [
            ("dwSize", wintypes.DWORD),
            ("cntUsage", wintypes.DWORD),
            ("th32ProcessID", wintypes.DWORD),
            ("th32DefaultHeapID", ctypes.POINTER(wintypes.ULONG)),
            ("th32ModuleID", wintypes.DWORD),
            ("cntThreads", wintypes.DWORD),
            ("th32ParentProcessID", wintypes.DWORD),
            ("pcPriClassBase", ctypes.c_long),
            ("dwFlags", wintypes.DWORD),
            ("szExeFile", wintypes.WCHAR * 260),
        ]

    kernel32 = ctypes.windll.kernel32
    snap = kernel32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
    if snap == -1:
        return {}
    out: dict[int, int] = {}
    try:
        entry = PROCESSENTRY32W()
        entry.dwSize = ctypes.sizeof(PROCESSENTRY32W)
        if not kernel32.Process32FirstW(snap, ctypes.byref(entry)):
            return {}
        while True:
            out[int(entry.th32ProcessID)] = int(entry.th32ParentProcessID)
            if not kernel32.Process32NextW(snap, ctypes.byref(entry)):
                break
    finally:
        kernel32.CloseHandle(snap)
    return out


def _ancestor_pids(pid: int) -> set[int]:
    """Self + parents (best-effort)."""
    tree = {int(pid)}
    if os.name == "nt":
        parents = _win_parent_map()
        cur = int(pid)
        for _ in range(64):
            parent = parents.get(cur)
            if not parent or parent in tree or parent <= 0:
                break
            tree.add(parent)
            cur = parent
        return tree
    # POSIX: walk /proc
    cur = int(pid)
    for _ in range(64):
        try:
            status = Path(f"/proc/{cur}/status").read_text(encoding="utf-8", errors="replace")
        except OSError:
            break
        parent = None
        for line in status.splitlines():
            if line.startswith("PPid:"):
                try:
                    parent = int(line.split(":", 1)[1].strip())
                except ValueError:
                    parent = None
                break
        if not parent or parent in tree or parent <= 0:
            break
        tree.add(parent)
        cur = parent
    return tree


def _parse_lock_pid(text: str) -> int | None:
    tokens = text.replace(",", " ").split()
    for i, tok in enumerate(tokens):
        up = tok.upper()
        if up.startswith("PID") and i + 1 < len(tokens):
            digits = "".join(ch for ch in tokens[i + 1] if ch.isdigit())
            if digits:
                return int(digits)
        if up.startswith("PID"):
            digits = "".join(ch for ch in tok if ch.isdigit())
            if digits:
                return int(digits)
    for tok in tokens:
        if tok.isdigit():
            return int(tok)
    return None


def refresh_lock_block_reason(*, caller_pid: int | None = None) -> str:
    """Empty string if fetch is allowed; otherwise a human reason to abort.

    Allows: no lock, stale/dead PID, or lock owned by this PID / an ancestor
    in the same process tree (Daily → child pipeline → step1).
    """
    path = refresh_lock_path()
    if not path.is_file():
        return ""
    try:
        text = path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return "refresh.lock unreadable"
    if not text:
        return ""
    lock_pid = _parse_lock_pid(text)
    if lock_pid is None:
        # No PID → treat as busy if file is recent-ish; still block to be safe.
        return text or "refresh.lock present"
    if not _pid_alive(lock_pid):
        return ""
    me = int(caller_pid if caller_pid is not None else os.getpid())
    if lock_pid == me or lock_pid in _ancestor_pids(me) or me in _ancestor_pids(lock_pid):
        return ""
    return text


def prizepicks_fetch_gate_status(*, caller_pid: int | None = None) -> dict[str, Any]:
    """Machine-readable cooldown + refresh.lock gate (0 network calls)."""
    active, left = datadome_cooldown_active()
    lock_reason = refresh_lock_block_reason(caller_pid=caller_pid)
    ok = (not active) and (not lock_reason)
    reason = ""
    if active:
        reason = f"datadome_cooldown (~{left}s left)"
    elif lock_reason:
        reason = f"refresh.lock held ({lock_reason})"
    return {
        "ok": ok,
        "reason": reason,
        "cooldown_active": active,
        "cooldown_seconds_left": left,
        "lock_blocked": bool(lock_reason),
        "lock_reason": lock_reason,
        "stamp_path": str(_datadome_cooldown_path()),
        "lock_path": str(refresh_lock_path()),
    }


def assert_prizepicks_fetch_allowed(*, caller_pid: int | None = None) -> None:
    """Central pre-fetch gate: cooldown stamp + refresh.lock (process-tree aware).

    Call before ANY PrizePicks HTTP or CDP request. Raises PrizePicksFetchBlocked
    with 0 network calls when blocked.
    """
    status = prizepicks_fetch_gate_status(caller_pid=caller_pid)
    if status["ok"]:
        return
    if status["cooldown_active"]:
        left = int(status["cooldown_seconds_left"] or 0)
        raise PrizePicksFetchBlocked(
            f"DataDome cooldown active ({left}s left). "
            "Solve 'Access is temporarily restricted' in Chrome, then delete "
            "data/cache/pp_datadome_cooldown.stamp or wait it out."
        )
    raise PrizePicksFetchBlocked(
        f"refresh.lock held by another live process — skipping PrizePicks "
        f"({status['lock_reason']})"
    )


def assert_not_in_datadome_cooldown() -> None:
    """Back-compat alias — full fetch gate (cooldown + lock)."""
    assert_prizepicks_fetch_allowed()


def page_looks_datadome_blocked(page: Any, *, check_timeout_ms: int = 2500) -> bool:
    """True when captcha / 'Access is temporarily restricted' is up.

    Uses a short per-check timeout so geo.captcha-delivery.com never hangs a
    20-minute board evaluate.
    """
    try:
        url = (page.url or "").lower()
    except Exception:
        url = ""
    try:
        title = (page.title() or "").lower()
    except Exception:
        title = ""
    blob = f"{url} {title}"
    if (
        "access is temporarily restricted" in blob
        or "datadome" in blob
        or "geo.captcha-delivery.com" in blob
        or "captcha-delivery.com" in blob
    ):
        return True
    # Frame URLs (DataDome often injects captcha iframe while /board stays in the bar).
    try:
        for frame in list(getattr(page, "frames", []) or []):
            try:
                fu = (frame.url or "").lower()
            except Exception:
                continue
            if "geo.captcha-delivery.com" in fu or "captcha-delivery.com" in fu:
                return True
    except Exception:
        pass
    prev_timeout = None
    try:
        prev_timeout = getattr(page, "timeout", None)
    except Exception:
        prev_timeout = None
    try:
        try:
            page.set_default_timeout(int(check_timeout_ms))
        except Exception:
            pass
        # Cheap DOM sniff — avoid full content() on huge boards.
        txt = page.evaluate(
            """() => {
              const t = (document.body && document.body.innerText) || '';
              const html = (document.body && document.body.innerHTML) || '';
              return (t + ' ' + html).slice(0, 2000).toLowerCase();
            }"""
        )
    except Exception:
        return False
    finally:
        try:
            if prev_timeout:
                page.set_default_timeout(int(prev_timeout))
            else:
                page.set_default_timeout(10 * 60 * 1000)
        except Exception:
            pass
    blob2 = str(txt)
    return (
        "access is temporarily restricted" in blob2
        or "unusual activity from your device" in blob2
        or "automated (bot) activity" in blob2
        or "geo.captcha-delivery.com" in blob2
        or "captcha-delivery.com" in blob2
    )


def raise_if_datadome_blocked(page: Any, *, check_timeout_ms: int = 2500) -> None:
    if page_looks_datadome_blocked(page, check_timeout_ms=check_timeout_ms):
        mark_datadome_cooldown(minutes=240)
        raise PrizePicksFetchBlocked(
            "DataDome: captcha / Access is temporarily restricted on the PrizePicks tab. "
            "Stop navigating/league-hopping. Solve the challenge manually in Chrome, "
            "keep one /board tab open, then retry after the cooldown."
        )


def probe_cdp_attach(cdp_url: str, *, timeout_ms: int = 8_000) -> bool:
    """True only if Playwright can attach. json/version can succeed while connect hangs."""
    cdp = (cdp_url or "").strip()
    if not cdp:
        return False
    try:
        from playwright.sync_api import sync_playwright
    except Exception:
        return False
    browser = None
    try:
        with sync_playwright() as p:
            try:
                browser = p.chromium.connect_over_cdp(cdp, timeout=int(timeout_ms))
                return True
            finally:
                disconnect_cdp_browser(browser)
    except Exception:
        return False


def align_cdp_context_for_datadome(context: Any) -> None:
    try:
        context.grant_permissions(
            ["geolocation", "notifications"],
            origin="https://app.prizepicks.com",
        )
    except Exception:
        pass
    try:
        context.set_geolocation({"latitude": 33.7490, "longitude": -84.3880})
    except Exception:
        pass


def pick_cdp_warmed_page(context: Any, league_id: str | None = None) -> Any | None:
    """Prefer a healthy app.prizepicks.com tab. Never prefer /error or captcha pages.

    Does not call page.goto / page.reload — reuse whatever tab is already open.
    """
    try:
        pages = list(context.pages)
    except Exception:
        return None
    league_needle = f"league_id={league_id}" if league_id else ""
    scored: list[tuple[int, Any]] = []
    for pg in pages:
        try:
            url = (pg.url or "").lower()
        except Exception:
            continue
        if "prizepicks.com" not in url:
            continue
        # Hard-avoid error / captcha destinations when a better tab exists.
        if "/error" in url or "captcha-delivery.com" in url:
            score = -100
        else:
            score = 10 if "app.prizepicks.com" in url else 0
            if "/board" in url:
                score += 20
            if league_needle and league_needle in url:
                score += 50
        scored.append((score, pg))
    if not scored:
        return None
    scored.sort(key=lambda t: t[0], reverse=True)
    best_score, best = scored[0]
    if best_score < 0:
        return None
    return best


def cdp_board_ready(page: Any, league_id: str | None = None) -> bool:
    """True if this tab can run in-page fetch(). Any PP /board is enough — do not
    require league_id= in the URL (navigating leagues is what DataDome flags).
    """
    try:
        url = (page.url or "").lower()
    except Exception:
        return False
    if "app.prizepicks.com" not in url:
        return False
    if "/error" in url or "/login" in url:
        return False
    return "/board" in url or "prizepicks.com" in url


def preflight_pp_tab(page: Any, *, check_timeout_ms: int = 2500) -> None:
    """Fast gate before multi-page pulls (<3s): captcha / hard-block / logged-out.

    On captcha or hard block: stamps ``pp_datadome_cooldown.stamp`` and raises.
    Does not navigate or reload the SPA.
    """
    try:
        url = (page.url or "").lower()
    except Exception:
        url = ""
    if "/login" in url or "signin" in url:
        raise PrizePicksFetchBlocked(
            "PrizePicks tab looks logged out (/login). Sign in manually in CDP Chrome, "
            "open /board, then retry. No cooldown stamp (session, not DataDome)."
        )
    if "/error" in url:
        mark_datadome_cooldown(minutes=240, detail="preflight_error_url")
        raise PrizePicksFetchBlocked(
            "PrizePicks tab is on /error (hard block). Cooldown stamped; do not fetch."
        )
    raise_if_datadome_blocked(page, check_timeout_ms=check_timeout_ms)
    # Explicit captcha iframe probe (DataDome often keeps /board in the bar).
    try:
        has_iframe = page.evaluate(
            """() => !!document.querySelector(
              'iframe[src*="captcha-delivery"], iframe[src*="datadome"]'
            )"""
        )
    except Exception:
        has_iframe = False
    if has_iframe:
        mark_datadome_cooldown(minutes=240, detail="preflight_captcha_iframe")
        raise PrizePicksFetchBlocked(
            "DataDome captcha iframe present. Cooldown stamped; solve manually, then retry."
        )


def fetch_projections_inpage(
    page: Any,
    league_id: str,
    *,
    per_page: int = 250,
    request_timeout_ms: int = 25_000,
    max_pages: int = 20,
) -> tuple[list[dict], list[dict], int, str]:
    """In-page fetch for one league_id. Returns (data, included, status, url).

    Merges pregame (in_game=false) and live (in_game=true) boards and paginates
    each. Returning the first non-empty URL used to drop FG/FT/2PT markets that
    only exist on the pregame board after Popular/core stats.
    """
    try:
        assert_prizepicks_fetch_allowed()
    except PrizePicksFetchBlocked as exc:
        print(f"  [PP gate] {exc}")
        return [], [], 403, "datadome-cooldown"
    # Instant preflight (<3s): captcha iframe / /error / logged-out — stamp + abort.
    try:
        preflight_pp_tab(page, check_timeout_ms=2500)
    except PrizePicksFetchBlocked as exc:
        print(f"  [PP gate] {exc}")
        return [], [], 403, "datadome-captcha"
    # 2–4s page gaps (same band as line_tracker Pace) — 350ms was a burst signature.
    page_gap_min_ms = 2000
    page_gap_max_ms = 4000
    # Playwright evaluate wall: NBA family keeps 10m; other leagues 120s so a
    # stuck/captcha tab cannot hold the refresh lock for the old 10m default.
    eval_ms = board_eval_timeout_ms(league_id)
    try:
        page.set_default_timeout(int(eval_ms))
    except Exception:
        pass
    try:
        payload = page.evaluate(
            """async ({ leagueId, perPage, timeoutMs, maxPages, pageGapMinMs, pageGapMaxMs }) => {
                const hdrs = () => ({
                    "accept": "application/json, text/plain, */*",
                    "accept-language": (navigator.languages && navigator.languages.length)
                        ? navigator.languages.join(",") : "en-US,en;q=0.9",
                    "referer": window.location.href,
                    "x-requested-with": "XMLHttpRequest",
                });
                const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
                const fetchJson = async (url) => {
                    const ctrl = new AbortController();
                    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
                    try {
                        const r = await fetch(url, {
                            credentials: "include",
                            headers: hdrs(),
                            mode: "cors",
                            signal: ctrl.signal,
                        });
                        clearTimeout(timer);
                        const rawText = await r.text();
                        if (!r.ok) {
                            return {
                                ok: false,
                                status: r.status,
                                data: [],
                                included: [],
                                url,
                                bodySnip: String(rawText || "").slice(0, 200),
                            };
                        }
                        let j = null;
                        try { j = JSON.parse(rawText); }
                        catch (e) {
                            return {
                                ok: false,
                                status: r.status || 0,
                                data: [],
                                included: [],
                                url,
                                bodySnip: String(rawText || "").slice(0, 200),
                                error: "non_json_response",
                            };
                        }
                        return {
                            ok: true,
                            status: r.status,
                            data: Array.isArray(j?.data) ? j.data : [],
                            included: Array.isArray(j?.included) ? j.included : [],
                            url,
                        };
                    } catch (e) {
                        clearTimeout(timer);
                        return { ok: false, status: 0, data: [], included: [], url, error: String(e) };
                    }
                };

                const seen = new Set();
                const allData = [];
                const allIncluded = [];
                let lastStatus = 0;
                let lastUrl = '';
                let lastBodySnip = '';
                let lastError = '';
                let requestCount = 0;
                // Pregame first: FG Made/Attempted, FT, 2PT live on in_game=false.
                const flags = ["false", "true"];
                outer:
                for (const inGame of flags) {
                    for (let pageNum = 1; pageNum <= maxPages; pageNum++) {
                        if (requestCount > 0) {
                            const span = Math.max(0, Number(pageGapMaxMs) - Number(pageGapMinMs));
                            const gap = Number(pageGapMinMs) + Math.floor(Math.random() * (span + 1));
                            await sleep(gap);
                        }
                        requestCount += 1;
                        const url = `https://api.prizepicks.com/projections?league_id=${leagueId}`
                            + `&per_page=${perPage}&single_stat=true&in_game=${inGame}`
                            + `&game_mode=pickem&page=${pageNum}&page[number]=${pageNum}`
                            + `&page[size]=${perPage}`;
                        const res = await fetchJson(url);
                        lastStatus = res.status || lastStatus;
                        lastUrl = res.url || lastUrl;
                        lastBodySnip = res.bodySnip || lastBodySnip;
                        lastError = res.error || lastError;
                        // Stop immediately on auth / block / non-JSON — do not keep paging.
                        if (!res.ok) {
                            break outer;
                        }
                        const data = res.data || [];
                        const included = res.included || [];
                        let added = 0;
                        for (const row of data) {
                            const id = row && row.id != null ? String(row.id) : '';
                            if (!id || seen.has(id)) continue;
                            seen.add(id);
                            allData.push(row);
                            added += 1;
                        }
                        for (const obj of included) allIncluded.push(obj);
                        if (data.length === 0 || added === 0) break;
                        if (data.length < perPage) break;
                    }
                }
                return {
                    data: allData,
                    included: allIncluded,
                    status: lastStatus || (allData.length ? 200 : 0),
                    url: lastUrl,
                    bodySnip: lastBodySnip,
                    error: lastError,
                };
            }""",
            {
                "leagueId": str(league_id),
                "perPage": int(per_page),
                "timeoutMs": int(request_timeout_ms),
                "maxPages": int(max_pages),
                "pageGapMinMs": int(page_gap_min_ms),
                "pageGapMaxMs": int(page_gap_max_ms),
            },
        )
    except Exception as exc:
        # Stuck tab / captcha / dead CDP — stamp cooldown so the parent run stops Chrome traffic.
        msg = f"{type(exc).__name__}: {exc}"
        print(f"  [PP inpage] evaluate failed league={league_id} wall={eval_ms}ms ({msg})")
        mark_datadome_cooldown(
            minutes=240,
            detail=f"inpage_eval_timeout_league_{league_id}",
        )
        return [], [], 403, f"inpage-eval-failed:{msg[:120]}"
    data = list((payload or {}).get("data") or [])
    included = list((payload or {}).get("included") or [])
    status = int((payload or {}).get("status") or 0)
    url = str((payload or {}).get("url") or "")
    body_snip = str((payload or {}).get("bodySnip") or "")[:200]
    err_tag = str((payload or {}).get("error") or "")
    if status in (401, 403, 429) or err_tag == "non_json_response":
        kind = {
            401: "session_or_login_expired",
            403: "datadome_or_forbidden",
            429: "datadome_or_rate_limit",
        }.get(status, "non_json_or_unknown")
        print(
            f"  [PP inpage] stop status={status} kind={kind} "
            f"body={body_snip!r} err={err_tag or '-'}"
        )
        try:
            log_pp_403(
                league_id=league_id,
                path=url,
                status=status or 403,
                requests_before=None,
                detail=f"inpage_projections:{kind}:{body_snip[:120]}",
            )
        except Exception:
            pass
        mark_datadome_cooldown(
            minutes=240,
            detail=f"inpage_status_{status or 'bad'}_league_{league_id}_{kind}",
        )
        if status == 0:
            status = 403
    return data, included, status, url


def projection_counts_from_leagues_payload(body: Any) -> dict[str, int]:
    """Map PrizePicks league id -> projections_count. Unknown shape returns {}."""
    rows: list = []
    if isinstance(body, dict):
        raw = body.get("data") or body.get("leagues") or []
        rows = raw if isinstance(raw, list) else []
    elif isinstance(body, list):
        rows = body
    out: dict[str, int] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        attrs = row.get("attributes") if isinstance(row.get("attributes"), dict) else row
        lid = str(row.get("id") or (attrs or {}).get("id") or "").strip()
        raw_n = None
        if isinstance(attrs, dict):
            for key in ("projections_count", "projection_count", "projectionsCount"):
                if attrs.get(key) is not None:
                    raw_n = attrs.get(key)
                    break
        if not lid or raw_n is None:
            continue
        try:
            out[lid] = int(raw_n)
        except (TypeError, ValueError):
            continue
    return out


def fetch_league_projection_counts_inpage(page: Any) -> dict[str, int]:
    """One in-page GET /leagues. Empty dict means 'do not skip boards'."""
    try:
        raw = page.evaluate(
            """async () => {
                const ctrl = new AbortController();
                const timer = setTimeout(() => ctrl.abort(), 12000);
                try {
                    const r = await fetch("https://api.prizepicks.com/leagues", {
                        credentials: "include",
                        signal: ctrl.signal,
                        headers: {
                            "accept": "application/json",
                            "referer": window.location.href,
                            "x-requested-with": "XMLHttpRequest",
                        },
                    });
                    let body = null;
                    try { body = await r.json(); } catch (e) { body = null; }
                    return { status: r.status, body };
                } finally {
                    clearTimeout(timer);
                }
            }"""
        )
    except Exception as exc:
        print(f"  [leagues] count lookup failed ({type(exc).__name__}: {exc}) — fetching every board")
        return {}
    status = int((raw or {}).get("status") or 0)
    if status in (401, 403, 429):
        mark_datadome_cooldown(minutes=240)
    counts = projection_counts_from_leagues_payload((raw or {}).get("body"))
    if status != 200 or not counts or not any(n > 0 for n in counts.values()):
        print(f"  [leagues] count lookup status={status} leagues={len(counts)} — fetching every board")
        return {}
    print(f"  [leagues] projection counts for {len(counts)} leagues")
    return counts


def league_projection_counts_via_cdp(cdp_url: str, *, timeout_ms: int = 15_000) -> dict[str, int]:
    """Attach once and read /leagues. Does not open a new PrizePicks tab."""
    from playwright.sync_api import sync_playwright

    cdp = (cdp_url or "").strip()
    if not cdp:
        return {}
    browser = None
    with sync_playwright() as p:
        try:
            browser = connect_over_cdp(p, cdp, timeout_ms=timeout_ms)
            if not browser.contexts:
                return {}
            context = browser.contexts[0]
            page = pick_cdp_warmed_page(context)
            if page is None or not cdp_board_ready(page):
                print("  [leagues] no warmed PrizePicks tab — fetching every board")
                return {}
            try:
                preflight_pp_tab(page, check_timeout_ms=2500)
            except PrizePicksFetchBlocked as exc:
                print(f"  [leagues] preflight blocked ({exc})")
                return {}
            return fetch_league_projection_counts_inpage(page)
        finally:
            # Detach Playwright CDP client only — never kill the persistent Chrome.
            disconnect_cdp_browser(browser)


def _league_counts_cache_path() -> Path:
    return Path(__file__).resolve().parents[1] / "data" / "cache" / "pp_league_counts.json"


def read_shared_league_counts(max_age_s: int = 7200) -> dict[str, int] | None:
    """Return this window's /leagues counts, or None when missing, stale, or empty."""
    import json
    import time

    path = _league_counts_cache_path()
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        age = time.time() - float(payload.get("saved_at") or 0)
        raw = payload.get("counts") or {}
        if age > max_age_s or not isinstance(raw, dict) or not raw:
            return None
        counts = {str(k): int(v) for k, v in raw.items()}
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        return None
    if not counts or not any(n > 0 for n in counts.values()):
        return None
    return counts


def shared_league_count(league_id: str | int | None, *, max_age_s: int = 7200) -> int | None:
    """Projection count for one league from the shared /leagues cache.

    Returns None when the cache is missing/stale or the league id is unknown
    (callers must fail open and fetch). Returns 0 when /leagues reported empty.
    """
    lid = str(league_id or "").strip()
    if not lid:
        return None
    counts = read_shared_league_counts(max_age_s=max_age_s)
    if not counts or lid not in counts:
        return None
    try:
        return int(counts[lid])
    except (TypeError, ValueError):
        return None


def write_shared_league_counts(counts: dict[str, int]) -> None:
    import json
    import time

    if not counts or not any(int(n) > 0 for n in counts.values()):
        return
    path = _league_counts_cache_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"saved_at": time.time(), "counts": {str(k): int(v) for k, v in counts.items()}}),
        encoding="utf-8",
    )


def shared_league_counts(cdp_url: str = "", page: Any = None) -> dict[str, int]:
    """One /leagues read per window, shared across board processes.

    A missing, failed, or empty read returns {} so callers fetch every board.
    A real zero for a league is a skip. Do not treat {} as 'every league is empty'.
    """
    cached = read_shared_league_counts()
    if cached:
        print(
            f"  [leagues] shared projection counts ({len(cached)} leagues, "
            "file age under 2h, no extra /leagues call)"
        )
        return cached
    counts: dict[str, int] = {}
    if page is not None:
        counts = fetch_league_projection_counts_inpage(page)
    elif (cdp_url or "").strip():
        counts = league_projection_counts_via_cdp(cdp_url)
    if counts:
        write_shared_league_counts(counts)
    return counts


def session_fetch_projections(
    league_id: str,
    *,
    cdp_url: str = "",
    playwright: bool = False,
    per_page: int = 250,
    attach_timeout_ms: int = 30_000,
    request_timeout_ms: int = 25_000,
    max_pages: int = 20,
) -> tuple[list[dict], list[dict], int]:
    """Fetch one league via warmed CDP Chrome, or a launched Playwright Chromium.

    Pipeline contract: HTTP first (caller), then this with cdp_url, then playwright=True.
    Returns (data, included, http_status).

    Default: CDP requires a human-opened PrizePicks tab already on /board (any
    league). We pull other leagues via in-page fetch() — no tab open, no league hop.
    """
    from playwright.sync_api import sync_playwright

    lid = str(league_id).strip()
    cdp = (cdp_url or "").strip()
    if not cdp and not playwright:
        raise ValueError("session_fetch_projections requires cdp_url or playwright=True")

    assert_prizepicks_fetch_allowed()

    browser = None
    opened_new = False
    launched = False
    with sync_playwright() as p:
        try:
            if cdp:
                browser = connect_over_cdp(p, cdp, timeout_ms=attach_timeout_ms)
                if not browser.contexts:
                    raise RuntimeError(
                        "CDP browser has no contexts; start Chrome with --remote-debugging-port."
                    )
                context = browser.contexts[0]
                align_cdp_context_for_datadome(context)
                page = pick_cdp_warmed_page(context, lid)
                if page is not None:
                    # Reuse the live SPA tab — never reload/goto unless navigate override.
                    print(f"  Reusing warmed PP tab: {page.url}")
                elif allow_pp_new_tab():
                    page = context.new_page()
                    opened_new = True
                    print("  No warmed PP tab — opened new page (PROPORACLE_PP_ALLOW_NEW_TAB=1).")
                else:
                    raise RuntimeError(
                        "No warmed PrizePicks tab. Open app.prizepicks.com/board in the "
                        "CDP Chrome window (any league), solve any challenge, then retry. "
                        "Refusing to open a new tab (trips DataDome)."
                    )
            else:
                launched = True
                browser = p.chromium.launch(headless=False)
                context = browser.new_context()
                align_cdp_context_for_datadome(context)
                page = context.new_page()
                opened_new = True
                print("  [playwright] launched Chromium for PrizePicks board fetch")

            # NBA family keeps a long evaluate wall; other leagues use 120s.
            _board_eval_timeout_ms = board_eval_timeout_ms(lid)
            page.set_default_timeout(
                max(_board_eval_timeout_ms, int(request_timeout_ms) + 5_000)
            )
            preflight_pp_tab(page)

            if not cdp_board_ready(page, lid):
                if allow_pp_navigate():
                    # Last resort only — league hops are a known DataDome trigger.
                    board_url = "https://app.prizepicks.com/board"
                    print(
                        f"  [WARN] navigating to {board_url} (no league_id) — "
                        "PROPORACLE_PP_ALLOW_NAVIGATE=1"
                    )
                    page.goto(
                        "https://app.prizepicks.com/",
                        wait_until="domcontentloaded",
                        timeout=30_000,
                    )
                    page.wait_for_timeout(2000)
                    page.goto(board_url, wait_until="domcontentloaded", timeout=30_000)
                    page.wait_for_timeout(3000)
                    preflight_pp_tab(page)
                else:
                    raise RuntimeError(
                        "PrizePicks tab is not on /board. Click Board in the CDP Chrome "
                        "(do not automate league_id hops). "
                        "Refusing navigate to protect DataDome."
                    )
            else:
                try:
                    page.bring_to_front()
                except Exception:
                    pass
                # No page.reload() — keep the warm SPA session.

            data, included, status, url = fetch_projections_inpage(
                page,
                lid,
                per_page=per_page,
                request_timeout_ms=request_timeout_ms,
                max_pages=max_pages,
            )
            if status in (403, 401, 429):
                mark_datadome_cooldown(minutes=240)
            print(f"  [PP session] league_id={lid} status={status} rows={len(data)} url={url}")
            return data, included, status
        finally:
            pg = locals().get("page")
            if opened_new and not launched and pg is not None:
                try:
                    pg.close()
                except Exception:
                    pass
            if launched:
                try:
                    if browser is not None:
                        browser.close()
                except Exception:
                    pass
            elif cdp:
                # Attach path: detach Playwright only; leave Chrome + PP tab running.
                disconnect_cdp_browser(browser)
