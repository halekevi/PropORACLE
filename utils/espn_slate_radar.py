"""Observe-only ESPN D+1 slate radar (no PrizePicks, no refetch triggers).

Compares ESPN scoreboard(s) against already-saved local PrizePicks step1
boards under ``outputs/<date>/<sport>/``.

Official empty-versus-blocked rule
----------------------------------
If ESPN shows games for the slate date and the local board is absent/empty,
status is ``failed`` (soft failure / blocked-or-empty fetch) — never
``off_slate`` / no_slate. ``off_slate`` is reserved for ESPN=0 with no
on-date board games.
"""
from __future__ import annotations

import csv
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.request import Request, urlopen

from utils.eastern_slate_date import ET

_REPO = Path(__file__).resolve().parents[1]
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

# Active team sports for the radar (period boards share the full-game board).
RADAR_SPORTS: tuple[str, ...] = (
    "NBA",
    "NHL",
    "NFL",
    "CFB",
    "CBB",
    "WCBB",
    "SOCCER",
)

# ESPN site.v2 path segment (one scoreboard URL per non-soccer sport).
ESPN_SCOREBOARD_PATH: dict[str, str] = {
    "NBA": "basketball/nba",
    "NHL": "hockey/nhl",
    "NFL": "football/nfl",
    "CFB": "football/college-football",
    "CBB": "basketball/mens-college-basketball",
    "WCBB": "basketball/womens-college-basketball",
}

# PrizePicks soccer spans many leagues; probe this set under one SOCCER row.
# Mirrors the frequent boards in fetch_actuals.SOCCER_LEAGUES (core + cups).
SOCCER_PROBE_LEAGUES: tuple[str, ...] = (
    "eng.1",
    "eng.2",
    "eng.league_cup",
    "esp.1",
    "ger.1",
    "ita.1",
    "fra.1",
    "ned.1",
    "por.1",
    "sco.1",
    "usa.1",
    "mex.1",
    "arg.1",
    "bra.1",
    "ksa.1",
    "uefa.champions",
    "uefa.europa",
    "conmebol.libertadores",
    "conmebol.sudamericana",
    "fifa.world",
)

STEP1_CANDIDATES: dict[str, tuple[str, ...]] = {
    "NBA": ("nba/step1_pp_props_today.csv", "nba/step1_nba_props.csv"),
    "NHL": ("nhl/step1_nhl_props.csv",),
    "NFL": ("nfl/step1_pp_props_today.csv",),
    "CFB": ("cfb/step1_cfb.csv", "cfb/step1_pp_props_today.csv"),
    "CBB": ("cbb/step1_cbb.csv",),
    "WCBB": ("wcbb/step1_wcbb.csv",),
    "SOCCER": ("soccer/step1_soccer_props.csv",),
}

FetchFn = Callable[[str, str], dict[str, Any]]


@dataclass
class HttpBudget:
    """Cap ESPN GETs per sport key.

    Most sports: 1. Soccer: one GET per probe league (still one SOCCER row).
    """

    max_per_sport: int = 1
    overrides: dict[str, int] = field(default_factory=dict)
    counts: dict[str, int] = field(default_factory=dict)

    def limit_for(self, sport: str) -> int:
        key = str(sport or "").upper()
        if key in self.overrides:
            return int(self.overrides[key])
        return int(self.max_per_sport)

    def allow(self, sport: str) -> bool:
        key = str(sport or "").upper()
        n = int(self.counts.get(key, 0))
        if n >= self.limit_for(key):
            return False
        self.counts[key] = n + 1
        return True

    def total_calls(self) -> int:
        return int(sum(self.counts.values()))


def _http_json(url: str, *, timeout: float = 12.0) -> dict[str, Any]:
    req = Request(url, headers={"User-Agent": _UA, "Accept": "application/json"})
    with urlopen(req, timeout=timeout) as resp:  # noqa: S310 — ESPN public scoreboard
        return json.loads(resp.read().decode("utf-8", errors="replace") or "{}")


def fetch_espn_scoreboard(
    path: str,
    day: str,
    *,
    sport: str,
    budget: HttpBudget,
    timeout: float = 12.0,
    http_get: Callable[[str], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """One scoreboard request for ``sport`` (enforced by ``budget``)."""
    key = str(sport or "").upper()
    if not budget.allow(key):
        raise RuntimeError(f"espn_call_budget_exceeded:{key}")
    ymd = str(day or "").replace("-", "")[:8]
    # College slates are large; still a single page request.
    # CBB/WCBB default scoreboard is "featured" only (~4–15 games). groups=50
    # is ESPN Division I and matches utils/cbb_opp_fill.py — without it the
    # radar undercounts vs PrizePicks and can mark incomplete boards complete.
    # Do NOT pass groups=50 for CFB (dated football scoreboards treat it as a
    # tiny subset filter).
    limit = 300 if key in {"CFB", "CBB", "WCBB"} else 100
    qs = f"dates={ymd}&limit={limit}"
    if key in {"CBB", "WCBB"}:
        qs = f"{qs}&groups=50"
    url = (
        f"https://site.api.espn.com/apis/site/v2/sports/{path}"
        f"/scoreboard?{qs}"
    )
    getter = http_get or (lambda u: _http_json(u, timeout=timeout))
    return getter(url)


def parse_espn_games(payload: dict[str, Any]) -> tuple[int, str | None, list[dict[str, Any]]]:
    """Return (n_games, first_tipoff_iso_et, game summaries)."""
    events = payload.get("events") if isinstance(payload, dict) else None
    if not isinstance(events, list):
        return 0, None, []
    games: list[dict[str, Any]] = []
    tips: list[datetime] = []
    for ev in events:
        if not isinstance(ev, dict):
            continue
        name = str(ev.get("name") or ev.get("shortName") or "").strip()
        raw_start = ""
        comps = ev.get("competitions") or []
        if isinstance(comps, list) and comps and isinstance(comps[0], dict):
            raw_start = str(comps[0].get("date") or "")
        if not raw_start:
            raw_start = str(ev.get("date") or "")
        tip_et: str | None = None
        try:
            if raw_start:
                dt = datetime.fromisoformat(raw_start.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                local = dt.astimezone(ET)
                tips.append(local)
                tip_et = local.isoformat()
        except Exception:
            tip_et = raw_start or None
        games.append({"name": name, "start": tip_et})
    first = min(tips).isoformat() if tips else None
    return len(games), first, games


def _norm_team(s: object) -> str:
    t = re.sub(r"[^A-Z0-9]+", "", str(s or "").upper())
    return t


def _row_event_date(rec: dict[str, Any], slate: str) -> str:
    """Best ET calendar date for a board row (game_date / board_date / start_time)."""
    for key in ("game_date", "board_date", "Game Date"):
        gd = str(rec.get(key) or "").strip()[:10]
        if len(gd) == 10 and gd[4] == "-" and gd[7] == "-":
            return gd
    raw = str(rec.get("start_time") or rec.get("start") or "").strip()
    if not raw:
        return ""
    try:
        # PrizePicks often stores UTC ISO; convert to ET calendar day.
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            # Naive timestamps from PP are usually UTC-ish ISO without Z — treat as UTC.
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(ET).date().isoformat()
    except Exception:
        return raw[:10] if len(raw) >= 10 else ""


def find_step1_path(root: Path, slate: str, sport: str) -> Path | None:
    rels = STEP1_CANDIDATES.get(str(sport).upper(), ())
    out_root = root / "outputs" / str(slate)[:10]
    for rel in rels:
        p = out_root / rel
        if p.is_file() and p.stat().st_size > 32:
            return p
    # Fallback: any step1*.csv under sport folder.
    folder = out_root / str(sport).lower()
    if folder.is_dir():
        hits = sorted(folder.glob("step1*.csv"), key=lambda x: -x.stat().st_size)
        for h in hits:
            if h.stat().st_size > 32:
                return h
    return None


def _slate_neighbor_dates(slate: str, *, back: int = 2, forward: int = 0) -> list[str]:
    """Folder dates to scan for multi-day boards (CFB day-ahead holds D+N tips)."""
    day = str(slate)[:10]
    out = [day]
    try:
        base = datetime.strptime(day, "%Y-%m-%d").date()
    except ValueError:
        return out
    for i in range(1, max(0, int(back)) + 1):
        out.append((base - timedelta(days=i)).isoformat())
    for i in range(1, max(0, int(forward)) + 1):
        out.append((base + timedelta(days=i)).isoformat())
    return out


def find_step1_paths_for_slate(root: Path, slate: str, sport: str) -> list[Path]:
    """Step1 candidates across neighboring output folders, keyed by game tip not folder."""
    seen: set[str] = set()
    paths: list[Path] = []
    # CFB/CFB-like boards often live under D-1 while holding D tips.
    # Soccer is a same-day board. Scanning D-1 pulled yesterday's rows into
    # today's radar (2026-12-23 showed 24 rows from the Dec 22 file).
    sport_u = str(sport).upper()
    if sport_u in {"CFB", "CFB1H"}:
        back = 2
    elif sport_u == "SOCCER":
        back = 0
    else:
        back = 1
    for day in _slate_neighbor_dates(slate, back=back, forward=0):
        p = find_step1_path(root, day, sport)
        if p is None:
            continue
        key = str(p.resolve()).lower()
        if key in seen:
            continue
        seen.add(key)
        paths.append(p)
    return paths


def load_pp_board_summary(
    root: Path,
    slate: str,
    sport: str,
) -> dict[str, Any]:
    """Read local step1 only — never calls PrizePicks.

    Counts games by tip/game_date matching ``slate``, scanning neighboring
    ``outputs/<folder>/`` trees so CFB day-ahead files under D-1 still count
    for slate D.
    """
    paths = find_step1_paths_for_slate(root, slate, sport)
    if not paths:
        return {
            "pp_board_path": None,
            "pp_board_rows": 0,
            "pp_board_games_found": 0,
            "pp_board_games_other_dates": 0,
            "pp_other_dates": [],
            "pp_game_keys": [],
            "board_present": False,
            "pp_board_paths_scanned": [],
        }
    rows = 0
    keys: set[str] = set()
    other_keys: set[str] = set()
    other_dates: set[str] = set()
    slate_day = str(slate)[:10]
    best_path: Path | None = None
    best_on_slate = -1
    scanned: list[str] = []
    for path in paths:
        scanned.append(str(path.relative_to(root)).replace("\\", "/"))
        local_on_slate = 0
        with path.open(newline="", encoding="utf-8", errors="replace") as fh:
            reader = csv.DictReader(fh)
            for rec in reader:
                rows += 1
                gid = str(rec.get("pp_game_id") or rec.get("game_id") or "").strip()
                team = _norm_team(
                    rec.get("team") or rec.get("pp_team") or rec.get("pp_home_team")
                )
                opp = _norm_team(
                    rec.get("opp_team")
                    or rec.get("pp_opp_team")
                    or rec.get("pp_away_team")
                )
                if gid:
                    key = f"id:{gid}"
                elif team and opp:
                    key = f"pair:{'|'.join(sorted([team, opp]))}"
                elif team:
                    key = f"team:{team}"
                else:
                    key = ""
                event_day = _row_event_date(rec, slate_day)
                if event_day and event_day != slate_day:
                    other_dates.add(event_day)
                    if key:
                        other_keys.add(key)
                    continue
                if not event_day:
                    # Undated rows do not count as on-slate when dated tips exist elsewhere.
                    continue
                if key:
                    keys.add(key)
                    local_on_slate += 1
        if local_on_slate > best_on_slate:
            best_on_slate = local_on_slate
            best_path = path
    return {
        "pp_board_path": (
            str(best_path.relative_to(root)).replace("\\", "/") if best_path else scanned[0]
        ),
        "pp_board_rows": rows,
        "pp_board_games_found": len(keys),
        "pp_board_games_other_dates": len(other_keys),
        "pp_other_dates": sorted(other_dates)[:12],
        "pp_game_keys": sorted(keys)[:80],
        # Present when we found on-slate games, even if the file lives under D-1.
        "board_present": len(keys) > 0,
        "pp_board_paths_scanned": scanned,
    }


def classify_status(
    *,
    espn_games: int,
    pp_games: int,
    board_present: bool,
    pp_games_other_dates: int = 0,
    fetch_error: str = "",
) -> tuple[str, str]:
    """Return (status, mismatch_flag).

    ESPN > 0 and board empty/absent → ``failed`` (not off_slate / no_slate).
    ESPN = 0 with board games only on other dates → ``off_slate`` (not partial).
    """
    if fetch_error:
        return "espn_fetch_error", fetch_error
    # Multi-day boards (CFB) often sit under another folder date with only
    # future tips for this slate — that is off_slate, not a missing board.
    if espn_games <= 0 and pp_games <= 0 and pp_games_other_dates > 0:
        return (
            "off_slate",
            f"espn=0 board_games_on_other_dates={pp_games_other_dates}",
        )
    if espn_games <= 0 and not board_present:
        return "off_slate", "espn=0 board=absent"
    if espn_games <= 0 and board_present and pp_games <= 0:
        return "off_slate", "espn=0 board_empty"
    if espn_games <= 0 and pp_games > 0:
        return "partial", f"espn=0 vs board={pp_games}"
    # Board rows exist, but every tip is on another date. Those games are not
    # posted for this slate yet — not a failed fetch and not a refill.
    if espn_games > 0 and pp_games <= 0 and pp_games_other_dates > 0:
        return (
            "not_posted_yet",
            f"espn={espn_games} vs board=0 other_dates={pp_games_other_dates}",
        )
    # Official rule: ESPN has games + empty/absent board = failed (soft miss).
    if espn_games > 0 and not board_present:
        return "failed", f"espn={espn_games} vs board=absent"
    if espn_games > 0 and pp_games <= 0:
        return "failed", f"espn={espn_games} vs board=0"
    if espn_games == pp_games:
        return "complete", f"espn={espn_games} vs board={pp_games}"
    if abs(espn_games - pp_games) <= 1:
        return "partial", f"espn={espn_games} vs board={pp_games} -> near_match"
    if espn_games > pp_games:
        return "partial", f"espn={espn_games} vs board={pp_games} -> partial_or_skipped_games"
    return "partial", f"espn={espn_games} vs board={pp_games} -> board_extra_or_alias"


def _merge_first_tip(a: str | None, b: str | None) -> str | None:
    if not a:
        return b
    if not b:
        return a
    return a if a <= b else b


def scan_soccer(
    root: Path,
    slate: str,
    *,
    budget: HttpBudget,
    timeout: float = 12.0,
    http_get: Callable[[str], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Multi-league ESPN probe under a single SOCCER row."""
    sp = "SOCCER"
    pp = load_pp_board_summary(root, slate, sp)
    rec: dict[str, Any] = {
        "date": str(slate)[:10],
        "sport": sp,
        "espn_path": "soccer/*",
        "espn_leagues_probed": [],
        "espn_leagues_with_games": [],
        "espn_games_expected": 0,
        "espn_first_tipoff": None,
        "espn_games": [],
        "pp_board_games_found": int(pp["pp_board_games_found"]),
        "pp_board_games_other_dates": int(pp.get("pp_board_games_other_dates") or 0),
        "pp_other_dates": list(pp.get("pp_other_dates") or []),
        "pp_board_rows": int(pp["pp_board_rows"]),
        "pp_board_path": pp.get("pp_board_path"),
        "status": "failed",
        "mismatch_flag": "",
        "notes": [
            f"soccer_probe_leagues={len(SOCCER_PROBE_LEAGUES)} "
            "(multi-league under one SOCCER row)"
        ],
        "espn_http_calls": 0,
    }
    calls_before = int(budget.counts.get(sp, 0))
    fetch_errs: list[str] = []
    total_n = 0
    first: str | None = None
    games_out: list[dict[str, Any]] = []
    probed: list[str] = []
    with_games: list[str] = []

    for league in SOCCER_PROBE_LEAGUES:
        path = f"soccer/{league}"
        probed.append(league)
        try:
            payload = fetch_espn_scoreboard(
                path,
                slate,
                sport=sp,
                budget=budget,
                timeout=timeout,
                http_get=http_get,
            )
        except Exception as exc:
            fetch_errs.append(f"{league}:{exc}")
            continue
        n, tip, games = parse_espn_games(payload)
        if n > 0:
            with_games.append(league)
            total_n += n
            first = _merge_first_tip(first, tip)
            for g in games:
                g2 = dict(g)
                g2["league"] = league
                games_out.append(g2)

    calls_after = int(budget.counts.get(sp, 0))
    rec["espn_http_calls"] = max(0, calls_after - calls_before)
    rec["espn_leagues_probed"] = probed
    rec["espn_leagues_with_games"] = with_games
    rec["espn_games_expected"] = int(total_n)
    rec["espn_first_tipoff"] = first
    rec["espn_games"] = games_out[:40]
    fetch_err = ""
    if total_n <= 0 and fetch_errs and not with_games:
        # All probes failed and no games seen → surface fetch error.
        fetch_err = f"fetch_failed:{fetch_errs[0]}"
    elif fetch_errs:
        rec["notes"].append(f"soccer_league_fetch_errors={len(fetch_errs)}")

    status, flag = classify_status(
        espn_games=total_n,
        pp_games=int(pp["pp_board_games_found"]),
        board_present=bool(pp["board_present"]),
        pp_games_other_dates=int(pp.get("pp_board_games_other_dates") or 0),
        fetch_error=fetch_err,
    )
    rec["status"] = status
    rec["mismatch_flag"] = flag
    if with_games:
        rec["notes"].append("leagues_with_games=" + ",".join(with_games))
    return rec


def scan_sport(
    root: Path,
    slate: str,
    sport: str,
    *,
    budget: HttpBudget,
    timeout: float = 12.0,
    http_get: Callable[[str], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    sp = str(sport).upper()
    if sp == "SOCCER":
        return scan_soccer(
            root, slate, budget=budget, timeout=timeout, http_get=http_get
        )

    path = ESPN_SCOREBOARD_PATH.get(sp)
    pp = load_pp_board_summary(root, slate, sp)
    rec: dict[str, Any] = {
        "date": str(slate)[:10],
        "sport": sp,
        "espn_path": path,
        "espn_games_expected": 0,
        "espn_first_tipoff": None,
        "espn_games": [],
        "pp_board_games_found": int(pp["pp_board_games_found"]),
        "pp_board_games_other_dates": int(pp.get("pp_board_games_other_dates") or 0),
        "pp_other_dates": list(pp.get("pp_other_dates") or []),
        "pp_board_rows": int(pp["pp_board_rows"]),
        "pp_board_path": pp.get("pp_board_path"),
        "status": "failed",
        "mismatch_flag": "",
        "notes": [],
        "espn_http_calls": 0,
    }
    if not path:
        rec["status"] = "unmapped_sport"
        rec["mismatch_flag"] = "no_espn_path"
        return rec

    calls_before = int(budget.counts.get(sp, 0))
    fetch_err = ""
    payload: dict[str, Any] = {}
    try:
        payload = fetch_espn_scoreboard(
            path,
            slate,
            sport=sp,
            budget=budget,
            timeout=timeout,
            http_get=http_get,
        )
    except Exception as exc:
        fetch_err = f"fetch_failed:{exc}"
    calls_after = int(budget.counts.get(sp, 0))
    rec["espn_http_calls"] = max(0, calls_after - calls_before)

    n, first, games = parse_espn_games(payload) if not fetch_err else (0, None, [])
    rec["espn_games_expected"] = int(n)
    rec["espn_first_tipoff"] = first
    rec["espn_games"] = games[:40]
    if int(pp.get("pp_board_games_other_dates") or 0) > 0 and int(pp["pp_board_games_found"]) == 0:
        rec["notes"].append(
            "board_dates_outside_slate="
            + ",".join(str(x) for x in (pp.get("pp_other_dates") or [])[:6])
        )
    status, flag = classify_status(
        espn_games=n,
        pp_games=int(pp["pp_board_games_found"]),
        board_present=bool(pp["board_present"]),
        pp_games_other_dates=int(pp.get("pp_board_games_other_dates") or 0),
        fetch_error=fetch_err,
    )
    rec["status"] = status
    rec["mismatch_flag"] = flag
    return rec


def run_radar(
    *,
    root: Path | None = None,
    slate: str | None = None,
    sports: list[str] | None = None,
    timeout: float = 12.0,
    http_get: Callable[[str], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    repo = Path(root) if root is not None else _REPO
    if not slate:
        # Default: Eastern tomorrow (D+1).
        slate = (datetime.now(ET).date() + timedelta(days=1)).isoformat()
    day = str(slate)[:10]
    # Preserve order; drop duplicate sport keys so we never burn a second ESPN call.
    raw_sports = [s.upper() for s in (sports or list(RADAR_SPORTS))]
    sport_list: list[str] = []
    seen: set[str] = set()
    for s in raw_sports:
        if s in seen:
            continue
        seen.add(s)
        sport_list.append(s)
    budget = HttpBudget(
        max_per_sport=1,
        overrides={"SOCCER": len(SOCCER_PROBE_LEAGUES)},
    )
    rows: list[dict[str, Any]] = []
    for sp in sport_list:
        rows.append(
            scan_sport(
                repo,
                day,
                sp,
                budget=budget,
                timeout=timeout,
                http_get=http_get,
            )
        )
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "date": day,
        "observe_only": True,
        "prizepicks_calls": 0,
        "espn_http_calls_total": budget.total_calls(),
        "espn_http_calls_by_sport": dict(budget.counts),
        "empty_vs_blocked_rule": (
            "espn_games>0 and board empty/absent => status=failed (not off_slate)"
        ),
        "sports": rows,
    }


def write_radar_report(payload: dict[str, Any], *, root: Path | None = None) -> Path:
    repo = Path(root) if root is not None else _REPO
    day = str(payload.get("date") or "")[:10]
    out_dir = repo / "data" / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"espn_slate_radar_{day}.json"
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    # Concise sidecar summary.
    lines = [
        f"ESPN slate radar {day}  espn_calls={payload.get('espn_http_calls_total')}  pp_calls=0",
    ]
    for row in payload.get("sports") or []:
        lines.append(
            f"  {row.get('sport')}: espn={row.get('espn_games_expected')} "
            f"board_games={row.get('pp_board_games_found')} rows={row.get('pp_board_rows')} "
            f"status={row.get('status')} ({row.get('mismatch_flag')})"
        )
    summary = out_dir / f"espn_slate_radar_{day}.txt"
    summary.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path
