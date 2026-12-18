"""Observe-only ESPN D+1 slate radar (no PrizePicks, no refetch triggers).

Compares one ESPN scoreboard page per sport against already-saved local
PrizePicks step1 boards under ``outputs/<date>/<sport>/``.
"""
from __future__ import annotations

import csv
import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.error import URLError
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

# ESPN site.v2 path segment (one scoreboard URL per sport per run).
ESPN_SCOREBOARD_PATH: dict[str, str] = {
    "NBA": "basketball/nba",
    "NHL": "hockey/nhl",
    "NFL": "football/nfl",
    "CFB": "football/college-football",
    "CBB": "basketball/mens-college-basketball",
    "WCBB": "basketball/womens-college-basketball",
    # Soccer has many league slugs; observe uses one lightweight probe league.
    "SOCCER": "soccer/eng.1",
}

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
    """Hard cap: at most one ESPN GET per sport key."""

    max_per_sport: int = 1
    counts: dict[str, int] = field(default_factory=dict)

    def allow(self, sport: str) -> bool:
        key = str(sport or "").upper()
        n = int(self.counts.get(key, 0))
        if n >= int(self.max_per_sport):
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
    limit = 300 if key in {"CFB", "CBB", "WCBB"} else 100
    url = (
        f"https://site.api.espn.com/apis/site/v2/sports/{path}"
        f"/scoreboard?dates={ymd}&limit={limit}"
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


def load_pp_board_summary(
    root: Path,
    slate: str,
    sport: str,
) -> dict[str, Any]:
    """Read local step1 only — never calls PrizePicks."""
    path = find_step1_path(root, slate, sport)
    if path is None:
        return {
            "pp_board_path": None,
            "pp_board_rows": 0,
            "pp_board_games_found": 0,
            "pp_game_keys": [],
            "board_present": False,
        }
    rows = 0
    keys: set[str] = set()
    with path.open(newline="", encoding="utf-8", errors="replace") as fh:
        reader = csv.DictReader(fh)
        for rec in reader:
            rows += 1
            # Prefer explicit game id; else team@opp.
            gid = str(rec.get("pp_game_id") or rec.get("game_id") or "").strip()
            team = _norm_team(rec.get("team") or rec.get("pp_home_team"))
            opp = _norm_team(rec.get("opp_team") or rec.get("pp_away_team"))
            # Filter to slate date when columns exist.
            gd = str(rec.get("game_date") or rec.get("board_date") or "").strip()[:10]
            if gd and gd != str(slate)[:10]:
                # Keep row count but don't count as on-slate game.
                continue
            if gid:
                keys.add(f"id:{gid}")
            elif team and opp:
                pair = "|".join(sorted([team, opp]))
                keys.add(f"pair:{pair}")
            elif team:
                keys.add(f"team:{team}")
    return {
        "pp_board_path": str(path.relative_to(root)).replace("\\", "/"),
        "pp_board_rows": rows,
        "pp_board_games_found": len(keys),
        "pp_game_keys": sorted(keys)[:80],
        "board_present": rows > 0,
    }


def classify_status(
    *,
    espn_games: int,
    pp_games: int,
    board_present: bool,
    fetch_error: str = "",
) -> tuple[str, str]:
    """Return (status, mismatch_flag)."""
    if fetch_error:
        return "espn_fetch_error", fetch_error
    if espn_games <= 0 and not board_present:
        return "off_slate", "espn=0 board=absent"
    if espn_games <= 0 and board_present and pp_games <= 0:
        return "off_slate", "espn=0 board_empty"
    if espn_games <= 0 and pp_games > 0:
        return "partial", f"espn=0 vs board={pp_games}"
    if espn_games > 0 and not board_present:
        return "missing_on_board", f"espn={espn_games} vs board=absent"
    if espn_games > 0 and pp_games <= 0:
        return "missing_on_board", f"espn={espn_games} vs board=0"
    if espn_games == pp_games:
        return "complete", f"espn={espn_games} vs board={pp_games}"
    if abs(espn_games - pp_games) <= 1:
        return "partial", f"espn={espn_games} vs board={pp_games} -> near_match"
    if espn_games > pp_games:
        return "partial", f"espn={espn_games} vs board={pp_games} -> partial_or_skipped_games"
    return "partial", f"espn={espn_games} vs board={pp_games} -> board_extra_or_alias"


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
        "pp_board_rows": int(pp["pp_board_rows"]),
        "pp_board_path": pp.get("pp_board_path"),
        "status": "missing_on_board",
        "mismatch_flag": "",
        "notes": [],
        "espn_http_calls": 0,
    }
    if sp == "SOCCER":
        rec["notes"].append("soccer_probe_league=eng.1 (single ESPN call; not full multi-league)")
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
    status, flag = classify_status(
        espn_games=n,
        pp_games=int(pp["pp_board_games_found"]),
        board_present=bool(pp["board_present"]),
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
        from datetime import timedelta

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
    budget = HttpBudget(max_per_sport=1)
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
