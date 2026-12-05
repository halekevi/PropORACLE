"""Add NFL / CFB games that ESPN box scores leave out (player appeared, recorded nothing).

ESPN box scores omit players with no stats, while ESPN's per-player game log and the
PrizePicks card count those games as 0. Without them L5/L10 skip the zero and averages
and Over hit rates read too high. For each board athlete this pulls
``site.web.api.espn.com/.../athletes/<id>/gamelog`` and returns a box-cache row for every
listed game missing from the cache, filled from the game log's own stat line (all zeros
when he recorded nothing). Rows carry ``SOURCE=espn_gamelog``.

Some 0-catch / 0-carry appearances are missing from *both* the box and the gamelog
(ESPN drops the athlete; play-by-play still has the target). PrizePicks and FOX still
show that game as 0 on the L5 card. ``team_game_zero_rows`` fills only those schedule
gaps where the ESPN summary play-by-play mentions the athlete (``SOURCE=team_game_zero``).
Blind team-schedule fills are wrong — inactive weeks PP skips must stay skipped.

A game log is re-pulled only when the box cache has a completed game newer than the
last pull; past seasons are pulled once.
"""
from __future__ import annotations

import json
import re
import ssl
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
LEAGUES = {
    "nfl": ("nfl", ROOT / "Sports" / "NFL" / "data" / "cache" / "gamelog"),
    "cfb": ("college-football", ROOT / "Sports" / "CFB" / "data" / "cache" / "gamelog"),
}
URL = "https://site.web.api.espn.com/apis/common/v3/sports/football/{path}/athletes/{aid}/gamelog?season={season}"
SUMMARY_URL = (
    "https://site.api.espn.com/apis/site/v2/sports/football/{path}/summary?event={eid}"
)
EXTRA_COLS = {"cfb": {"longPassing": "PASS_LONG", "tacklesForLoss": "TFL"}}
ET = ZoneInfo("America/New_York")
_SUFFIXES = frozenset({"jr", "jr.", "sr", "sr.", "ii", "iii", "iv", "v"})

STAT_COLS = (
    "PASS_YDS", "PASS_TD", "PASS_INT", "RUSH_YDS", "RUSH_TD", "REC_YDS", "REC", "REC_TD",
    "PASS_CMP", "SACK", "TACK_TOT", "KICK_PTS", "DEF_INT", "PASS_ATT", "RUSH_ATT",
    "RUSH_LONG", "REC_LONG", "REC_TGT", "KICK_FG", "KICK_XP",
)
COMMON = {
    "passingYards": "PASS_YDS", "passingTouchdowns": "PASS_TD", "completions": "PASS_CMP",
    "passingAttempts": "PASS_ATT", "rushingAttempts": "RUSH_ATT", "rushingYards": "RUSH_YDS",
    "rushingTouchdowns": "RUSH_TD", "longRushing": "RUSH_LONG", "receptions": "REC",
    "receivingTargets": "REC_TGT", "receivingYards": "REC_YDS", "receivingTouchdowns": "REC_TD",
    "longReception": "REC_LONG", "totalTackles": "TACK_TOT", "totalKickingPoints": "KICK_PTS",
    "fieldGoalsMade-fieldGoalAttempts": "KICK_FG", "extraPointsMade-extraPointAttempts": "KICK_XP",
}


def _ctx() -> ssl.SSLContext:
    try:
        import certifi

        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        return ssl.create_default_context()


def _num(raw) -> float:
    s = str(raw or "").strip()
    if "-" in s[1:]:
        s = s.split("-")[0] if not s.startswith("-") else s
    try:
        return float(s.replace(",", ""))
    except ValueError:
        return 0.0


def _season_of(game_date: str) -> int:
    ds = str(game_date).replace("-", "")[:8]
    y, m = int(ds[:4]), int(ds[4:6])
    return y - 1 if m <= 7 else y


def _fetch(league: str, aid: str, season: int, ctx: ssl.SSLContext) -> dict | None:
    url = URL.format(path=LEAGUES[league][0], aid=aid, season=season)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, context=ctx, timeout=30) as r:
                return json.load(r)
        except Exception:
            time.sleep(1.5 * (attempt + 1))
    return None


def _load(
    league: str, aid: str, season: int, newest_box: str, ctx: ssl.SSLContext, current_season: int
) -> dict | None:
    cache_dir = LEAGUES[league][1]
    path = cache_dir / f"{aid}_{season}.json"
    if path.is_file():
        try:
            cached = json.loads(path.read_text(encoding="utf-8"))
            pulled = str(cached.get("_pulled_date", ""))
            if season < current_season or pulled > newest_box:
                return cached
        except Exception:
            pass
    data = _fetch(league, aid, season, ctx)
    if data is None:
        return None
    data["_pulled_date"] = datetime.now(ET).strftime("%Y%m%d")
    cache_dir.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")
    return data


def _rows_from_gamelog(
    league: str, aid: str, data: dict, have: set, player_norm: str, season: int, known_events: set
) -> list[dict]:
    names = list(data.get("names") or [])
    extra = EXTRA_COLS.get(league, {})
    mapping = {**COMMON, **extra}
    if "completions" in names:
        mapping.update({"sacks": "", "interceptions": "PASS_INT"})
    else:
        mapping.update({"sacks": "SACK", "interceptions": "DEF_INT"})
    if not any(mapping.get(n) for n in names):
        # Punters / long snappers: no tracked stat, so every game would read as a fake zero.
        return []
    events = data.get("events") or {}
    out: list[dict] = []
    for st in data.get("seasonTypes") or []:
        label = str(st.get("displayName") or "")
        if "Preseason" in label:
            continue
        for cat in st.get("categories") or []:
            for ev in cat.get("events") or []:
                eid = str(ev.get("eventId") or "")
                if not eid or eid in have:
                    continue
                if league == "cfb" and eid not in known_events:
                    # FCS / non-scoreboard games: adding them would change prior-season fill.
                    continue
                meta = events.get(eid) or {}
                try:
                    gd = datetime.fromisoformat(str(meta.get("gameDate")).replace("Z", "+00:00"))
                except ValueError:
                    continue
                if gd > datetime.now(timezone.utc):
                    continue
                row = {c: 0.0 for c in (*STAT_COLS, *extra.values())}
                for name, raw in zip(names, ev.get("stats") or []):
                    col = mapping.get(name)
                    if col:
                        row[col] = _num(raw)
                team = meta.get("team") or {}
                opp = meta.get("opponent") or {}
                row.update({
                    "team_id": str(team.get("id") or ""),
                    "player_norm": player_norm,
                    "espn_athlete_id": aid,
                    "game_date": gd.astimezone(ET).strftime("%Y%m%d"),
                    "event_id": eid,
                    "opp_team_abbr": str(opp.get("abbreviation") or ""),
                    "opp_team_id": str(opp.get("id") or ""),
                    "SEASON": str(season),
                    "MIN": 1.0,
                    "SOURCE": "espn_gamelog",
                })
                have.add(eid)
                out.append(row)
    return out


def zero_stat_rows(
    cached_rows: list[dict],
    board_aids: set[str],
    *,
    end_date: str,
    league: str = "nfl",
    workers: int = 6,
) -> list[dict]:
    """Rows for games in each board athlete's ESPN game log that the box cache lacks."""
    aids = {str(a).strip() for a in board_aids if str(a).strip() not in ("", "nan", "None")}
    if not aids:
        return []
    have: dict[str, set] = {}
    names: dict[str, str] = {}
    seasons: dict[str, set] = {}
    newest_box = ""
    known_events = {str(r.get("event_id", "")) for r in cached_rows}
    for r in cached_rows:
        gd = str(r.get("game_date", "")).replace("-", "")[:8]
        if len(gd) == 8 and gd > newest_box:
            newest_box = gd
        aid = str(r.get("espn_athlete_id", "")).strip()
        if aid not in aids:
            continue
        have.setdefault(aid, set()).add(str(r.get("event_id", "")))
        names[aid] = str(r.get("player_norm", "")) or names.get(aid, "")
        if len(gd) == 8:
            seasons.setdefault(aid, set()).add(_season_of(gd))
    current = _season_of(str(end_date).replace("-", "")[:8])
    ctx = _ctx()

    def one(aid: str) -> list[dict]:
        rows: list[dict] = []
        for season in sorted(seasons.get(aid, set()) | {current}):
            if season < current - 1:
                continue
            data = _load(league, aid, season, newest_box, ctx, current)
            if data:
                rows += _rows_from_gamelog(
                    league, aid, data, have.setdefault(aid, set()), names.get(aid, ""), season, known_events
                )
        return rows

    out: list[dict] = []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for rows in ex.map(one, sorted(aids)):
            out += rows
    return out


def _ymd(game_date: object) -> str:
    return str(game_date or "").replace("-", "")[:8]


def _last_name_needle(player_norm: str) -> str:
    parts = [
        p for p in re.sub(r"[^a-z0-9\s]", " ", str(player_norm or "").lower()).split()
        if p and p not in _SUFFIXES
    ]
    return parts[-1] if parts else ""


def _fetch_summary(league: str, eid: str, ctx: ssl.SSLContext) -> dict | None:
    path = LEAGUES[league][0]
    url = SUMMARY_URL.format(path=path, eid=eid)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, context=ctx, timeout=30) as r:
                return json.load(r)
        except Exception:
            time.sleep(1.5 * (attempt + 1))
    return None


def _summary_play_blob(data: dict) -> str:
    chunks: list[str] = []
    for drive in (data.get("drives") or {}).get("previous") or []:
        for p in drive.get("plays") or []:
            for key in ("text", "shortText", "description"):
                val = p.get(key)
                if val:
                    chunks.append(str(val))
    return "\n".join(chunks).lower()


def _athlete_mentioned(blob: str, raw_json: str, aid: str, player_norm: str) -> bool:
    if aid and aid in raw_json:
        return True
    last = _last_name_needle(player_norm)
    if not last or len(last) < 3 or not blob:
        return False
    return re.search(rf"\b{re.escape(last)}\b", blob) is not None


def team_game_zero_rows(
    cached_rows: list[dict],
    board_aids: set[str],
    *,
    end_date: str,
    league: str = "cfb",
    workers: int = 6,
) -> list[dict]:
    """Zero-fill ESPN-omitted appearances proven by play-by-play.

    Candidate gaps: current-season team schedule games after the athlete's first
    box appearance for that team, missing from their history. Only emit a zero when
    the ESPN game summary PBP mentions them (recorded target / carry ESPN dropped
    from the box). Inactive team games PP skips stay skipped.
    """
    if league not in LEAGUES:
        return []
    aids = {str(a).strip() for a in board_aids if str(a).strip() not in ("", "nan", "None")}
    if not aids:
        return []
    end = _ymd(end_date)
    if len(end) != 8:
        return []
    current = _season_of(end)

    team_events: dict[str, dict[str, dict]] = {}
    for r in cached_rows:
        tid = str(r.get("team_id", "")).strip()
        eid = str(r.get("event_id", "")).strip()
        gd = _ymd(r.get("game_date"))
        if not tid or not eid or len(gd) != 8:
            continue
        if _season_of(gd) != current or gd >= end:
            continue
        slot = team_events.setdefault(tid, {})
        if eid not in slot:
            slot[eid] = {
                "event_id": eid,
                "game_date": gd,
                "opp_team_id": str(r.get("opp_team_id", "") or ""),
                "opp_team_abbr": str(r.get("opp_team_abbr", "") or ""),
            }

    first_on_team: dict[str, dict[str, str]] = {}
    names: dict[str, str] = {}
    have: dict[str, set[str]] = {}
    for r in cached_rows:
        aid = str(r.get("espn_athlete_id", "")).strip()
        if aid not in aids:
            continue
        tid = str(r.get("team_id", "")).strip()
        eid = str(r.get("event_id", "")).strip()
        gd = _ymd(r.get("game_date"))
        names[aid] = str(r.get("player_norm", "") or "") or names.get(aid, "")
        if eid:
            have.setdefault(aid, set()).add(eid)
        if not tid or len(gd) != 8 or _season_of(gd) != current:
            continue
        prev = first_on_team.setdefault(aid, {}).get(tid)
        if prev is None or gd < prev:
            first_on_team.setdefault(aid, {})[tid] = gd

    # event_id -> list of (aid, tid, meta) candidates
    by_event: dict[str, list[tuple[str, str, dict]]] = {}
    for aid, teams in first_on_team.items():
        owned = have.setdefault(aid, set())
        for tid, first_gd in teams.items():
            for meta in team_events.get(tid, {}).values():
                eid = meta["event_id"]
                gd = meta["game_date"]
                if eid in owned or gd < first_gd:
                    continue
                by_event.setdefault(eid, []).append((aid, tid, meta))

    if not by_event:
        return []

    ctx = _ctx()

    def probe(eid: str) -> tuple[str, str, str]:
        data = _fetch_summary(league, eid, ctx)
        if not data:
            return eid, "", ""
        blob = _summary_play_blob(data)
        return eid, blob, json.dumps(data)

    blobs: dict[str, tuple[str, str]] = {}
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for eid, blob, raw in ex.map(probe, sorted(by_event)):
            blobs[eid] = (blob, raw)

    out: list[dict] = []
    for eid, cands in by_event.items():
        blob, raw = blobs.get(eid, ("", ""))
        if not blob and not raw:
            continue
        for aid, tid, meta in cands:
            pn = names.get(aid, "")
            if not _athlete_mentioned(blob, raw, aid, pn):
                continue
            owned = have.setdefault(aid, set())
            if eid in owned:
                continue
            row = {c: 0.0 for c in STAT_COLS}
            row.update({
                "team_id": tid,
                "player_norm": pn,
                "espn_athlete_id": aid,
                "game_date": meta["game_date"],
                "event_id": eid,
                "opp_team_abbr": meta.get("opp_team_abbr", ""),
                "opp_team_id": meta.get("opp_team_id", ""),
                "SEASON": str(current),
                "MIN": 1.0,
                "SOURCE": "team_game_zero",
            })
            owned.add(eid)
            out.append(row)
    return out
