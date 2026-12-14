"""Raw PrizePicks league responses, per-fetch inventory, and side tables.

One pipeline run (PROPORACLE_RUN_ID) saves each league once. Later steps in
that run read the file instead of calling the API again. A new scheduled
window is a new run id, so 9PM, 5AM, 10:30, and 4:30 still fetch.

Goblin, Standard, and Demon stay separate rows. Counts and seconds are
stored to 2 decimals where they are not integers.
"""
from __future__ import annotations

import gzip
import json
import os
import sqlite3
from collections import Counter
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

_REPO = Path(__file__).resolve().parents[1]
_ET = ZoneInfo("America/New_York")
PARTIAL_FLOOR = 0.50

_PICK = {
    "goblin": "Goblin",
    "demon": "Demon",
    "standard": "Standard",
    "promo": "Discount",
    "flash": "Discount",
    "flash_sale": "Discount",
    "discount": "Discount",
    "taco": "Discount",
}

# Known boards. Unknown ids are stored under the id until a caller passes a name.
# Fallback only. Prefer utils.pp_leagues.sport_for — that list is the source.
_LEAGUE_NAME = {
    "7": "NBA",
    "237": "NBAP",
    "84": "NBA1H",
    "192": "NBA1Q",
    "80": "NBA2H",
    "149": "NBA4Q",
    "3": "WNBA",
    "193": "WNBA1H",
    "194": "WNBA2H",
    "195": "WNBA4Q",
    "308": "WNBA1Q",
    "9": "NFL",
    "44": "NFLP",
    "163": "NFLSZN",
    "35": "NFL1H",
    "25": "NFL2H",
    "245": "NFL1Q",
    "152": "NFL4Q",
    "8": "NHL",
    "282": "NHLP",
    "236": "NHLSZN",
    "227": "NHL1P",
    "234": "NHL2P",
    "226": "NHL3P",
    "2": "MLB",
    "20": "CBB",
    "290": "CBB1H",
    "155": "CBB2H",
    "176": "WCBB",
    "272": "WCBB2H",
    "15": "CFB",
    "184": "CFB1H",
    "150": "CFB2H",
    "153": "CFB4Q",
    "82": "SOCCER",
    "242": "SOCCER1H",
    "243": "SOCCER2H",
    "262": "SOCCERSZN",
    "14": "EPL",
    "529": "EPL1H",
    "530": "EPL2H",
    "6": "MLS",
    "549": "MLS1H",
    "550": "MLS2H",
    "79": "UCL",
    "547": "UCL1H",
    "548": "UCL2H",
    "531": "LALIGA",
    "537": "LALIGA1H",
    "538": "LALIGA2H",
    "533": "BUNDESLIGA",
    "539": "BUNDESLIGA1H",
    "540": "BUNDESLIGA2H",
    "534": "SERIEA",
    "541": "SERIEA1H",
    "542": "SERIEA2H",
    "535": "LIGUE1",
    "543": "LIGUE1H",
    "544": "LIGUE2H",
    "536": "LIGAMX",
    "545": "LIGAMX1H",
    "546": "LIGAMX2H",
    "241": "WORLDCUP",
    "458": "WORLDCUP1H",
    "459": "WORLDCUP2H",
    "457": "WORLDCUPTRNY",
    "287": "EUROCUP",
    "5": "TENNIS",
    "1": "GOLF",
    "131": "EUROGOLF",
    "256": "LPGA",
    "228": "LIVGOLF",
    "12": "UFC",
    "42": "BOXING",
    "162": "CRICKET",
    "269": "DARTS",
    "285": "BAD",
    "286": "TT",
    "145": "COD",
    "159": "VAL",
    "174": "DOTA2",
    "265": "CS2",
}


def repo_root() -> Path:
    return _REPO


def raw_root() -> Path:
    override = (os.environ.get("PROPORACLE_PP_RAW_DIR") or "").strip()
    return Path(override) if override else _REPO / "data" / "cache" / "pp_raw"


def log_db_path() -> Path:
    override = (os.environ.get("PROPORACLE_PP_FETCH_LOG") or "").strip()
    return Path(override) if override else _REPO / "data" / "cache" / "pp_fetch_log.db"


def run_id() -> str:
    return (os.environ.get("PROPORACLE_RUN_ID") or "").strip()


def reuse_enabled() -> bool:
    raw = (os.environ.get("PROPORACLE_PP_REUSE_RAW") or "1").strip().lower()
    if raw in {"0", "false", "no", "off"}:
        return False
    return bool(run_id())


def _now_et() -> datetime:
    return datetime.now(_ET)


def _stamp() -> str:
    return _now_et().strftime("%Y-%m-%dT%H:%M:%S.%f")


def _safe(text: str) -> str:
    keep = []
    for ch in str(text or ""):
        if ch.isalnum() or ch in {"-", "_", "."}:
            keep.append(ch)
        else:
            keep.append("_")
    return "".join(keep)[:80] or "na"


def league_name(league_id: str, explicit: str = "") -> str:
    name = (explicit or "").strip()
    if name:
        return name
    from utils.pp_leagues import sport_for

    named = sport_for(league_id)
    if named:
        return named
    return _LEAGUE_NAME.get(str(league_id).strip(), str(league_id).strip() or "UNKNOWN")


def _connect() -> sqlite3.Connection:
    path = log_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_fetches (
          id INTEGER PRIMARY KEY,
          run_id TEXT,
          sport TEXT,
          league_id TEXT,
          league_name TEXT,
          fetched_at TEXT,
          n_projections INTEGER,
          n_included INTEGER,
          raw_path TEXT,
          partial INTEGER,
          prev_rows INTEGER,
          leagues_count INTEGER,
          source TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS props_per_fetch (
          fetch_id INTEGER,
          sport TEXT,
          league_id TEXT,
          board TEXT,
          prop_type TEXT,
          pick_type TEXT,
          n_rows INTEGER,
          fetched_at TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS prop_type_seen (
          sport TEXT,
          league_id TEXT,
          prop_type TEXT,
          first_seen_at TEXT,
          last_seen_at TEXT,
          PRIMARY KEY (sport, league_id, prop_type)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS board_seen (
          sport TEXT,
          league_id TEXT,
          board TEXT,
          first_seen_at TEXT,
          last_seen_at TEXT,
          PRIMARY KEY (sport, league_id, board)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS league_seen (
          league_id TEXT PRIMARY KEY,
          board TEXT,
          first_seen_at TEXT,
          last_seen_at TEXT,
          last_count INTEGER
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS props (
          projection_id TEXT,
          league_id TEXT,
          sport TEXT,
          board TEXT,
          period TEXT,
          league TEXT,
          prop TEXT,
          prop_raw TEXT,
          pick_type TEXT,
          line REAL,
          standard_line REAL,
          flash_sale_line REAL,
          original_line REAL,
          discounted_line REAL,
          is_promo INTEGER,
          is_discount INTEGER,
          promo_text TEXT,
          odds_type_raw TEXT,
          game_id TEXT,
          start_time TEXT,
          home_team TEXT,
          away_team TEXT,
          fetched_at TEXT,
          run_id TEXT,
          PRIMARY KEY (projection_id, pick_type, fetched_at)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS features (
          sport TEXT,
          slate_date TEXT,
          projection_id TEXT,
          player TEXT,
          prop_type TEXT,
          pick_type TEXT,
          side TEXT,
          line REAL,
          l5_avg REAL,
          gap_sd REAL,
          minutes REAL,
          source_path TEXT,
          PRIMARY KEY (sport, slate_date, projection_id, pick_type, side)
        )
        """
    )
    _ensure_features_columns(conn)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS results (
          sport TEXT,
          grade_date TEXT,
          player TEXT,
          prop_type TEXT,
          pick_type TEXT,
          side TEXT,
          line REAL,
          actual REAL,
          result TEXT,
          PRIMARY KEY (sport, grade_date, player, prop_type, pick_type, side, line)
        )
        """
    )
    return conn


def _pointer(run: str, league_id: str) -> Path:
    return raw_root() / "runs" / _safe(run) / f"{_safe(league_id)}.json"


def _read_leagues_count(league_id: str) -> int | None:
    override = (os.environ.get("PROPORACLE_PP_LEAGUE_COUNTS") or "").strip()
    path = Path(override) if override else _REPO / "data" / "cache" / "pp_league_counts.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        raw = payload.get("counts") or {}
        if str(league_id) not in raw and league_id not in raw:
            return None
        val = raw.get(str(league_id), raw.get(league_id))
        return int(val)
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        return None


def _faces(data: list[dict]) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for row in data or []:
        if not isinstance(row, dict):
            continue
        attrs = row.get("attributes") or {}
        prop = str(attrs.get("stat_type") or attrs.get("projection_type") or "").strip()
        odds = str(attrs.get("odds_type") or "").strip().lower()
        pick = _PICK.get(odds, "Standard" if prop else "")
        if prop and pick:
            out.append((prop, pick))
    return out


def load_same_run(league_id: str) -> tuple[list[dict], list[dict]] | None:
    """Return this run's saved league payload, or None when a fresh fetch is required."""
    rid = run_id()
    if not reuse_enabled():
        return None
    pointer = _pointer(rid, str(league_id))
    if not pointer.is_file():
        return None
    try:
        meta = json.loads(pointer.read_text(encoding="utf-8"))
        path = Path(str(meta.get("path") or ""))
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            payload = json.load(fh)
    except (OSError, ValueError, json.JSONDecodeError, gzip.BadGzipFile):
        return None
    data = payload.get("data") or []
    included = payload.get("included") or []
    if not isinstance(data, list) or not isinstance(included, list):
        return None
    print(
        f"  [pp-raw] reuse league {league_id} from this run "
        f"({len(data)} projections, {meta.get('fetched_at', '')})"
    )
    return data, included


def _prev_full(conn: sqlite3.Connection, sport: str, league_id: str, fetched_at: str) -> tuple[str, int, set[str]]:
    row = conn.execute(
        """
        SELECT id, fetched_at, n_projections FROM raw_fetches
        WHERE sport = ? AND league_id = ? AND partial = 0 AND fetched_at < ?
        ORDER BY fetched_at DESC LIMIT 1
        """,
        (sport, str(league_id), fetched_at),
    ).fetchone()
    if not row:
        return "", 0, set()
    fetch_id, prev_at, n_rows = int(row[0]), str(row[1]), int(row[2] or 0)
    types = {
        str(r[0])
        for r in conn.execute(
            "SELECT DISTINCT prop_type FROM props_per_fetch WHERE fetch_id = ?",
            (fetch_id,),
        )
        if r[0]
    }
    return prev_at, n_rows, types


def _alert(stage: str, reason: str) -> None:
    try:
        from utils.pipeline_alerts import emit_pipeline_alert

        emit_pipeline_alert(stage, reason)
    except Exception as exc:
        print(f"  [ALERT] {stage}: {reason} ({exc})")


def save_league_response(
    league_id: str,
    data: list[dict],
    included: list[dict],
    *,
    league: str = "",
    source: str = "http",
) -> dict:
    """Write the raw payload and the board / prop-type inventory for this pull."""
    lid = str(league_id).strip()
    name = league_name(lid, league)
    sport = name
    fetched_at = _stamp()
    rid = run_id() or "manual"
    day = fetched_at[:10]
    folder = raw_root() / day
    folder.mkdir(parents=True, exist_ok=True)
    fname = f"{_safe(name)}__{ _safe(lid)}__{fetched_at[11:].replace(':','')}_{_safe(source)}.json.gz"
    path = folder / fname
    payload = {
        "fetched_at": fetched_at,
        "run_id": rid,
        "sport": sport,
        "league_id": lid,
        "league_name": name,
        "source": source,
        "data": data or [],
        "included": included or [],
    }
    with gzip.open(path, "wt", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False)

    if run_id():
        pointer = _pointer(run_id(), lid)
        pointer.parent.mkdir(parents=True, exist_ok=True)
        pointer.write_text(
            json.dumps({"path": str(path), "fetched_at": fetched_at}),
            encoding="utf-8",
        )

    faces = _faces(data or [])
    counts: Counter[tuple[str, str]] = Counter(faces)
    current_types = {prop for prop, _pick in counts}
    leagues_count = _read_leagues_count(lid)

    conn = _connect()
    try:
        prev_at, prev_n, prev_types = _prev_full(conn, sport, lid, fetched_at)
        short_vs_prev = bool(prev_n and len(data or []) < PARTIAL_FLOOR * prev_n)
        short_vs_leagues = bool(
            leagues_count and leagues_count > 0 and len(data or []) < PARTIAL_FLOOR * leagues_count
        )
        partial = int(short_vs_prev or short_vs_leagues)
        cur = conn.execute(
            """
            INSERT INTO raw_fetches (
              run_id, sport, league_id, league_name, fetched_at, n_projections,
              n_included, raw_path, partial, prev_rows, leagues_count, source
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                rid,
                sport,
                lid,
                name,
                fetched_at,
                len(data or []),
                len(included or []),
                str(path),
                partial,
                prev_n,
                leagues_count,
                source,
            ),
        )
        fetch_id = int(cur.lastrowid)
        conn.executemany(
            """
            INSERT INTO props_per_fetch (
              fetch_id, sport, league_id, board, prop_type, pick_type, n_rows, fetched_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (fetch_id, sport, lid, name, prop, pick, n, fetched_at)
                for (prop, pick), n in sorted(counts.items())
            ],
        )
        prior_league = conn.execute(
            "SELECT board FROM league_seen WHERE league_id = ?", (lid,)
        ).fetchone()
        prior_board = conn.execute(
            "SELECT 1 FROM board_seen WHERE sport = ? AND league_id = ? AND board = ?",
            (sport, lid, name),
        ).fetchone()
        new_league = prior_league is None
        new_board = prior_board is None
        conn.execute(
            """
            INSERT INTO board_seen (sport, league_id, board, first_seen_at, last_seen_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(sport, league_id, board) DO UPDATE SET last_seen_at = excluded.last_seen_at
            """,
            (sport, lid, name, fetched_at, fetched_at),
        )
        conn.execute(
            """
            INSERT INTO league_seen (league_id, board, first_seen_at, last_seen_at, last_count)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(league_id) DO UPDATE SET
              board = excluded.board,
              last_seen_at = excluded.last_seen_at,
              last_count = excluded.last_count
            """,
            (lid, name, fetched_at, fetched_at, len(data or [])),
        )
        new_props: list[str] = []
        for prop in current_types:
            seen = conn.execute(
                "SELECT 1 FROM prop_type_seen WHERE sport = ? AND league_id = ? AND prop_type = ?",
                (sport, lid, prop),
            ).fetchone()
            if seen is None:
                new_props.append(prop)
            conn.execute(
                """
                INSERT INTO prop_type_seen (sport, league_id, prop_type, first_seen_at, last_seen_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(sport, league_id, prop_type) DO UPDATE SET last_seen_at = excluded.last_seen_at
                """,
                (sport, lid, prop, fetched_at, fetched_at),
            )
        conn.commit()
    finally:
        conn.close()

    tag = "partial" if partial else "full"
    print(
        f"  [pp-raw] {sport} league {lid} {tag} "
        f"rows={len(data or [])} prev_full={prev_n or 0} "
        f"leagues_count={leagues_count if leagues_count is not None else 'n/a'} "
        f"-> {path.name}"
    )
    if new_league:
        _alert("pp-new-league", f"New PrizePicks league id {lid} board={name} rows={len(data or [])}.")
    elif new_board:
        _alert("pp-new-board", f"New PrizePicks board {name} league_id={lid}.")
    elif new_props:
        # First sighting of a league already alerts once; only name new props on known boards.
        shown = ", ".join(new_props[:12])
        extra = f" (+{len(new_props) - 12} more)" if len(new_props) > 12 else ""
        _alert("pp-new-prop-type", f"New prop type(s) on {name} (league {lid}): {shown}{extra}.")
    if partial:
        _alert(
            "pp-fetch-partial",
            (
                f"{sport} league {lid} tagged partial: {len(data or [])} projections, "
                f"previous full {prev_n}, /leagues count {leagues_count if leagues_count is not None else 'n/a'}."
            ),
        )
    if not partial and prev_types:
        missing = sorted(prev_types - current_types)
        if missing:
            shown = ", ".join(missing[:12])
            extra = f" (+{len(missing) - 12} more)" if len(missing) > 12 else ""
            _alert(
                "pp-prop-disappeared",
                f"{sport} league {lid}: prop types on the previous full pull are missing: {shown}{extra}.",
            )
    return {
        "path": str(path),
        "fetched_at": fetched_at,
        "partial": partial,
        "n": len(data or []),
        "sport": sport,
        "new_league": new_league,
        "new_prop_types": new_props,
    }


def store_prop_rows(rows: list[dict], *, run: str = "") -> int:
    """Append parsed props into the shared props table (Goblin/Standard/Demon separate)."""
    if not rows:
        return 0
    rid = (run or run_id() or "").strip()
    payload = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        pid = str(row.get("projection_id") or "").strip()
        pick = str(row.get("pick_type") or "").strip()
        fetched = str(row.get("fetched_at") or "").strip() or _stamp()
        if not pid or pick not in {"Goblin", "Standard", "Demon", "Discount"}:
            continue
        payload.append(
            (
                pid,
                str(row.get("league_id") or ""),
                str(row.get("sport") or ""),
                str(row.get("sport") or row.get("board") or ""),
                str(row.get("period") or "Full"),
                str(row.get("league") or ""),
                str(row.get("prop") or ""),
                str(row.get("prop_raw") or ""),
                pick,
                _num(row.get("line")),
                _num(row.get("standard_line")),
                _num(row.get("flash_sale_line")),
                _num(row.get("original_line")),
                _num(row.get("discounted_line")),
                int(row.get("is_promo") or 0),
                int(row.get("is_discount") or 0),
                str(row.get("promo_text") or ""),
                str(row.get("odds_type_raw") or ""),
                str(row.get("game_id") or ""),
                str(row.get("start_time") or ""),
                str(row.get("home_team") or ""),
                str(row.get("away_team") or ""),
                fetched,
                rid,
            )
        )
    if not payload:
        return 0
    conn = _connect()
    try:
        # Older DBs may lack promo columns — add them once.
        cols = {r[1] for r in conn.execute("PRAGMA table_info(props)").fetchall()}
        for col, decl in (
            ("standard_line", "REAL"),
            ("flash_sale_line", "REAL"),
            ("original_line", "REAL"),
            ("discounted_line", "REAL"),
            ("is_promo", "INTEGER"),
            ("is_discount", "INTEGER"),
            ("promo_text", "TEXT"),
            ("odds_type_raw", "TEXT"),
        ):
            if col not in cols:
                conn.execute(f"ALTER TABLE props ADD COLUMN {col} {decl}")
        conn.executemany(
            """
            INSERT OR REPLACE INTO props (
              projection_id, league_id, sport, board, period, league, prop, prop_raw,
              pick_type, line, standard_line, flash_sale_line, original_line, discounted_line,
              is_promo, is_discount, promo_text, odds_type_raw,
              game_id, start_time, home_team, away_team, fetched_at, run_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            payload,
        )
        conn.commit()
    finally:
        conn.close()
    return len(payload)


def live_league_ids(min_count: int = 1) -> list[tuple[str, int, str]]:
    """(league_id, count, board_name) for every /leagues id with count >= min_count."""
    override = (os.environ.get("PROPORACLE_PP_LEAGUE_COUNTS") or "").strip()
    path = Path(override) if override else _REPO / "data" / "cache" / "pp_league_counts.json"
    cat_path = _REPO / "data" / "cache" / "pp_league_catalog.json"
    counts: dict[str, int] = {}
    names: dict[str, str] = {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        raw = payload.get("counts") or {}
        counts = {str(k): int(v) for k, v in raw.items()}
        for lid, meta in (payload.get("catalog") or {}).items():
            if isinstance(meta, dict) and meta.get("name"):
                names[str(lid)] = str(meta["name"])
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        counts = {}
    if cat_path.is_file():
        try:
            cat = json.loads(cat_path.read_text(encoding="utf-8"))
            for lid, meta in (cat.get("leagues") or {}).items():
                if isinstance(meta, dict) and meta.get("name"):
                    names[str(lid)] = str(meta["name"])
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            pass
    from utils.pp_leagues import resolve_league

    out: list[tuple[str, int, str]] = []
    for lid, n in sorted(counts.items(), key=lambda kv: (-int(kv[1]), kv[0])):
        if int(n) < int(min_count):
            continue
        board = names.get(lid) or league_name(lid)
        # Prefer canonical sport tag when mapped.
        board = resolve_league(lid, name=board).sport
        out.append((lid, int(n), board))
    return out


def _num(value: object) -> float | None:
    try:
        if value is None or value == "":
            return None
        n = float(value)
    except (TypeError, ValueError):
        return None
    if n != n:
        return None
    return round(n, 2)


def _cell(row: dict, *keys: str) -> str:
    for key in keys:
        if key in row and row.get(key) not in (None, ""):
            return str(row.get(key)).strip()
    return ""


def _ensure_features_columns(conn) -> None:
    """Additive columns for the slate-features cutover (safe on older DBs)."""
    have = {r[1] for r in conn.execute("PRAGMA table_info(features)").fetchall()}
    for col, typ in (
        ("pp_player_id", "TEXT"),
        ("feature_key", "TEXT"),
        ("l5_hits", "REAL"),
        ("l5_n", "REAL"),
        ("l10_hits", "REAL"),
        ("l10_n", "REAL"),
        ("gap", "REAL"),
    ):
        if col not in have:
            conn.execute(f"ALTER TABLE features ADD COLUMN {col} {typ}")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_features_sport_date ON features(sport, slate_date)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_features_key ON features(sport, feature_key, slate_date)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_features_pp_id ON features(sport, pp_player_id, slate_date)"
    )


def mirror_feature_rows(rows: list[dict], *, sport: str, slate_date: str, source_path: str = "") -> int:
    """Side table next to step8. Does not replace the CSV until a sport cuts over."""
    sport_u = str(sport or "").strip().upper()
    day = str(slate_date or "")[:10]
    if not sport_u or len(day) != 10 or not rows:
        return 0
    payload = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        pick = _cell(row, "pick_type") or "Standard"
        side = _cell(row, "side", "final_bet_direction", "dir", "direction").upper()
        if side not in {"OVER", "UNDER"}:
            continue
        payload.append(
            (
                sport_u,
                day,
                _cell(row, "projection_id", "pp_projection_id"),
                _cell(row, "player"),
                _cell(row, "pp_player_id"),
                _cell(row, "feature_key"),
                _cell(row, "prop_type", "prop"),
                pick,
                side,
                _num(row.get("line")),
                _num(row.get("l5_hits")),
                _num(row.get("l5_n")),
                _num(row.get("l10_hits")),
                _num(row.get("l10_n")),
                _num(row.get("l5_avg") if row.get("l5_avg") is not None else row.get("stat_last5_avg")),
                _num(row.get("gap")),
                _num(row.get("gap_sd")),
                _num(
                    row.get("minutes")
                    if row.get("minutes") is not None
                    else row.get("minutes_l5_avg") or row.get("l5_min")
                ),
                source_path,
            )
        )
    if not payload:
        return 0
    conn = _connect()
    try:
        _ensure_features_columns(conn)
        conn.executemany(
            """
            INSERT INTO features (
              sport, slate_date, projection_id, player, pp_player_id, feature_key,
              prop_type, pick_type, side, line,
              l5_hits, l5_n, l10_hits, l10_n, l5_avg, gap, gap_sd, minutes, source_path
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(sport, slate_date, projection_id, pick_type, side) DO UPDATE SET
              player = excluded.player,
              pp_player_id = excluded.pp_player_id,
              feature_key = excluded.feature_key,
              prop_type = excluded.prop_type,
              line = excluded.line,
              l5_hits = excluded.l5_hits,
              l5_n = excluded.l5_n,
              l10_hits = excluded.l10_hits,
              l10_n = excluded.l10_n,
              l5_avg = excluded.l5_avg,
              gap = excluded.gap,
              gap_sd = excluded.gap_sd,
              minutes = excluded.minutes,
              source_path = excluded.source_path
            """,
            payload,
        )
        conn.commit()
    finally:
        conn.close()
    return len(payload)


def mirror_result_rows(rows: list[tuple], *, sport: str, grade_date: str) -> int:
    """Side table next to the grader archive. Tuple layout matches step_archive rows."""
    sport_u = str(sport or "").strip().upper()
    day = str(grade_date or "")[:10]
    if not sport_u or len(day) != 10 or not rows:
        return 0
    payload = []
    for row in rows:
        # sport, date, player, prop, line, direction, actual, result, ...
        if not row or len(row) < 8:
            continue
        payload.append(
            (
                sport_u,
                day,
                str(row[2] or ""),
                str(row[3] or ""),
                str(row[11] or "") if len(row) > 11 else "",
                str(row[5] or "").upper(),
                _num(row[4]),
                _num(row[6]),
                str(row[7] or "").upper(),
            )
        )
    if not payload:
        return 0
    conn = _connect()
    try:
        conn.executemany(
            """
            INSERT INTO results (
              sport, grade_date, player, prop_type, pick_type, side, line, actual, result
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(sport, grade_date, player, prop_type, pick_type, side, line) DO UPDATE SET
              actual = excluded.actual,
              result = excluded.result
            """,
            payload,
        )
        conn.commit()
    finally:
        conn.close()
    return len(payload)


def record_step_timing(label: str, script: str, seconds: float, exit_code: int) -> None:
    path = _REPO / "data" / "cache" / "step_timings.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    rec = {
        "ts": _stamp(),
        "run_id": run_id(),
        "label": str(label or ""),
        "script": str(script or ""),
        "seconds": round(float(seconds), 2),
        "exit_code": int(exit_code),
    }
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec) + "\n")
