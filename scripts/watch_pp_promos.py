"""Discount watcher that reads boards already saved on disk.

Every run:
  1. Read prop-tracker boards, raw boards, and dated step1 files
  2. Log every Discount already present on those saved boards
  3. Alert once when a new Discount appears

Makes no PrizePicks /leagues or /projections calls.
Does not rebuild tickets. Does not write step1 CSVs.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

_REPO = Path(__file__).resolve().parents[1]
_LIVE = Path(r"H:\PropORACLE_main_cp")
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

_ET = ZoneInfo("America/New_York")
_DB = _REPO / "data" / "cache" / "pp_promo_watch.db"
_LOCK = _REPO / "data" / "cache" / "refresh.lock"
_DEFAULT_COOLDOWN_S = 180.0
_PACE_PATH = _REPO / "data" / "cache" / "pp_promo_pace.json"
_HORIZON_H = 48


def _stamp() -> str:
    return datetime.now(_ET).strftime("%Y-%m-%dT%H:%M:%S")


def _lock_held(max_age_min: float = 180.0) -> str:
    if not _LOCK.is_file():
        return ""
    try:
        age_min = (time.time() - _LOCK.stat().st_mtime) / 60.0
        text = _LOCK.read_text(encoding="utf-8", errors="ignore").strip()
    except OSError:
        return ""
    if age_min > max_age_min:
        return ""
    # Stale PID check: first token may be a pid.
    pid = None
    for tok in text.replace(",", " ").split():
        if tok.isdigit():
            pid = int(tok)
            break
    if pid:
        try:
            os.kill(pid, 0)
        except OSError:
            return ""
        except SystemError:
            pass
    return text or "held"


def _connect() -> sqlite3.Connection:
    _DB.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(_DB, timeout=30)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS discount_seen (
          projection_id TEXT PRIMARY KEY,
          league_id TEXT,
          board TEXT,
          period TEXT,
          player TEXT,
          prop TEXT,
          pick_type TEXT,
          playable_line REAL,
          original_line REAL,
          flash_sale_line REAL,
          is_promo INTEGER,
          odds_type_raw TEXT,
          start_time TEXT,
          first_seen_at TEXT,
          last_seen_at TEXT,
          gone_at TEXT,
          alerted INTEGER DEFAULT 0
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS watch_runs (
          id INTEGER PRIMARY KEY,
          started_at TEXT,
          finished_at TEXT,
          n_leagues INTEGER,
          n_discount INTEGER,
          n_new INTEGER,
          n_gone INTEGER,
          skipped TEXT
        )
        """
    )
    return conn


def _alert(reason: str) -> None:
    try:
        from utils.pipeline_alerts import emit_pipeline_alert

        emit_pipeline_alert("pp-promo-discount", reason, notify=True)
    except Exception as exc:
        print(f"  [promo-watch] alert failed: {exc}")


def _within_horizon(start_time: str, hours: float = _HORIZON_H) -> bool:
    raw = str(start_time or "").strip()
    if not raw:
        return True  # keep unknown tips; board is live
    try:
        ts = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=_ET)
        now = datetime.now(tz=ts.tzinfo)
        return now - timedelta(hours=6) <= ts <= now + timedelta(hours=hours)
    except ValueError:
        return True


def _parse_discounts(data: list, included: list, league_id: str, board: str) -> list[dict]:
    from utils.pp_leagues import clean_prop_name, period_and_family, resolve_league
    from utils.pp_promo import extract_promo_fields

    league = resolve_league(league_id, name=board)
    period, _ = period_and_family(league.sport)
    players: dict[str, str] = {}
    for inc in included or []:
        if not isinstance(inc, dict):
            continue
        if inc.get("type") not in {"new_player", "player"}:
            continue
        attrs = inc.get("attributes") or {}
        players[str(inc.get("id") or "")] = str(
            attrs.get("display_name") or attrs.get("name") or ""
        ).strip()
    out: list[dict] = []
    for item in data or []:
        if not isinstance(item, dict):
            continue
        attrs = item.get("attributes") or {}
        promo = extract_promo_fields(attrs)
        if not promo.get("is_discount"):
            continue
        rel = (item.get("relationships") or {}).get("new_player") or {}
        pid = str(((rel.get("data") or {}).get("id")) or "")
        player = players.get(pid, "")
        start = str(attrs.get("start_time") or "")
        game_rel = (item.get("relationships") or {}).get("new_game") or (
            item.get("relationships") or {}
        ).get("game") or {}
        # start_time often only on included game
        if not start:
            gid = str(((game_rel.get("data") or {}).get("id")) or "")
            gtype = str(((game_rel.get("data") or {}).get("type")) or "")
            for inc in included or []:
                if str(inc.get("id")) == gid and str(inc.get("type")) == gtype:
                    start = str((inc.get("attributes") or {}).get("start_time") or "")
                    break
        if not _within_horizon(start):
            continue
        raw_prop = str(attrs.get("stat_type") or attrs.get("projection_type") or "").strip()
        out.append({
            "projection_id": str(item.get("id") or ""),
            "league_id": str(league_id),
            "board": league.sport,
            "period": period,
            "player": player,
            "prop": clean_prop_name(league.sport, raw_prop) or raw_prop,
            "pick_type": "Discount",
            "playable_line": promo.get("line"),
            "original_line": promo.get("original_line"),
            "flash_sale_line": promo.get("flash_sale_line"),
            "is_promo": int(promo.get("is_promo") or 0),
            "odds_type_raw": promo.get("odds_type_raw") or "",
            "start_time": start,
        })
    return out


def _upsert(conn: sqlite3.Connection, rows: list[dict], seen_ids: set[str]) -> tuple[int, int]:
    now = _stamp()
    n_new = 0
    for row in rows:
        pid = row["projection_id"]
        if not pid:
            continue
        seen_ids.add(pid)
        prior = conn.execute(
            "SELECT first_seen_at, alerted FROM discount_seen WHERE projection_id = ?",
            (pid,),
        ).fetchone()
        if prior is None:
            conn.execute(
                """
                INSERT INTO discount_seen (
                  projection_id, league_id, board, period, player, prop, pick_type,
                  playable_line, original_line, flash_sale_line, is_promo, odds_type_raw,
                  start_time, first_seen_at, last_seen_at, gone_at, alerted
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, 0)
                """,
                (
                    pid,
                    row["league_id"],
                    row["board"],
                    row["period"],
                    row["player"],
                    row["prop"],
                    row["pick_type"],
                    row["playable_line"],
                    row["original_line"],
                    row["flash_sale_line"],
                    row["is_promo"],
                    row["odds_type_raw"],
                    row["start_time"],
                    now,
                    now,
                ),
            )
            n_new += 1
            _alert(
                f"NEW Discount {row['board']} {row['player']} {row['prop']} "
                f"playable={row['playable_line']} original={row['original_line']} "
                f"id={pid}"
            )
            conn.execute(
                "UPDATE discount_seen SET alerted = 1 WHERE projection_id = ?",
                (pid,),
            )
        else:
            conn.execute(
                """
                UPDATE discount_seen SET
                  last_seen_at = ?,
                  gone_at = NULL,
                  playable_line = ?,
                  original_line = ?,
                  flash_sale_line = ?,
                  player = COALESCE(NULLIF(?, ''), player),
                  prop = COALESCE(NULLIF(?, ''), prop),
                  start_time = COALESCE(NULLIF(?, ''), start_time)
                WHERE projection_id = ?
                """,
                (
                    now,
                    row["playable_line"],
                    row["original_line"],
                    row["flash_sale_line"],
                    row["player"],
                    row["prop"],
                    row["start_time"],
                    pid,
                ),
            )
    # Mark previously live rows not seen this pass as gone (once).
    n_gone = 0
    open_rows = conn.execute(
        "SELECT projection_id, board, player, prop, playable_line FROM discount_seen WHERE gone_at IS NULL"
    ).fetchall()
    for pid, board, player, prop, playable in open_rows:
        if pid in seen_ids:
            continue
        conn.execute(
            "UPDATE discount_seen SET gone_at = ? WHERE projection_id = ? AND gone_at IS NULL",
            (now, pid),
        )
        n_gone += 1
        print(
            f"  [promo-watch] GONE {board} {player} {prop} playable={playable} id={pid}"
        )
    return n_new, n_gone


def _stamp_blocked() -> str:
    from utils.prizepicks_cdp import datadome_cooldown_active

    active, left = datadome_cooldown_active()
    if active:
        return f"datadome cooldown {left}s"
    return ""


def _shared_state():
    from utils.line_tracker_pace import STATE_PATH, load_state

    return STATE_PATH, load_state(STATE_PATH)


def _promo_block_reason() -> str:
    from datetime import datetime
    from utils.line_tracker_pace import (
        chrome_busy_reason,
        promo_quiet_reason,
        shared_budget_reason,
    )

    blocked = _stamp_blocked()
    if blocked:
        return blocked
    now = datetime.now(_ET)
    quiet = promo_quiet_reason(now)
    if quiet:
        return quiet
    busy = chrome_busy_reason(lock_text=_lock_held(), command_lines=_command_lines())
    # This process is the promo watcher. Ignore its own command line.
    if busy and "watch_pp_promos.py" not in busy and "run_promo_watcher" not in busy:
        return f"chrome busy: {busy}"
    _path, state = _shared_state()
    return shared_budget_reason(state, now)


def _command_lines() -> list[str]:
    import subprocess

    try:
        raw = subprocess.check_output(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                "Get-CimInstance Win32_Process | ForEach-Object { $_.CommandLine }",
            ],
            text=True,
            timeout=20,
        )
    except (OSError, subprocess.SubprocessError):
        return []
    return [line.strip() for line in raw.splitlines() if line.strip()]


def _wait_promo_gap(min_gap_s: float) -> str:
    from utils.line_tracker_pace import MIN_GAP_SECONDS

    gap = max(float(min_gap_s), float(MIN_GAP_SECONDS))
    blocked = _promo_block_reason()
    if blocked and blocked != "min_gap":
        return blocked
    _path, state = _shared_state()
    last = float(state.get("last_request_at") or 0)
    wait = gap - (time.time() - last) if last else 0.0
    if wait > 0:
        time.sleep(wait)
    blocked = _promo_block_reason()
    if blocked == "min_gap":
        return ""
    return blocked


def _mark_promo_request() -> None:
    from datetime import datetime
    from utils.line_tracker_pace import STATE_PATH, load_state, note_request, save_state

    state = load_state(STATE_PATH)
    note_request(state, datetime.now(_ET))
    save_state(STATE_PATH, state)
    _PACE_PATH.parent.mkdir(parents=True, exist_ok=True)
    _PACE_PATH.write_text(json.dumps({"last_request_at": time.time()}), encoding="utf-8")


def _live_leagues() -> list[tuple[str, int, str]]:
    from utils.pp_fetch_store import live_league_ids

    return live_league_ids(min_count=1)


def _fetch_league_cdp(page, league_id: str, *, gap_s: float) -> tuple[list, list]:
    blocked = _wait_promo_gap(gap_s)
    if blocked:
        raise RuntimeError(blocked)
    raw = page.evaluate(
        """async (lid) => {
            const ctrl = new AbortController();
            const timer = setTimeout(() => ctrl.abort(), 25000);
            try {
                const r = await fetch(
                    `https://api.prizepicks.com/projections?league_id=${lid}&per_page=250&single_stat=true`,
                    {
                        credentials: 'include',
                        signal: ctrl.signal,
                        headers: {
                            accept: 'application/json',
                            'x-requested-with': 'XMLHttpRequest',
                            referer: window.location.href,
                        },
                    }
                );
                let body = null;
                try { body = await r.json(); } catch (e) { body = null; }
                return { status: r.status, body };
            } finally {
                clearTimeout(timer);
            }
        }""",
        str(league_id),
    )
    _mark_promo_request()
    status = int((raw or {}).get("status") or 0)
    body = (raw or {}).get("body") or {}
    if status in (401, 403, 429):
        from utils.prizepicks_cdp import mark_datadome_cooldown

        mark_datadome_cooldown(minutes=240)
        raise RuntimeError(f"HTTP {status} for league {league_id}")
    if status != 200:
        raise RuntimeError(f"HTTP {status} for league {league_id}")
    # Paginate lightly (max 3 extra pages) so large boards still get scanned.
    data = list(body.get("data") or [])
    included = list(body.get("included") or [])
    for page_n in range(2, 5):
        if len(body.get("data") or []) < 250:
            break
        blocked = _wait_promo_gap(gap_s)
        if blocked:
            raise RuntimeError(blocked)
        more = page.evaluate(
            """async (args) => {
                const [lid, pageNum] = args;
                const ctrl = new AbortController();
                const timer = setTimeout(() => ctrl.abort(), 25000);
                try {
                    const r = await fetch(
                        `https://api.prizepicks.com/projections?league_id=${lid}&per_page=250&page=${pageNum}&single_stat=true`,
                        {
                            credentials: 'include',
                            signal: ctrl.signal,
                            headers: {
                                accept: 'application/json',
                                'x-requested-with': 'XMLHttpRequest',
                                referer: window.location.href,
                            },
                        }
                    );
                    let body = null;
                    try { body = await r.json(); } catch (e) { body = null; }
                    return { status: r.status, body };
                } finally {
                    clearTimeout(timer);
                }
            }""",
            [str(league_id), page_n],
        )
        _mark_promo_request()
        more_status = int((more or {}).get("status") or 0)
        if more_status in (401, 403, 429):
            from utils.prizepicks_cdp import mark_datadome_cooldown

            mark_datadome_cooldown(minutes=240)
            raise RuntimeError(f"HTTP {more_status} for league {league_id}")
        if more_status != 200:
            break
        body = (more or {}).get("body") or {}
        chunk = list(body.get("data") or [])
        if not chunk:
            break
        data.extend(chunk)
        included.extend(list(body.get("included") or []))
        if len(chunk) < 250:
            break
    return data, included


def _board_roots() -> list[Path]:
    roots = [_REPO]
    if _LIVE.is_dir() and _LIVE.resolve() != _REPO.resolve():
        roots.append(_LIVE)
    return roots


def _discount_from_saved(row: dict, board: str) -> dict | None:
    pick = str(row.get("pick_type") or "").strip()
    flash = row.get("flash_sale_line") or row.get("flash_sale_line_score")
    promo = row.get("is_promo")
    if isinstance(promo, str):
        promo_on = promo.strip().lower() in {"1", "true", "yes", "y"}
    else:
        promo_on = bool(promo)
    if pick.lower() != "discount" and not promo_on and flash in (None, ""):
        return None
    line = row.get("line")
    if line in (None, ""):
        line = row.get("current_line")
    original = row.get("pp_original_line")
    if original in (None, ""):
        original = row.get("original_line") or row.get("standard_line")
    return {
        "projection_id": str(row.get("projection_id") or row.get("pp_projection_id") or ""),
        "league_id": str(row.get("league_id") or ""),
        "board": board or str(row.get("sport") or row.get("league") or ""),
        "period": str(row.get("period") or ""),
        "player": str(row.get("player") or ""),
        "prop": str(row.get("prop") or row.get("prop_type") or ""),
        "pick_type": "Discount",
        "playable_line": line,
        "original_line": original,
        "flash_sale_line": flash,
        "is_promo": int(promo_on),
        "odds_type_raw": pick,
        "start_time": str(row.get("start_time") or ""),
    }


_INVENTORY_LOG = _LIVE / "data" / "reports" / "pp_board_inventory.jsonl"
_INVENTORY_LOG_LOCAL = _REPO / "data" / "reports" / "pp_board_inventory.jsonl"


def _prop_col(frame) -> str:
    for col in ("prop_type", "prop", "stat_type", "market"):
        if col in frame.columns:
            return col
    return ""


def _league_col(frame) -> str:
    for col in ("league", "sport", "board", "league_name"):
        if col in frame.columns:
            return col
    return ""


def _inventory_frame(frame, board: str, source_path: Path) -> dict:
    """Per-league + per-prop-type counts from one saved board (no network)."""
    from collections import Counter

    prop_c = _prop_col(frame)
    league_c = _league_col(frame)
    by_prop: Counter[str] = Counter()
    by_league: Counter[str] = Counter()
    n = int(len(frame))
    if prop_c:
        for v in frame[prop_c].astype(str).fillna("").tolist():
            label = v.strip() or "unknown"
            by_prop[label] += 1
    if league_c:
        for v in frame[league_c].astype(str).fillna("").tolist():
            by_league[v.strip() or board or "unknown"] += 1
    else:
        by_league[board or "unknown"] = n

    groups = {"core": 0, "shooting_volume": 0, "other": 0}
    try:
        if str(_LIVE) not in sys.path:
            sys.path.insert(0, str(_LIVE))
        from utils.pp_fetch_prop_mix import classify_prop_group, prop_mix_from_props

        if prop_c and str(board or "").upper() in {
            "NBA",
            "NBAP",
            "NBA1H",
            "NBA1Q",
            "WNBA",
            "WNBA1H",
            "WNBA1Q",
            "CBB",
            "WCBB",
        }:
            mix = prop_mix_from_props(frame[prop_c].tolist(), sport=board)
            groups = dict(mix.get("by_group") or groups)
        else:
            for label, cnt in by_prop.items():
                groups[classify_prop_group(label)] = groups.get(
                    classify_prop_group(label), 0
                ) + cnt
    except Exception:
        # Fallback: keyword buckets without live-tree util.
        for label, cnt in by_prop.items():
            low = label.lower()
            if any(
                x in low
                for x in (
                    "fg attempted",
                    "fg made",
                    "ft attempted",
                    "ft made",
                    "2-pt",
                    "2pt",
                    "3-pt attempted",
                    "3pt attempted",
                    "personal foul",
                    "fouls",
                )
            ):
                groups["shooting_volume"] += cnt
            elif any(
                x in low
                for x in (
                    "point",
                    "rebound",
                    "assist",
                    "3-pt made",
                    "3pt made",
                    "steal",
                    "block",
                    "turnover",
                )
            ):
                groups["core"] += cnt
            else:
                groups["other"] += cnt

    return {
        "board": board,
        "source_path": str(source_path),
        "n_rows": n,
        "by_league": dict(sorted(by_league.items(), key=lambda kv: (-kv[1], kv[0]))),
        "by_prop_type": dict(sorted(by_prop.items(), key=lambda kv: (-kv[1], kv[0]))),
        "by_group": groups,
        "has_shooting_volume": int(groups.get("shooting_volume") or 0) > 0,
    }


def _write_inventory(entries: list[dict]) -> None:
    if not entries:
        return
    payload = {
        "ts_et": _stamp(),
        "source": "promo_watcher_disk",
        "prizepicks_calls": 0,
        "n_boards": len(entries),
        "boards": entries,
        "league_totals": {},
        "nba_has_shooting_volume": False,
    }
    league_totals: dict[str, int] = {}
    for ent in entries:
        for lg, n in (ent.get("by_league") or {}).items():
            league_totals[lg] = league_totals.get(lg, 0) + int(n)
        if str(ent.get("board") or "").upper() in {"NBA", "NBAP"} and ent.get(
            "has_shooting_volume"
        ):
            payload["nba_has_shooting_volume"] = True
    payload["league_totals"] = dict(
        sorted(league_totals.items(), key=lambda kv: (-kv[1], kv[0]))
    )
    line = json.dumps(payload, ensure_ascii=False, default=str) + "\n"
    for path in (_INVENTORY_LOG, _INVENTORY_LOG_LOCAL):
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as fh:
                fh.write(line)
        except OSError as exc:
            print(f"  [promo-watch] inventory log skip {path}: {exc}")
    print(
        f"[promo-watch] inventory boards={len(entries)} leagues={len(league_totals)} "
        f"nba_shooting={payload['nba_has_shooting_volume']} -> {_INVENTORY_LOG.name}"
    )


def _read_saved_boards() -> tuple[list[dict], int]:
    """Read the newest saved board for each sport. No network."""
    import pandas as pd

    rows: list[dict] = []
    boards = 0
    seen_files: set[str] = set()
    inventory: list[dict] = []
    for root in _board_roots():
        raw_root = root / "data" / "ledger" / "raw_boards"
        if raw_root.is_dir():
            newest: dict[str, Path] = {}
            for path in raw_root.glob("sport=*/fetched=*/board.parquet"):
                sport = path.parent.parent.name.split("=", 1)[-1]
                prev = newest.get(sport)
                if prev is None or path.stat().st_mtime >= prev.stat().st_mtime:
                    newest[sport] = path
            for sport, path in newest.items():
                key = str(path.resolve())
                if key in seen_files:
                    continue
                seen_files.add(key)
                boards += 1
                frame = pd.read_parquet(path)
                inventory.append(_inventory_frame(frame, sport, path))
                for rec in frame.to_dict(orient="records"):
                    hit = _discount_from_saved(rec, sport)
                    if hit and hit["projection_id"]:
                        rows.append(hit)
        tracker = root / "data" / "ledger" / "prop_tracker"
        if tracker.is_dir():
            for path in tracker.glob("sport=*/current.parquet"):
                key = str(path.resolve())
                if key in seen_files:
                    continue
                seen_files.add(key)
                sport = path.parent.name.split("=", 1)[-1]
                boards += 1
                frame = pd.read_parquet(path)
                inventory.append(_inventory_frame(frame, sport, path))
                for rec in frame.to_dict(orient="records"):
                    hit = _discount_from_saved(rec, sport)
                    if hit and hit["projection_id"]:
                        rows.append(hit)
        outputs = root / "outputs"
        if outputs.is_dir():
            dates = sorted((p for p in outputs.iterdir() if p.is_dir()), reverse=True)[:2]
            for day in dates:
                for path in day.rglob("step1*.csv"):
                    key = str(path.resolve())
                    if key in seen_files or path.stat().st_size < 40:
                        continue
                    seen_files.add(key)
                    boards += 1
                    try:
                        frame = pd.read_csv(path)
                    except Exception:
                        continue
                    board = path.parent.name.upper()
                    inventory.append(_inventory_frame(frame, board, path))
                    for rec in frame.to_dict(orient="records"):
                        hit = _discount_from_saved(rec, board)
                        if hit and hit["projection_id"]:
                            rows.append(hit)
    try:
        _write_inventory(inventory)
    except Exception as exc:
        print(f"  [promo-watch] inventory failed: {exc}")
    return rows, boards


def run(*, cooldown_s: float = _DEFAULT_COOLDOWN_S, dry_run: bool = False) -> int:
    started = _stamp()
    all_rows, n_leagues = _read_saved_boards()
    n_discount = len(all_rows)
    seen_ids = {row["projection_id"] for row in all_rows}
    print(f"[promo-watch] saved boards={n_leagues} discount={n_discount} prizepicks_calls=0")
    if dry_run:
        print(json.dumps(all_rows[:20], indent=2, default=str))
        print(f"[promo-watch] dry-run rows={len(all_rows)} prizepicks_calls=0")
        return 0

    conn = _connect()
    try:
        n_new, n_gone = _upsert(conn, all_rows, seen_ids)
        conn.execute(
            "INSERT INTO watch_runs (started_at, finished_at, n_leagues, n_discount, n_new, n_gone, skipped) "
            "VALUES (?, ?, ?, ?, ?, ?, '')",
            (started, _stamp(), n_leagues, n_discount, n_new, n_gone),
        )
        conn.commit()
    finally:
        conn.close()

    print(
        f"[promo-watch] done leagues={n_leagues} discount={n_discount} "
        f"new={n_new} gone={n_gone}"
    )
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--cooldown", type=float, default=_DEFAULT_COOLDOWN_S)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    return run(cooldown_s=max(1.0, float(args.cooldown)), dry_run=bool(args.dry_run))


if __name__ == "__main__":
    raise SystemExit(main())
