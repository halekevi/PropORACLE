#!/usr/bin/env python3
"""Build a pasteable end-of-run fetch report from artifacts already on disk.

No PrizePicks calls. Reads step1_fetch_status.json, step1 CSV row counts,
step_timings.jsonl, soft_pull plan, cooldown stamp, and optional publish stamp.
Also runs the observe-only ESPN slate radar for the same slate and embeds its
table (complete / partial / failed / off_slate). Failed sports are written as
the next window's refill list; partial is attention-only (no auto-refetch).

  py -3.14 scripts/write_run_report.py --date 2026-12-18 --window 9PM
  -> data/reports/run_report_2026-12-18_9PM.txt
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

_ET = ZoneInfo("America/New_York")
_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

# outputs/<date>/<dir> layout used by late_fetch / run_pipeline.
_SPORT_DIRS: list[tuple[str, str]] = [
    ("NBA", "nba"),
    ("NBA1H", "nba1h"),
    ("NBA1Q", "nba1q"),
    ("NHL", "nhl"),
    ("NHL1P", "nhl1p"),
    ("Soccer", "soccer"),
    ("Soccer1H", "soccer1h"),
    ("Tennis", "tennis"),
    ("Golf", "golf"),
    ("EuroGolf", "eurogolf"),
    ("NFL", "nfl"),
    ("NFL1Q", "nfl1q"),
    ("NFL1H", "nfl1h"),
    ("CBB", "cbb"),
    ("CBB1H", "cbb1h"),
    ("WCBB", "wcbb"),
    ("CFB", "cfb"),
    ("CFB1H", "cfb1h"),
    ("WNBA", "wnba"),
    ("MLB", "mlb"),
]

_STEP1_TIMING_RE = re.compile(
    r"(?i)\b(NBA|NBA1H|NBA1Q|NHL|NHL1P|Soccer|Soccer1H|Tennis|Golf|EuroGolf|NFL|NFL1Q|NFL1H|"
    r"CBB|CBB1H|WCBB|CFB|CFB1H|WNBA|MLB)\b.*\bstep1\b|\bstep1\b.*\b(NBA|NBA1H|NBA1Q|NHL|"
    r"NHL1P|Soccer|Soccer1H|Tennis|Golf|EuroGolf|NFL|NFL1Q|NFL1H|CBB|CBB1H|WCBB|CFB|CFB1H|WNBA|MLB)\b"
)


def _now_et() -> datetime:
    return datetime.now(_ET)


def _read_json(path: Path) -> Any | None:
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def _csv_rows(path: Path) -> int:
    if not path.is_file():
        return 0
    try:
        with path.open("r", encoding="utf-8", newline="") as fh:
            return max(0, sum(1 for _ in csv.reader(fh)) - 1)
    except OSError:
        return 0


def _find_step1_csv(sport_dir: Path) -> Path | None:
    if not sport_dir.is_dir():
        return None
    cands = sorted(sport_dir.glob("step1*.csv"), key=lambda p: p.stat().st_mtime, reverse=True)
    return cands[0] if cands else None


def _normalize_window(raw: str) -> str:
    w = (raw or "").strip().upper().replace(" ", "")
    if w == "9AM":
        return "9AM"
    if w == "9":
        # Launch ExtraArgs once mangled 945AM → 9. Keep that mangled label
        # distinct from the real 9 AM window.
        return "9"
    if "945" in w:
        return "945AM"
    if w in {"9PM", "21", "2100"}:
        return "9PM"
    if w in {"5AM", "345", "345AM", "0345", "3:45", "3:45AM"}:
        return "5AM"
    if w in {"1AM", "1030", "1030AM", "430", "430PM", "4:30", "8AM"}:
        return w
    return w or "unknown"


def _cooldown_info(root: Path) -> tuple[bool, str]:
    stamp = root / "data" / "cache" / "pp_datadome_cooldown.stamp"
    if not stamp.is_file():
        return False, "inactive"
    try:
        until = float(stamp.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return False, "inactive (unreadable stamp)"
    left = int(until - time.time())
    if left <= 0:
        return False, "inactive (stamp expired)"
    until_et = datetime.fromtimestamp(until, tz=_ET).strftime("%Y-%m-%d %H:%M ET")
    return True, f"ACTIVE ~{left // 60}m left (until {until_et})"


def _canonicalize_reason(
    *,
    status: str,
    reason: str,
    blocked: bool,
    rows: int,
    timing_exit: int | None,
    soft_skip: str,
) -> str:
    r = (reason or "").strip()
    rl = r.lower()
    st = (status or "").strip().lower()

    if soft_skip:
        return soft_skip
    if timing_exit == 124 or "timeout" in rl:
        return "timeout"
    if blocked or "403" in rl or "datadome" in rl or "cooldown" in rl:
        if "skip" in rl or st in {"failed", ""}:
            if "skip" in rl or "cooldown" in rl:
                return "skipped_cooldown"
            return "403_blocked"
        return "403_blocked"
    if "leagues_count_zero" in rl or "zero_count" in rl:
        return "skipped_zero_count"
    if "empty_after_ok" in rl:
        return "empty_after_ok_fetch"
    if st == "ok":
        return "ok" if rows > 0 else "empty_after_ok_fetch"
    if st == "not_posted_yet" or "not_posted" in rl:
        return "not_posted_yet"
    if st == "no_slate":
        return "no_slate"
    if st == "failed":
        return r if r else "failed"
    if not st and not r:
        return "not_attempted"
    return r or st or "unknown"


def _method_from_reason(reason: str, status: str) -> str:
    blob = f"{reason} {status}".lower()
    if "cdp" in blob:
        return "cdp"
    if "playwright" in blob:
        return "playwright"
    if "http" in blob:
        return "http"
    if "leagues_count" in blob or "zero_count" in blob:
        return "skip"
    if "cooldown" in blob or "soft_pull" in blob or "skip" in blob:
        return "skip"
    if status == "ok":
        return "http?"
    return "-"


def _load_step_timings(root: Path, window: str, started: str | None) -> dict[str, dict[str, Any]]:
    path = root / "data" / "cache" / "step_timings.jsonl"
    if not path.is_file():
        return {}
    out: dict[str, dict[str, Any]] = {}
    started_ts = None
    if started:
        try:
            started_ts = datetime.fromisoformat(started.replace("Z", "+00:00"))
        except ValueError:
            started_ts = None
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return {}
    # Prefer recent lines (last ~400) so the file does not grow into a full scan cost.
    for line in lines[-400:]:
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            continue
        label = str(rec.get("label") or "")
        m = _STEP1_TIMING_RE.search(label)
        if not m:
            if "step1" not in label.lower():
                continue
            sport = label.split()[0] if label.split() else ""
        else:
            sport = (m.group(1) or m.group(2) or "").strip()
        if not sport:
            continue
        sport_u = sport.upper()
        ts_raw = str(rec.get("ts") or "")
        if started_ts and ts_raw:
            try:
                ts = datetime.fromisoformat(ts_raw)
                if ts.tzinfo is None:
                    ts = ts.replace(tzinfo=_ET)
                if ts < started_ts.astimezone(ts.tzinfo) if started_ts.tzinfo else ts.replace(tzinfo=_ET):
                    # Keep if within 6h before started (clock skew / missing started).
                    pass
            except ValueError:
                pass
        prev = out.get(sport_u)
        # Keep latest matching step1 timing for this sport.
        if prev is None or str(rec.get("ts") or "") >= str(prev.get("ts") or ""):
            out[sport_u] = {
                "seconds": rec.get("seconds"),
                "exit_code": rec.get("exit_code"),
                "ts": rec.get("ts"),
                "label": label,
            }
    return out


def _soft_pull_plan(root: Path, slate: str) -> tuple[dict[str, str], dict[str, Any] | None]:
    plan = _read_json(root / "data" / "cache" / f"soft_pull_plan_{slate}.json")
    if not isinstance(plan, dict):
        return {}, None
    skips: dict[str, str] = {}
    for sp in plan.get("skip_fresh") or []:
        skips[str(sp).upper()] = "skipped_fresh"
    for sp in plan.get("skip_no_game") or []:
        skips[str(sp).upper()] = "skipped_no_game"
    for sp in plan.get("skip_window") or []:
        skips[str(sp).upper()] = "skipped_window"
    return skips, plan


def _publish_mtime(root: Path) -> str:
    for rel in (
        "logs/LAST_PUBLISH_STATUS.json",
        "ui_runner/templates/tickets_latest.json",
    ):
        p = root / rel
        if p.is_file():
            try:
                m = datetime.fromtimestamp(p.stat().st_mtime, tz=_ET)
                return m.strftime("%Y-%m-%d %H:%M:%S ET") + f" ({rel})"
            except OSError:
                continue
    return "-"


def _run_espn_radar(
    *,
    root: Path,
    slate: str,
    window: str,
    skip_radar: bool = False,
) -> dict[str, Any]:
    """ESPN-only slate check. Never calls PrizePicks. Fail-open on errors."""
    empty: dict[str, Any] = {
        "ok": False,
        "error": "",
        "rows": [],
        "failed": [],
        "partial": [],
        "refill": [],
        "espn_http_calls": 0,
        "prizepicks_calls": 0,
        "payload": None,
    }
    if skip_radar:
        empty["error"] = "skipped"
        return empty
    try:
        from utils.espn_slate_radar import run_radar, write_radar_report
    except Exception as exc:  # noqa: BLE001
        empty["error"] = f"import:{exc}"
        return empty
    try:
        payload = run_radar(root=root, slate=slate)
        # Always 0 PP; keep the radar JSON next to other reports.
        try:
            write_radar_report(payload, root=root)
        except OSError as exc:
            empty["error"] = f"write_radar:{exc}"
        rows = list(payload.get("sports") or [])
        failed = [
            str(r.get("sport") or "").upper()
            for r in rows
            if str(r.get("status") or "").lower() == "failed"
        ]
        partial = [
            str(r.get("sport") or "").upper()
            for r in rows
            if str(r.get("status") or "").lower() == "partial"
        ]
        not_posted = [
            str(r.get("sport") or "").upper()
            for r in rows
            if str(r.get("status") or "").lower() == "not_posted_yet"
        ]
        # Official: only failed (ESPN games, empty board) auto-refills next window.
        refill = list(dict.fromkeys(failed))
        out = {
            "ok": True,
            "error": empty.get("error") or "",
            "rows": rows,
            "failed": failed,
            "partial": partial,
            "not_posted_yet": not_posted,
            "refill": refill,
            "espn_http_calls": int(payload.get("espn_http_calls_total") or 0),
            "prizepicks_calls": int(payload.get("prizepicks_calls") or 0),
            "payload": payload,
        }
        _write_radar_refill(root=root, slate=slate, window=window, radar=out)
        return out
    except Exception as exc:  # noqa: BLE001
        empty["error"] = f"radar:{exc}"
        return empty


def _write_radar_refill(
    *,
    root: Path,
    slate: str,
    window: str,
    radar: dict[str, Any],
) -> Path | None:
    """Persist failed-only refill list for the next soft-pull window."""
    win = _normalize_window(window)
    body = {
        "slate": str(slate)[:10],
        "from_window": win,
        "generated_at": _now_et().isoformat(),
        "failed": list(radar.get("failed") or []),
        "partial": list(radar.get("partial") or []),
        "refill": list(radar.get("refill") or []),
        "refill_rule": "failed_only (ESPN games + empty board); partial is attention-only",
        "espn_http_calls": int(radar.get("espn_http_calls") or 0),
        "prizepicks_calls": int(radar.get("prizepicks_calls") or 0),
    }
    try:
        cache = root / "data" / "cache"
        reports = root / "data" / "reports"
        cache.mkdir(parents=True, exist_ok=True)
        reports.mkdir(parents=True, exist_ok=True)
        latest = cache / "espn_radar_refill_latest.json"
        latest.write_text(json.dumps(body, indent=2), encoding="utf-8")
        stamped = reports / f"espn_radar_refill_{slate}_{win}.json"
        stamped.write_text(json.dumps(body, indent=2), encoding="utf-8")
        return latest
    except OSError:
        return None


def _format_radar_section(radar: dict[str, Any]) -> list[str]:
    lines = [
        "espn_slate_radar (ESPN only; prizepicks_calls=0):",
    ]
    if not radar.get("ok"):
        lines.append(f"  (radar unavailable: {radar.get('error') or 'unknown'})")
        return lines
    lines.append(
        f"  espn_calls={radar.get('espn_http_calls')}  "
        f"refill=[{','.join(radar.get('refill') or []) or '-'}]  "
        f"partial_attention=[{','.join(radar.get('partial') or []) or '-'}]"
    )
    lines.append(
        f"  {'sport':<8} {'espn':>5} {'board':>6} {'rows':>6}  status  mismatch"
    )
    for row in radar.get("rows") or []:
        lines.append(
            f"  {str(row.get('sport') or ''):<8} "
            f"{int(row.get('espn_games_expected') or 0):>5} "
            f"{int(row.get('pp_board_games_found') or 0):>6} "
            f"{int(row.get('pp_board_rows') or 0):>6}  "
            f"{row.get('status')}  {row.get('mismatch_flag')}"
        )
    if radar.get("error"):
        lines.append(f"  note: {radar['error']}")
    return lines


def build_report(
    *,
    root: Path,
    slate: str,
    window: str,
    started: str = "",
    note: str = "",
    exit_code: int | None = None,
    skip_radar: bool = False,
) -> str:
    win = _normalize_window(window)
    now = _now_et()
    cd_active, cd_msg = _cooldown_info(root)

    soft_skips, plan = _soft_pull_plan(root, slate)
    timings = _load_step_timings(root, win, started or None)
    radar = _run_espn_radar(
        root=root, slate=slate, window=win, skip_radar=skip_radar
    )

    lines: list[str] = []
    lines.append(f"PropORACLE run report  slate={slate}  window={win}")
    lines.append(f"generated: {now.strftime('%Y-%m-%d %H:%M:%S ET')}")
    if started:
        lines.append(f"run_started: {started}")
    if note:
        lines.append(f"note: {note}")
    stale = _read_json(root / "data" / "cache" / "score_stale_boards.json")
    if isinstance(stale, dict) and str(stale.get("slate") or "")[:10] == str(slate)[:10]:
        boards = [str(b) for b in (stale.get("boards") or []) if str(b).strip()]
        if boards:
            lines.append(f"stale_boards: {', '.join(boards)}")
    if exit_code is not None:
        lines.append(f"script_exit: {exit_code}")
    lines.append(f"cooldown: {cd_msg}")
    if plan:
        fetch = ",".join(plan.get("fetch") or []) or "-"
        lines.append(f"soft_pull_fetch: [{fetch}]")
    lines.append(f"publish_artifact: {_publish_mtime(root)}")
    lines.append(
        f"radar_refill_next: [{','.join(radar.get('refill') or []) or '-'}] "
        f"(failed only; partial is look-only)"
    )
    lines.append("")
    lines.append(
        f"{'SPORT':<10} {'STATUS':<10} {'ROWS':>6} {'SECS':>7} {'METHOD':<8} REASON"
    )
    lines.append("-" * 78)

    nba_fetched_at = "-"
    rows_out: list[tuple[str, str, int, str, str, str]] = []

    for sport, folder in _SPORT_DIRS:
        sport_dir = root / "outputs" / slate / folder
        st_path = sport_dir / "step1_fetch_status.json"
        st = _read_json(st_path) if st_path.is_file() else None
        if not isinstance(st, dict):
            st = {}
        status = str(st.get("status") or "").strip().lower()
        reason = str(st.get("reason") or "").strip()
        blocked = bool(st.get("blocked"))
        fetched_at = str(st.get("at") or "").strip()

        step1 = _find_step1_csv(sport_dir)
        rows = _csv_rows(step1) if step1 else 0
        # Prefer status output path when present.
        out_path = str(st.get("output") or "")
        if out_path:
            p = Path(out_path)
            if p.is_file():
                rows = _csv_rows(p)

        timing = timings.get(sport.upper()) or timings.get(sport) or {}
        secs = timing.get("seconds")
        timing_exit = timing.get("exit_code")
        try:
            timing_exit_i = int(timing_exit) if timing_exit is not None else None
        except (TypeError, ValueError):
            timing_exit_i = None

        soft = soft_skips.get(sport.upper(), "")
        # Soft-pull skip wins unless this run rewrote step1_fetch_status after start.
        if soft and fetched_at and started:
            try:
                at_dt = datetime.fromisoformat(fetched_at)
                st_dt = datetime.fromisoformat(started.replace("Z", "+00:00"))
                if at_dt.tzinfo is None:
                    at_dt = at_dt.replace(tzinfo=_ET)
                if st_dt.tzinfo is None:
                    st_dt = st_dt.replace(tzinfo=_ET)
                if at_dt >= st_dt:
                    soft = ""
            except ValueError:
                pass

        code = _canonicalize_reason(
            status=status,
            reason=reason,
            blocked=blocked,
            rows=rows,
            timing_exit=timing_exit_i,
            soft_skip=soft,
        )
        if not status and soft:
            status = "skipped"
        elif not status and rows > 0:
            status = "ok?"
            if code == "not_attempted":
                code = "ok_inferred"
        elif not status:
            status = "—"

        method = _method_from_reason(reason or code, status)
        secs_s = f"{float(secs):.0f}" if isinstance(secs, (int, float)) else "-"
        if sport.upper() == "NBA" and fetched_at:
            nba_fetched_at = fetched_at

        rows_out.append((sport, status, rows, secs_s, method, code))

    # Summary NBA line near the top (after we scanned).
    # Insert after cooldown block.
    insert_at = 3
    for i, ln in enumerate(lines):
        if ln.startswith("cooldown:"):
            insert_at = i + 1
            break
    lines.insert(insert_at, f"nba_fetched_at: {nba_fetched_at}")

    for sport, status, rows, secs_s, method, code in rows_out:
        lines.append(
            f"{sport:<10} {status:<10} {rows:>6} {secs_s:>7} {method:<8} {code}"
        )

    # Fetch-status attention + radar gaps (failed + partial).
    attn = [
        r
        for r in rows_out
        if r[5]
        in {
            "403_blocked",
            "timeout",
            "skipped_cooldown",
            "empty_after_ok_fetch",
            "skipped_zero_count",
        }
        or (r[1] == "failed")
    ]
    attn_lines: list[str] = ["attention:"]
    if not attn and not radar.get("failed") and not radar.get("partial") and not radar.get("not_posted_yet"):
        attn_lines.append("  (none — no failed/blocked/timeout/radar gaps)")
    else:
        for sport, status, rows, secs_s, method, code in attn:
            attn_lines.append(
                f"  {sport}: {code} (status={status} rows={rows} method={method})"
            )
        for sp in radar.get("failed") or []:
            attn_lines.append(f"  {sp}: radar_failed (refill next window)")
        for sp in radar.get("partial") or []:
            attn_lines.append(f"  {sp}: radar_partial (look only — no auto-refetch)")
        for sp in radar.get("not_posted_yet") or []:
            attn_lines.append(f"  {sp}: not posted yet (board rows are on another date)")

    # Attention block at the top (after header metadata), then again before radar.
    top_at = 0
    for i, ln in enumerate(lines):
        if ln.startswith("radar_refill_next:"):
            top_at = i + 1
            break
    for offset, ln in enumerate(attn_lines):
        lines.insert(top_at + offset, ln)
    lines.insert(top_at + len(attn_lines), "")

    lines.append("")
    lines.extend(_format_radar_section(radar))
    lines.append("")
    lines.append(f"report_path: data/reports/run_report_{slate}_{win}.txt")
    return "\n".join(lines) + "\n"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", required=True, help="Slate YYYY-MM-DD")
    ap.add_argument("--window", required=True, help="9PM | 5AM | 945AM | …")
    ap.add_argument("--root", default=str(_REPO))
    ap.add_argument("--started", default="", help="ISO start time for this run")
    ap.add_argument("--note", default="", help="Free-text note (abort reason, timeout, …)")
    ap.add_argument("--exit-code", type=int, default=None)
    ap.add_argument(
        "--skip-radar",
        action="store_true",
        help="Skip ESPN radar (offline tests / no network)",
    )
    ap.add_argument(
        "--out",
        default="",
        help="Override output path (default data/reports/run_report_<date>_<window>.txt)",
    )
    args = ap.parse_args()
    root = Path(args.root)
    win = _normalize_window(args.window)
    # Fix soft_pull return typing by calling cleanly here.
    text = build_report(
        root=root,
        slate=args.date,
        window=win,
        started=args.started,
        note=args.note,
        exit_code=args.exit_code,
        skip_radar=bool(args.skip_radar),
    )
    out = Path(args.out) if args.out else root / "data" / "reports" / f"run_report_{args.date}_{win}.txt"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text, encoding="utf-8")
    # Also write a stable "latest" pointer for the window.
    latest = root / "data" / "reports" / f"run_report_latest_{win}.txt"
    try:
        latest.write_text(text, encoding="utf-8")
    except OSError:
        pass
    print(str(out))
    print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
