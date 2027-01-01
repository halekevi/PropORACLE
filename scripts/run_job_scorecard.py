#!/usr/bin/env python3
"""One pass/fail scorecard after a job. Alerts only when a check fails."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _ticket_slips(payload) -> int:
    if not isinstance(payload, dict):
        return 0
    n = 0
    for group in payload.get("groups") or []:
        if isinstance(group, dict):
            n += len(group.get("tickets") or [])
    return n


def _shadow_date(path: Path) -> str:
    payload = _read_json(path)
    if not isinstance(payload, dict):
        return ""
    return str(payload.get("date") or payload.get("slate_date") or "")[:10]


def _step_d_seconds(root: Path) -> float | None:
    """Wall seconds from the newest STEP D start/ok pair in task logs."""
    logs = root / "logs"
    if not logs.is_dir():
        return None
    newest = None
    newest_mtime = -1.0
    for path in list(logs.glob("task_*.log")) + list(logs.glob("run_daily_child_*.log")):
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        if mtime > newest_mtime:
            newest_mtime = mtime
            newest = path
    if newest is None:
        return None
    try:
        text = newest.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    start = None
    end = None
    for line in text.splitlines():
        if "STEP D - Combined slate: START" in line and line.startswith("["):
            start = line[1:9]
            end = None
        elif "STEP D - Combined slate: OK" in line and line.startswith("["):
            end = line[1:9]
    if start and end:
        try:
            sh, sm, ss = (int(x) for x in start.split(":"))
            eh, em, es = (int(x) for x in end.split(":"))
            delta = (eh * 3600 + em * 60 + es) - (sh * 3600 + sm * 60 + ss)
            if delta < 0:
                delta += 24 * 3600
            return float(delta)
        except ValueError:
            pass
    marker = "[PHASE] done at "
    idx = text.rfind(marker)
    if idx < 0:
        return None
    tail = text[idx + len(marker) :].split("s", 1)[0].strip()
    try:
        return float(tail)
    except ValueError:
        return None


def run_checks(root: Path, slate: str, job: str) -> list[dict]:
    checks: list[dict] = []

    def add(name: str, ok: bool, detail: str) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    tickets_path = root / "ui_runner" / "templates" / "tickets_latest.json"
    tickets = _read_json(tickets_path)
    slips = _ticket_slips(tickets)
    ticket_date = str((tickets or {}).get("date") or "")[:10] if isinstance(tickets, dict) else ""
    add(
        "tickets_nonempty",
        slips > 0,
        f"slips={slips} date={ticket_date or 'missing'}",
    )
    if slate and ticket_date:
        add("tickets_date", ticket_date == slate, f"card={ticket_date} expect={slate}")

    tennis_step8 = root / "outputs" / slate / "tennis" / "step8_tennis_direction_clean.xlsx"
    tennis_json = _read_json(root / "ui_runner" / "templates" / "slate_sport_tennis.json")
    tennis_rows = 0
    if isinstance(tennis_json, dict) and isinstance(tennis_json.get("rows"), list):
        tennis_rows = len(tennis_json["rows"])
    if tennis_step8.is_file():
        add("tennis_board", tennis_rows > 0, f"step8 exists rows={tennis_rows}")
    else:
        add("tennis_board", True, "no tennis step8")

    seconds = _step_d_seconds(root)
    if seconds is None:
        add("ticket_seconds", True, "no STEP D timing in latest task log")
    else:
        add("ticket_seconds", seconds < 1500, f"step_d={seconds:.0f}s cap=1500")

    if job.startswith("free-"):
        for label, name in (
            ("strong_standard_shadow", "strong_standard_shadow_latest.json"),
            ("goblin_opt3_shadow", "winrate_goblin_opt3_shadow_latest.json"),
        ):
            got = _shadow_date(root / "ui_runner" / "data" / name)
            add(label, got == slate, f"latest={got or 'missing'} expect={slate}")
        shrink = _shadow_date(root / "ui_runner" / "data" / "standard_player_shrink_shadow_latest.json")
        dated = sorted(
            p.name[len("standard_player_shrink_shadow_") : -5]
            for p in (root / "ui_runner" / "data").glob("standard_player_shrink_shadow_????-??-??.json")
        )
        newest = dated[-1] if dated else ""
        add(
            "player_shrink_pointer",
            (not newest) or shrink == newest,
            f"latest={shrink or 'missing'} newest_dated={newest or 'none'}",
        )

    publish = _read_json(root / "logs" / "LAST_PUBLISH_STATUS.json")
    if isinstance(publish, dict):
        add("publish", bool(publish.get("ok")), f"stage={publish.get('stage')} at={publish.get('at')}")
    return checks


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--root", default=str(ROOT))
    ap.add_argument("--date", default="")
    ap.add_argument("--job", default="manual")
    args = ap.parse_args()
    root = Path(args.root)
    slate = str(args.date or "").strip()[:10]
    checks = run_checks(root, slate, str(args.job or "manual"))
    failed = [c for c in checks if not c["ok"]]
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    line = {
        "at": stamp,
        "job": args.job,
        "slate": slate,
        "ok": not failed,
        "checks": checks,
    }
    out = root / "logs" / "job_scorecard_latest.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(line, indent=2) + "\n", encoding="utf-8")
    hist = root / "logs" / "job_scorecard.jsonl"
    with hist.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(line, ensure_ascii=False) + "\n")
    for check in checks:
        mark = "PASS" if check["ok"] else "FAIL"
        print(f"[scorecard] {mark} {check['name']}: {check['detail']}")
    if not failed:
        print("[scorecard] OK")
        return 0
    reason = "; ".join(f"{c['name']} {c['detail']}" for c in failed)
    try:
        from utils.pipeline_alerts import emit_pipeline_alert

        emit_pipeline_alert("scorecard", f"{args.job} {slate}: {reason}", critical=True)
    except Exception as exc:
        print(f"[scorecard] alert skipped: {exc}")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
