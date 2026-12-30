"""Offline coverage by board and ET game day. Requires python-calamine.

Example: py -3.14 scripts/audit_slate_coverage.py --end 2026-12-28 --out H:/reports
Reads retained snapshots only. Does not fetch, write grading inputs or publish.
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from collections import Counter, defaultdict, deque
from datetime import date, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo

from python_calamine import CalamineWorkbook

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from utils.pp_boards import BOARDS, boards_for_run

ET = ZoneInfo("America/New_York")
SETTLED = {"HIT", "MISS", "PUSH"}


def norm(value):
    return " ".join(str(value).casefold().split())


def face(row, sport=""):
    """Use a multiset, not a many-to-many join or a player-only fallback."""
    line = row.get("line", "")
    try:
        line = format(float(line), ".12g")
    except (ValueError, TypeError):
        line = str(line)
    prop = norm(row.get("prop") or row.get("prop_type") or row.get("prop_type_norm", ""))
    if sport == "wcbb":
        prop = {"points": "pts", "rebounds": "reb", "assists": "ast", "3-pt made": "fg3m",
                "pts+rebs+asts": "pra", "pts+rebs": "pr", "pts+asts": "pa"}.get(prop, prop)
    return (
        norm(row.get("player", "")), prop,
        norm(row.get("pick_type", "")),
        line,
        norm(row.get("direction") or row.get("bet_direction") or row.get("final_bet_direction", "")),
    )


@lru_cache(maxsize=10000)
def event_day(raw, day):
    value = str(raw).strip()
    try:
        if re.match(r"^\d{1,2}/\d{1,2}\s", value):
            month, dom = map(int, value.split()[0].split("/"))
            return date(int(day[:4]), month, dom).isoformat()
        dt = datetime.fromisoformat(value)
        return (dt.astimezone(ET) if dt.tzinfo else dt).date().isoformat()
    except ValueError:
        return ""


def row_day(row, day):
    for k in ("game_date", "start_time", "game_start", "game_time"):
        if row.get(k):
            stamp = event_day(row[k], day)
            if stamp:
                return stamp
    return ""


def sheet_rows(path, grade=False):
    with CalamineWorkbook.from_path(path) as wb:
        names = ("Box Raw", "GRADED", "graded") if grade else ("ALL", "All Props")
        name = next((s for s in names if s in wb.sheet_names), wb.sheet_names[0])
        it = wb.get_sheet_by_name(name).iter_rows()
        headers = [norm(k).replace(" ", "_") for k in next(it, [])]
        for values in it:
            row = dict(zip(headers, values))
            if row.get("player") or row.get("line") not in (None, ""):
                yield row


def sources(root, day, sport):
    dates = [day]
    if sport == "soccer":
        dates.append((date.fromisoformat(day) - timedelta(days=1)).isoformat())
    for stamp in dates:
        base = root / "outputs" / stamp
        name = {"nba": "all", "eurogolf": "golf"}.get(sport, sport)
        yield base / sport / f"step8_{name}_direction_clean.xlsx"
        yield base / f"step8_{sport}_direction_clean_{stamp}.xlsx"


def score_rows(root, day, sport):
    # Use one snapshot, never concatenate multiple fetch windows or Tier tabs.
    raw = None
    for path in sources(root, day, sport):
        if not path.is_file():
            continue
        rows = list(sheet_rows(path))
        if raw is None and day in path.parts:
            raw = len(rows)
        due = [r for r in rows if row_day(r, day) == day]
        if due:
            return raw, due, path, len(rows) - len(due)
        if sport != "soccer" and rows and not any(row_day(r, day) for r in rows):
            return raw, [], path, len(rows)
    return raw, [], None, raw or 0


def fetch_counts(base, sport):
    folder = base / sport
    status_file = folder / "step1_fetch_status.json"
    status = json.loads(status_file.read_text(encoding="utf-8-sig")).get("status") if status_file.exists() else ""
    paths = [p for p in folder.glob("step1*.csv") if ".pre_" not in p.name]
    if not paths:
        return None, None, status
    if len(paths) > 1:
        raise ValueError(f"Ambiguous step1 inputs: {paths}")
    with paths[0].open(encoding="utf-8-sig", newline="") as fh:
        dates = Counter(row_day(row, base.name) for row in csv.DictReader(fh))
    return dates.total(), dates[base.name] if not dates[""] else None, status


def void_code(row):
    reason = str(row.get("void_reason_grade") or row.get("reason") or row.get("void_reason") or "").upper()
    for token in ("DNP_ZERO_FILL", "DNP", "NOT_ON_GAME_ROSTER", "NO_ACTUAL_MATCH", "NO_ACTUAL", "NO_DATA", "NO_DIRECTION"):
        if token in reason:
            return "VOID_" + token
    return "VOID_" + (reason.split(";")[-1].strip() or "UNSPECIFIED")


def reconcile(scores, grades, published, missing="NO_GRADE_ROW", sport=""):
    index = defaultdict(deque)
    for row in grades:
        index[face(row, sport)].append(row)
    markets = {k[:3] for k in index}
    lines = {k[:4] for k in index}
    causes = Counter()
    counts = Counter()
    for row in scores:
        key = face(row, sport)
        if not key[0]:
            causes["MISSING_PLAYER"] += 1
            counts["unmatched"] += 1
            continue
        if not index.get(key):
            tags = {s.strip().upper() for s in str(row.get("void_reason", "")).split(";")}
            if sport in {"nba", "nba1q", "nba1h", "nfl", "cfb", "wcbb"} and "FORCED_OVER_NEG_EDGE" in tags:
                counts["excluded"] += 1
                continue
            if key[:4] in lines:
                why = "DUPLICATE_FACE" if key in index else "DIRECTION_MISMATCH"
            elif key[:3] in markets:
                why = "LINE_MISMATCH"
            else:
                why = missing
            causes[why] += 1
            counts["unmatched"] += 1
            continue
        g = index[key].popleft()
        outcome = str(g.get("result", "")).upper().strip()
        if outcome in SETTLED:
            counts["graded"] += 1
            counts["push"] += int(outcome == "PUSH")
        elif outcome == "VOID":
            counts["voided"] += 1
            causes[void_code(g)] += 1
        else:
            counts["unmatched"] += 1
            causes[outcome or "NO_RESULT"] += 1
        if published[key, outcome]:
            published[key, outcome] -= 1
        else:
            counts["export_gap"] += 1
    counts["extra_grades"] = sum(map(len, index.values()))
    assert counts["graded"] + counts["unmatched"] + counts["voided"] + counts["excluded"] == len(scores)
    return counts, causes


def audit_day(root, day, replay=None):
    base = root / "outputs" / day
    export = root / "ui_runner/templates" / f"graded_props_{day}.json"
    published = defaultdict(Counter)
    if export.is_file():
        for r in json.loads(export.read_bytes())["props"]:
            sport = norm(r["sport"])
            published[sport][face(r, sport), str(r["result"]).upper()] += 1
    active = {b.output_folder for b in boards_for_run(day, window="9AM")}
    sports = {b.output_folder for b in BOARDS if b.enabled and not b.seasonal}
    sports.add("eurogolf")
    sports.update(p.parent.name for p in base.glob("*/step1*.csv"))
    for sport in sorted(sports):
        fetched, same_day, status = fetch_counts(base, sport)
        raw, due, source, outside = score_rows(root, day, sport)
        book = base / f"graded_{sport}_{day}.xlsx"
        if replay and (replay / book.name).exists():
            book = replay / book.name
        grades = list(sheet_rows(book, True)) if book.is_file() else []
        reason = "NO_GRADE_ROW"
        if not book.is_file():
            reason = "NO_GRADE_FILE"
        elif not grades:
            reason = "EMPTY_GRADE_FILE"
        if sport == "soccer" and due and not replay:
            dated = base / f"step8_soccer_direction_clean_{day}.xlsx"
            if dated.exists() and not any(row_day(r, day) == day for r in sheet_rows(dated)):
                reason = "SOCCER_WRONG_DAY_INPUT"
        exported = published[sport].total() if export.is_file() else None
        counts, causes = reconcile(due, grades, published[sport], reason, sport)
        eligible = len(due) - counts["excluded"]
        if eligible:
            state = "BELOW_95" if counts["graded"] < .95 * eligible else "OK"
        elif due:
            state = "ALL_EXCLUDED"
        elif sport not in active and not fetched and not raw:
            state = "NOT_SCHEDULED"
        elif same_day and not raw:
            state = "NO_STEP8"
        elif same_day:
            state = "NO_ON_DATE_STEP8"
        elif raw or fetched:
            state = "OTHER_OR_UNKNOWN_DATE"
        elif status == "no_slate":
            state = "NO_SLATE"
        elif fetched == 0:
            state = "EMPTY_FETCH"
        else:
            state = "NO_FETCH_FILE"
        yield dict(date=day, sport=sport.upper(), fetched=fetched, fetched_today=same_day,
                   step8=raw, source=str(source.relative_to(root)) if source else "",
                   outside_source_day=outside, due=len(due), excluded=counts["excluded"], eligible=eligible,
                   graded=counts["graded"], push=counts["push"], voided=counts["voided"],
                   unmatched=counts["unmatched"], extra_grades=counts["extra_grades"],
                   grade_rows=len(grades) if book.is_file() else None, exported=exported,
                   export_gap=counts["export_gap"], export_present=export.exists(),
                   pct=round(100 * counts["graded"] / eligible, 3) if eligible else None,
                   state=state, fetch_status=status, causes=dict(causes.most_common()))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    p.add_argument("--end", type=date.fromisoformat, required=True)
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--replay", type=Path, help="Override raw grade workbooks for offline comparisons")
    args = p.parse_args()
    if args.days < 1:
        p.error("--days must be positive")
    rows = []
    for i in reversed(range(args.days)):
        day = (args.end - timedelta(days=i)).isoformat()
        rows.extend(audit_day(args.root, day, args.replay))
    args.out.mkdir(exist_ok=True, parents=True)
    (args.out / "coverage.json").write_text(json.dumps(rows, indent=2), encoding="utf-8")
    for name, subset in (("coverage", rows), ("below95", [r for r in rows if r["state"] == "BELOW_95"])):
        with (args.out / f"{name}.csv").open("w", encoding="utf-8-sig", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=rows[0])
            writer.writeheader()
            for r in subset:
                writer.writerow({**r, "causes": json.dumps(r["causes"])})
    for sport in sorted({r["sport"] for r in rows}):
        ss = [r for r in rows if r["sport"] == sport]
        print(sport, {k: sum(r[k] or 0 for r in ss) for k in
                      ("fetched_today", "due", "excluded", "graded", "voided", "unmatched", "export_gap")},
              sum((Counter(r["causes"]) for r in ss), Counter()).most_common(4))


if __name__ == "__main__":
    main()
