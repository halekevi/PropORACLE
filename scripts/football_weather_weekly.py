#!/usr/bin/env python3
"""Split Pass Yards, Receptions, and Receiving Yards by the pre-tip weather flag.

Goblin and Standard are separate. Standard is also split OVER / UNDER so the
two sides are not averaged together. A leg with no freeze row is unproven.
Dome rows stay in their own column. Nothing here is a gate.

  py -3.14 scripts/football_weather_weekly.py
  py -3.14 scripts/football_weather_weekly.py --json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from utils.football_weather import _index, load_freeze, lookup_event  # noqa: E402
from utils.football_weather import CFB_FREEZE, NFL_FREEZE  # noqa: E402
from utils.prop_norm import canon_prop  # noqa: E402

OUT = _REPO / "data" / "reports" / "football_weather_weekly.json"

PROPS = ("Pass Yards", "Receptions", "Receiving Yards")
FLAGS = ("calm", "wind", "high_wind", "precip", "dome", "unproven")
BOOKS = ("Goblin", "Standard OVER", "Standard UNDER")
SPORTS = ("CFB", "NFL")

_LABELS = {
    "pass_yds": "Pass Yards",
    "passing_yards": "Pass Yards",
    "rec": "Receptions",
    "receptions": "Receptions",
    "rec_yds": "Receiving Yards",
    "receiving_yards": "Receiving Yards",
}


def _text(value: object) -> str:
    text = str(value or "").strip()
    if text.lower() in {"", "nan", "none", "null", "<na>"}:
        return ""
    return text


def _hit(value: object) -> int | None:
    if value is True or value == 1:
        return 1
    if value is False or value == 0:
        return 0
    text = _text(value).upper()
    if text in {"1", "HIT", "WIN", "TRUE"}:
        return 1
    if text in {"0", "MISS", "LOSS", "FALSE"}:
        return 0
    return None


def _book(pick: object, direction: object) -> str:
    pick_l = _text(pick).lower()
    side = _text(direction).upper()
    if "demon" in pick_l:
        return ""
    if "goblin" in pick_l:
        if side.startswith("U"):
            return ""
        return "Goblin"
    if side.startswith("U"):
        return "Standard UNDER"
    return "Standard OVER"


def _prop_label(sport: object, prop: object) -> str:
    raw = _text(prop)
    canon = ""
    try:
        canon = canon_prop(sport, raw) or ""
    except Exception:
        canon = ""
    if canon in _LABELS:
        return _LABELS[canon]
    folded = raw.lower()
    if folded in _LABELS:
        return _LABELS[folded]
    return _LABELS.get(folded.replace(" ", "_"), "")


def _cell() -> dict[str, int]:
    return {"hits": 0, "n": 0}


def split_report(legs: pd.DataFrame, events: dict[str, dict]) -> dict:
    """Count decided legs by sport, prop, book, and weather flag."""
    table = {
        sport: {
            prop: {book: {flag: _cell() for flag in FLAGS} for book in BOOKS}
            for prop in PROPS
        }
        for sport in SPORTS
    }
    if legs is None or legs.empty:
        return {"sports": table, "decided": 0, "unproven": 0}

    decided = 0
    unproven = 0
    indexes = {sport: _index(events, sport) for sport in SPORTS}
    for data in legs.to_dict("records"):
        sport = _text(data.get("sport") or data.get("league")).upper()
        if sport.startswith("CFB"):
            sport = "CFB"
        elif sport.startswith("NFL"):
            sport = "NFL"
        else:
            continue
        if _text(data.get("void_reason")):
            continue
        hit = _hit(data.get("hit"))
        if hit is None:
            continue
        label = _prop_label(sport, data.get("prop") or data.get("prop_type") or data.get("prop_canon"))
        book = _book(data.get("pick_type") or data.get("pick_norm"), data.get("direction") or data.get("direction_norm"))
        if not label or not book:
            continue
        when = data.get("start_time") or data.get("game_date") or data.get("slate_date_et") or data.get("slate_date")
        team = data.get("team") or data.get("team_abbr")
        matched = lookup_event(
            events, sport=sport, team=team, when=when, window_days=0, index=indexes[sport]
        )
        if matched is None:
            slate = data.get("slate_date_et") or data.get("slate_date") or ""
            matched = lookup_event(
                events, sport=sport, team=team, when=slate, window_days=3, index=indexes[sport]
            )
        flag = str((matched or {}).get("weather_flag") or "unproven")
        if flag not in FLAGS:
            flag = "unproven"
        if flag == "unproven":
            unproven += 1
        cell = table[sport][label][book][flag]
        cell["n"] += 1
        cell["hits"] += hit
        decided += 1
    return {"sports": table, "decided": decided, "unproven": unproven}


def _load_legs() -> pd.DataFrame:
    try:
        from proporacle.data.leg_ledger import current_legs

        frame = current_legs()
    except Exception as exc:
        print(f"[weather weekly] ledger unavailable: {exc}")
        return pd.DataFrame()
    if frame is None or frame.empty:
        return pd.DataFrame()
    return frame


def _load_events() -> dict[str, dict]:
    events: dict[str, dict] = {}
    for path in (CFB_FREEZE, NFL_FREEZE):
        events.update(load_freeze(path))
    return events


def _rate(cell: dict) -> str:
    n = cell["n"]
    if not n:
        return "—"
    return f"{cell['hits']}/{n} ({100.0 * cell['hits'] / n:.1f}%)"


def _print(report: dict) -> None:
    print(
        f"decided={report['decided']}  unproven={report['unproven']}  "
        "dome is recorded and kept out of the outdoor flags"
    )
    print("history with no pre-tip row stays unproven")
    for sport in SPORTS:
        print()
        print(sport)
        for prop in PROPS:
            for book in BOOKS:
                cells = report["sports"][sport][prop][book]
                bits = "  ".join(f"{flag}={_rate(cells[flag])}" for flag in FLAGS)
                print(f"  {prop:16}  {book:16}  {bits}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()
    report = split_report(_load_legs(), _load_events())
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
    if args.json:
        print(json.dumps(report, indent=2))
        return 0
    _print(report)
    print()
    print(f"wrote {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
