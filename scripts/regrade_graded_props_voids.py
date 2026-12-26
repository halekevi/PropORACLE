#!/usr/bin/env python3
"""Re-apply silent-zero / unit-mismatch voids on saved graded_props nights.

Updates ui_runner/templates/graded_props_YYYY-MM-DD.json for NHL, Soccer, Tennis.
Does not invent post-game spread/total/open_line.

  py -3.14 scripts/regrade_graded_props_voids.py
  py -3.14 scripts/regrade_graded_props_voids.py --dry-run
  py -3.14 scripts/regrade_graded_props_voids.py --sports NHL,Soccer,Tennis
"""
from __future__ import annotations

import argparse
import json
import math
import shutil
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
TEMPLATES = REPO / "ui_runner" / "templates"
OUTPUTS = REPO / "outputs"
BACKUP = REPO / "data" / "reports" / "regrade_voids_backup"
REPORT_DIR = REPO / "data" / "reports"

SPORTS = {"NHL", "SOCCER", "SOC", "TENNIS"}

import sys

if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))
if str(REPO / "scripts") not in sys.path:
    sys.path.insert(0, str(REPO / "scripts"))


def _norm_sport(s: str) -> str:
    u = str(s or "").strip().upper()
    if u in {"SOC", "SOCCER"}:
        return "SOCCER"
    return u


def _f(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        x = float(v)
        if math.isnan(x):
            return None
        return x
    except (TypeError, ValueError):
        return None


def _player_key(name: str) -> str:
    return " ".join(str(name or "").strip().lower().split())


def _load_nhl_toi(date: str) -> dict[str, float | None]:
    """player_key -> TOI minutes (best available row)."""
    paths = list(OUTPUTS.glob(f"*/actuals_nhl_{date}.csv"))
    paths += list(OUTPUTS.glob(f"{date}/actuals_nhl_*.csv"))
    out: dict[str, float | None] = {}
    for p in paths:
        try:
            df = pd.read_csv(p)
        except Exception:
            continue
        if "player" not in df.columns:
            continue
        toi_col = "TOI" if "TOI" in df.columns else None
        for _, r in df.iterrows():
            pk = _player_key(str(r.get("player") or ""))
            if not pk:
                continue
            toi = _f(r.get(toi_col)) if toi_col else None
            if toi is None:
                continue
            prev = out.get(pk)
            if prev is None or toi > prev:
                out[pk] = toi
    return out


def _load_soccer_minutes(date: str) -> dict[str, float | None]:
    """Best-effort minutes; many actuals CSVs lack minutes — return empty then."""
    paths = list(OUTPUTS.glob(f"*/actuals_soccer_{date}.csv"))
    out: dict[str, float | None] = {}
    for p in paths:
        try:
            df = pd.read_csv(p)
        except Exception:
            continue
        min_col = next(
            (c for c in ("minutes", "Minutes", "MIN", "min") if c in df.columns),
            None,
        )
        if not min_col or "player" not in df.columns:
            continue
        for _, r in df.iterrows():
            pk = _player_key(str(r.get("player") or ""))
            m = _f(r.get(min_col))
            if not pk or m is None:
                continue
            prev = out.get(pk)
            if prev is None or m > prev:
                out[pk] = m
    return out


def _played_evidence_from_props(props: list[dict[str, Any]]) -> dict[str, bool]:
    """Same-night counting-stat > 0 in graded file ⇒ player was in the box."""
    played: dict[str, bool] = defaultdict(bool)
    for r in props:
        pk = _player_key(str(r.get("player") or ""))
        act = _f(r.get("actual_value"))
        if pk and act is not None and act > 0:
            played[pk] = True
    return played


def _actuals_players_and_played(
    date: str, sport: str
) -> tuple[set[str], dict[str, bool]]:
    """Players present in actuals CSV + who show a positive counting stat / TOI."""
    present: set[str] = set()
    played: dict[str, bool] = defaultdict(bool)
    if sport == "NHL":
        paths = list(OUTPUTS.glob(f"*/actuals_nhl_{date}.csv"))
    elif sport == "SOCCER":
        paths = list(OUTPUTS.glob(f"*/actuals_soccer_{date}.csv"))
    else:
        paths = list(OUTPUTS.glob(f"*/actuals_tennis_{date}.csv"))
    for p in paths:
        try:
            df = pd.read_csv(p)
        except Exception:
            continue
        if "player" not in df.columns:
            continue
        for _, r in df.iterrows():
            pk = _player_key(str(r.get("player") or ""))
            if not pk:
                continue
            present.add(pk)
            act = _f(r.get("actual")) if "actual" in df.columns else None
            if act is not None and act > 0:
                played[pk] = True
            if sport == "NHL" and "TOI" in df.columns:
                toi = _f(r.get("TOI"))
                if toi is not None and toi > 0:
                    played[pk] = True
    return present, played


def _row_for_grade(
    r: dict[str, Any],
    *,
    sport: str,
    toi: float | None,
    minutes: float | None,
    played: bool,
) -> dict[str, Any]:
    prop = str(r.get("prop") or r.get("prop_type") or "")
    direction = str(r.get("direction") or r.get("over_under") or "").strip().upper()
    if direction in {"O", "MORE"}:
        direction = "OVER"
    if direction in {"U", "LESS"}:
        direction = "UNDER"
    return {
        "sport": sport,
        "prop": prop,
        "prop_type": prop,
        "line": r.get("line"),
        "direction": direction,
        "bet_direction": direction,
        "toi": toi,
        "minutes": minutes,
        "minutes_played": minutes,
        "played_box_evidence": played,
    }


def regrade_night(
    path: Path,
    *,
    sports: set[str],
    dry_run: bool,
) -> dict[str, Any]:
    from grading.leg_grade_utils import slate_grade_row

    raw = json.loads(path.read_text(encoding="utf-8"))
    date = str(raw.get("date") or path.stem.replace("graded_props_", ""))[:10]
    props: list[dict[str, Any]] = list(raw.get("props") or [])
    nhl_toi = _load_nhl_toi(date) if "NHL" in sports else {}
    soc_min = _load_soccer_minutes(date) if "SOCCER" in sports else {}
    nhl_present, nhl_played = (
        _actuals_players_and_played(date, "NHL") if "NHL" in sports else (set(), {})
    )
    soc_present, soc_played = (
        _actuals_players_and_played(date, "SOCCER")
        if "SOCCER" in sports
        else (set(), {})
    )
    ten_present, ten_played = (
        _actuals_players_and_played(date, "TENNIS")
        if "TENNIS" in sports
        else (set(), {})
    )
    has_nhl_actuals_night = bool(nhl_present)
    has_soc_actuals_night = bool(soc_present)
    played: dict[str, bool] = defaultdict(bool)
    played.update(_played_evidence_from_props(props))
    for src in (nhl_played, soc_played, ten_played):
        for pk, v in src.items():
            if v:
                played[pk] = True

    before_void = Counter()
    after_void = Counter()
    before_result = Counter()
    after_result = Counter()
    flips: list[dict[str, Any]] = []
    unit_mismatch_left: list[dict[str, Any]] = []

    changed = 0
    for r in props:
        sport = _norm_sport(str(r.get("sport") or r.get("league") or ""))
        if sport not in sports and not (sport == "SOCCER" and "SOCCER" in sports):
            continue
        if sport not in {"NHL", "SOCCER", "TENNIS"}:
            continue

        prop = str(r.get("prop") or "").strip().lower() or "unknown"
        old_res = str(r.get("result") or "").strip().upper()
        old_void = str(r.get("void_reason") or "").strip()
        before_result[(sport, prop, old_res)] += 1
        if old_res == "VOID":
            before_void[(sport, prop, old_void or "VOID")] += 1

        # Only promote HIT/MISS → VOID. Never un-void historical rows.
        if old_res not in {"HIT", "MISS"}:
            after_result[(sport, prop, old_res)] += 1
            if old_res == "VOID":
                after_void[(sport, prop, old_void or "VOID")] += 1
            continue
        act = _f(r.get("actual_value"))
        if act is None:
            after_result[(sport, prop, old_res)] += 1
            continue

        pk = _player_key(str(r.get("player") or ""))
        toi = nhl_toi.get(pk) if sport == "NHL" else None
        minutes = soc_min.get(pk) if sport == "SOCCER" else None
        is_played = bool(played.get(pk))
        # Under-zero voids need box evidence. Unknown PT on nights without
        # actuals must stay HIT/MISS (Misa/Desharnais false voids).
        if sport == "NHL":
            if is_played:
                attach_toi, attach_played = (toi if toi is not None else 1.0), True
            elif has_nhl_actuals_night and pk not in nhl_present:
                attach_toi, attach_played = 0.0, False  # absent from box
            elif toi is not None:
                attach_toi, attach_played = toi, is_played
            else:
                attach_toi, attach_played = 1.0, True  # unknown → do not void
            attach_minutes = minutes
        elif sport == "SOCCER":
            attach_toi = None
            if is_played:
                attach_minutes, attach_played = (
                    minutes if minutes is not None else 1.0
                ), True
            elif has_soc_actuals_night and pk not in soc_present:
                attach_minutes, attach_played = 0.0, False  # absent from box
            elif minutes is not None:
                attach_minutes, attach_played = minutes, is_played
            else:
                # Present-or-unknown without minutes: keep graded (don't invent DNP).
                attach_minutes, attach_played = 1.0, True
        else:
            attach_toi, attach_minutes, attach_played = None, None, is_played

        row = _row_for_grade(
            r,
            sport=sport,
            toi=attach_toi,
            minutes=attach_minutes,
            played=attach_played,
        )

        if sport == "TENNIS" and act == 0.0:
            direction = str(row.get("direction") or "").upper()
            if (
                direction == "UNDER"
                and any(x in prop for x in ("ace", "double fault", "double_fault"))
                and ten_present
                and pk not in ten_present
            ):
                new_res, new_void, margin = "VOID", "TENNIS_UNDER_ZERO_NO_MATCH", None
            else:
                new_res, new_void, margin = slate_grade_row(act, row)
        else:
            new_res, new_void, margin = slate_grade_row(act, row)

        new_res_u = str(new_res or "").strip().upper()
        new_void_s = str(new_void or "").strip() if new_res_u == "VOID" else ""

        if sport == "NHL" and new_res_u != "VOID":
            line = _f(r.get("line"))
            if line is not None:
                save_pct = (0.70 <= act <= 0.999) or (70.0 <= act <= 99.5)
                if "save" in prop and save_pct and line >= 5.0:
                    unit_mismatch_left.append(
                        {
                            "date": date,
                            "player": r.get("player"),
                            "prop": prop,
                            "line": line,
                            "actual": act,
                            "result": new_res_u,
                        }
                    )
                if "faceoff" in prop and act > 20 and line < 20:
                    unit_mismatch_left.append(
                        {
                            "date": date,
                            "player": r.get("player"),
                            "prop": prop,
                            "line": line,
                            "actual": act,
                            "result": new_res_u,
                        }
                    )

        if new_res_u != "VOID":
            after_result[(sport, prop, old_res)] += 1
            continue

        after_result[(sport, prop, "VOID")] += 1
        after_void[(sport, prop, new_void_s or "VOID")] += 1
        changed += 1
        flips.append(
            {
                "date": date,
                "sport": sport,
                "player": r.get("player"),
                "prop": prop,
                "line": r.get("line"),
                "direction": row.get("direction"),
                "actual": act,
                "toi": toi,
                "minutes": minutes,
                "played": bool(played.get(pk)),
                "old_result": old_res,
                "old_void": old_void,
                "new_result": "VOID",
                "new_void": new_void_s,
            }
        )
        if not dry_run:
            r["result"] = "VOID"
            r["void_reason"] = new_void_s
            r["hit"] = ""

    if changed and not dry_run:
        BACKUP.mkdir(parents=True, exist_ok=True)
        # Keep first (pre-regrade) backup if present.
        bak = BACKUP / path.name
        if not bak.is_file():
            shutil.copy2(path, bak)
        raw["props"] = props
        raw["count"] = len(props)
        raw["regraded_voids_at"] = datetime.now(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        path.write_text(json.dumps(raw, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    return {
        "date": date,
        "changed": changed,
        "before_void": before_void,
        "after_void": after_void,
        "before_result": before_result,
        "after_result": after_result,
        "flips": flips,
        "unit_mismatch_left": unit_mismatch_left,
    }


def _counter_to_rows(c: Counter, kind: str) -> list[dict[str, Any]]:
    rows = []
    for (sport, prop, reason), n in sorted(c.items(), key=lambda x: (-x[1], x[0])):
        rows.append(
            {"kind": kind, "sport": sport, "prop": prop, "reason_or_result": reason, "n": n}
        )
    return rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--sports", default="NHL,Soccer,Tennis")
    ap.add_argument("--limit", type=int, default=0, help="Max nights (0=all)")
    args = ap.parse_args()
    sports = {_norm_sport(s) for s in args.sports.split(",") if s.strip()}

    files = sorted(TEMPLATES.glob("graded_props_*.json"))
    if args.limit:
        files = files[-args.limit :]

    before_void: Counter = Counter()
    after_void: Counter = Counter()
    before_result: Counter = Counter()
    after_result: Counter = Counter()
    all_flips: list[dict[str, Any]] = []
    unit_left: list[dict[str, Any]] = []
    nights = 0
    changed_nights = 0

    for path in files:
        rep = regrade_night(path, sports=sports, dry_run=args.dry_run)
        if not (
            rep["before_result"] or rep["after_result"] or rep["flips"]
        ):
            continue
        nights += 1
        if rep["changed"]:
            changed_nights += 1
        before_void.update(rep["before_void"])
        after_void.update(rep["after_void"])
        before_result.update(rep["before_result"])
        after_result.update(rep["after_result"])
        all_flips.extend(rep["flips"])
        unit_left.extend(rep["unit_mismatch_left"])

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    flips_path = REPORT_DIR / f"regrade_voids_flips_{stamp}.csv"
    summary_path = REPORT_DIR / f"regrade_voids_summary_{stamp}.csv"
    latest_summary = REPORT_DIR / "regrade_voids_summary_latest.csv"
    latest_flips = REPORT_DIR / "regrade_voids_flips_latest.csv"
    latest_md = REPORT_DIR / "regrade_voids_latest.md"
    unit_path = REPORT_DIR / "regrade_voids_unit_mismatch_left_latest.csv"

    pd.DataFrame(all_flips).to_csv(flips_path, index=False)
    pd.DataFrame(all_flips).to_csv(latest_flips, index=False)
    summary_rows = _counter_to_rows(before_void, "before_void") + _counter_to_rows(
        after_void, "after_void"
    )
    summary_rows += _counter_to_rows(before_result, "before_result") + _counter_to_rows(
        after_result, "after_result"
    )
    pd.DataFrame(summary_rows).to_csv(summary_path, index=False)
    pd.DataFrame(summary_rows).to_csv(latest_summary, index=False)
    pd.DataFrame(unit_left).to_csv(unit_path, index=False)

    # Compact VOID by sport+prop
    def void_by_prop(c: Counter) -> Counter:
        out: Counter = Counter()
        for (sport, prop, _reason), n in c.items():
            out[(sport, prop)] += n
        return out

    bv = void_by_prop(before_void)
    av = void_by_prop(after_void)
    lines = [
        f"# Regrade voids ({stamp}{' DRY' if args.dry_run else ''})",
        "",
        f"- Nights touched: **{nights}** (changed: **{changed_nights}**)",
        f"- Flips: **{len(all_flips)}**",
        f"- Sports: {', '.join(sorted(sports))}",
        f"- Backup: `{BACKUP}`" if not args.dry_run else "- Dry run (no writes)",
        "",
        "## VOID counts by sport + prop (before → after)",
        "",
        "| Sport | Prop | Before VOID | After VOID | Delta |",
        "|---|---|---:|---:|---:|",
    ]
    keys = sorted(set(bv) | set(av), key=lambda k: (-(av[k] - bv[k]), k[0], k[1]))
    for sport, prop in keys:
        b, a = bv[(sport, prop)], av[(sport, prop)]
        if b == 0 and a == 0:
            continue
        lines.append(f"| {sport} | {prop} | {b} | {a} | {a - b:+d} |")

    # Result mix for target sports
    lines += ["", "## Result totals by sport", ""]
    for sport in sorted(sports):
        for label, c in (("before", before_result), ("after", after_result)):
            sub = Counter()
            for (sp, _prop, res), n in c.items():
                if sp == sport:
                    sub[res] += n
            if sub:
                parts = ", ".join(f"{k}={v}" for k, v in sorted(sub.items()))
                lines.append(f"- {sport} {label}: {parts}")

    lines += [
        "",
        f"Flips CSV: `{latest_flips}`",
        f"Unit-mismatch leftovers: `{unit_path}` ({len(unit_left)} rows)",
        "",
    ]
    latest_md.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
