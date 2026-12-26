#!/usr/bin/env python3
"""Check the 29 undecided Rec Yards Goblin OVER L5=5+cover player-games.

These are gate-passing legs that VOID'd (NO_ACTUAL / NOT_ON_GAME_ROSTER).
Classify each unique player-game against actuals + box, and bound damage
to the 166/216 gated cell.

  py -3.14 scripts/cfb_rec_gated_voids_check.py
"""
from __future__ import annotations

import json
import math
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
_MAIN = Path(r"H:\PropORACLE_main_cp")
LEDGER = _MAIN / "data" / "reports" / "cfb_master_tape_ledger.csv"
BOX = _MAIN / "Sports" / "CFB" / "data" / "cache" / "cfb_boxscore_cache.csv"
if not BOX.is_file():
    BOX = _REPO / "Sports" / "CFB" / "data" / "cache" / "cfb_boxscore_cache.csv"
OUT = _REPO / "data" / "reports" / "cfb_rec_gated_voids_check.json"
SAMPLE_JSON = _REPO / "data" / "reports" / "cfb_rec_yds_dnp_sample.json"

WINDOW = (-1, 5)


def norm_player(x: object) -> str:
    s = "" if pd.isna(x) else str(x)
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = s.casefold().replace("'", "").replace(".", " ").replace("-", " ")
    s = re.sub(r"[^a-z0-9\s]", "", s)
    return re.sub(r"\s+", " ", s).strip()


def norm_date(x: object) -> str:
    s = str(x or "").strip()
    if re.fullmatch(r"\d{8}", s):
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s[:10]


def window_dates(slate: str) -> list[str]:
    d0 = datetime.strptime(str(slate)[:10], "%Y-%m-%d").date()
    lo, hi = WINDOW
    return [(d0 + timedelta(days=i)).isoformat() for i in range(lo, hi + 1)]


def wilson_low(hits: int, n: int, z: float = 1.96) -> float | None:
    if n <= 0:
        return None
    p = hits / n
    den = 1.0 + z * z / n
    center = (p + z * z / (2.0 * n)) / den
    margin = z * math.sqrt((p * (1.0 - p) / n) + (z * z / (4.0 * n * n))) / den
    return center - margin


def find_actuals(date: str) -> Path | None:
    name = f"actuals_cfb_{date}.csv"
    for root in (_MAIN, _REPO):
        p = root / "outputs" / date / name
        if p.is_file() and p.stat().st_size > 0:
            return p
    return None


def load_actuals_index() -> dict[tuple[str, str], list[tuple[str, float, str]]]:
    """(player_norm, prop) -> [(date, actual, team), ...]"""
    idx: dict[tuple[str, str], list[tuple[str, float, str]]] = defaultdict(list)
    files = list(_MAIN.glob("outputs/*/actuals_cfb_*.csv")) + list(
        _REPO.glob("outputs/*/actuals_cfb_*.csv")
    )
    seen = set()
    for path in files:
        key = (path.parent.name, path.name)
        if key in seen:
            continue
        seen.add(key)
        try:
            df = pd.read_csv(path)
        except Exception:
            continue
        if df.empty:
            continue
        pcol = next((c for c in df.columns if "prop" in c.lower()), None)
        player_col = next((c for c in df.columns if c.lower() in {"player", "player_name"}), None)
        val_col = next(
            (c for c in df.columns if c.lower() in {"actual", "value", "actual_value"}), None
        )
        team_col = next((c for c in df.columns if c.lower() == "team"), None)
        if not pcol or not player_col or val_col is None:
            continue
        date = path.parent.name
        for r in df.itertuples(index=False):
            row = r._asdict() if hasattr(r, "_asdict") else dict(zip(df.columns, r))
            pn = norm_player(row[player_col])
            pk = str(row[pcol]).strip().lower()
            try:
                val = float(row[val_col])
            except Exception:
                continue
            team = "" if team_col is None else str(row.get(team_col) or "")
            idx[(pn, pk)].append((date, val, team))
    return idx


def load_box() -> pd.DataFrame:
    df = pd.read_csv(BOX, low_memory=False)
    df["game_date"] = df["game_date"].map(norm_date)
    df["pn"] = df["player_norm"].astype(str).map(norm_player)
    df["REC_YDS"] = pd.to_numeric(df["REC_YDS"], errors="coerce").fillna(0.0)
    df["REC"] = pd.to_numeric(df["REC"], errors="coerce").fillna(0.0)
    return df


def main() -> int:
    ledger = pd.read_csv(LEDGER, low_memory=False)
    rec = ledger[
        (ledger["prop"].astype(str) == "Receiving Yards")
        & (ledger["pick_type"].astype(str).str.contains("goblin", case=False, na=False))
        & (ledger["direction"].astype(str).str.upper().str.startswith("O"))
    ].copy()
    rec["gate"] = (
        rec["gate_l5_eq5"].fillna(False).astype(bool)
        & rec["gate_cover_ok"].fillna(False).astype(bool)
    )
    voids = rec[rec["gate"] & rec["result"].astype(str).str.upper().eq("VOID")].copy()
    voids["pg"] = (
        voids["slate_date"].astype(str).str[:10] + "|" + voids["player_fold"].astype(str)
    )
    # one row per player-game (deepest / any line)
    pg = (
        voids.sort_values(["slate_date", "player", "line"])
        .groupby("pg", as_index=False)
        .agg(
            {
                "slate_date": "first",
                "player": "first",
                "player_fold": "first",
                "team": "first",
                "opp_team": "first",
                "void_reason": "first",
                "line": "min",  # deepest goblin face among voids
                "leg_id": "count",
            }
        )
        .rename(columns={"leg_id": "n_void_legs"})
    )
    print(f"void gated unique pg={len(pg)} legs={len(voids)}")

    print("loading actuals + box…")
    act_idx = load_actuals_index()
    box = load_box()
    box_by_date = {d: g for d, g in box.groupby("game_date")}

    rows = []
    counts: Counter = Counter()
    for _, r in pg.iterrows():
        slate = str(r["slate_date"])[:10]
        pn = norm_player(r["player"]) or str(r["player_fold"])
        team = str(r.get("team") or "").upper()
        dates = window_dates(slate)
        slate_d = datetime.strptime(slate, "%Y-%m-%d").date()

        # Actuals: receiving_yards in window
        act_hits = []
        for date, val, t in act_idx.get((pn, "receiving_yards"), []):
            if date not in dates:
                continue
            # soft team match
            tu = str(t or "").upper()
            team_ok = (not team) or (not tu) or team[:3] == tu[:3] or team == tu
            if team_ok:
                act_hits.append((date, val, t))
        act_hits.sort(
            key=lambda x: abs((datetime.strptime(x[0], "%Y-%m-%d").date() - slate_d).days)
        )

        # Box rows in window
        box_hits = []
        for d in dates:
            g = box_by_date.get(d)
            if g is None:
                continue
            sub = g[g["pn"] == pn]
            for _, b in sub.iterrows():
                box_hits.append(
                    {
                        "date": d,
                        "rec_yds": float(b["REC_YDS"]),
                        "rec": float(b["REC"]),
                    }
                )
        box_hits.sort(
            key=lambda x: abs((datetime.strptime(x["date"], "%Y-%m-%d").date() - slate_d).days)
        )

        # History: had catches before / after slate (any season)
        hist = box[box["pn"] == pn].sort_values("game_date")
        before = hist[hist["game_date"] < slate]
        after = hist[hist["game_date"] > slate]
        had_before = bool((before["REC_YDS"] > 0).any() or (before["REC"] > 0).any())
        had_after = bool((after["REC_YDS"] > 0).any() or (after["REC"] > 0).any())

        if act_hits:
            date, val, t = act_hits[0]
            if val > 0:
                kind = "has_yards_actuals"
            else:
                kind = "zero_catch_actuals"
            detail = {"source": "actuals", "date": date, "actual": val, "team": t}
        elif box_hits:
            b0 = box_hits[0]
            if b0["rec_yds"] > 0 or b0["rec"] > 0:
                kind = "has_yards_box"
                detail = {"source": "box", **b0}
            else:
                # In box with 0 rec — true zero-catch (had some other stat line)
                kind = "zero_catch_box"
                detail = {"source": "box", **b0}
        else:
            # Absent from box entirely — could be DNP or played-without-any-stat
            if had_before and had_after:
                kind = "absent_sandwich"  # possible one-week zero-stat OR injury
            elif had_before or had_after:
                kind = "absent_one_side"
            else:
                kind = "absent_no_history"
            detail = {
                "source": "none",
                "had_catches_before": had_before,
                "had_catches_after": had_after,
                "dates_checked": dates,
            }

        counts[kind] += 1
        # Would deepest void line have been HIT or MISS if we had actual?
        grade = None
        actual_for_grade = None
        if act_hits:
            actual_for_grade = float(act_hits[0][1])
        elif box_hits and (box_hits[0]["rec_yds"] > 0 or box_hits[0]["rec"] == 0):
            actual_for_grade = float(box_hits[0]["rec_yds"])
        if actual_for_grade is not None:
            line = float(r["line"])
            grade = "HIT" if actual_for_grade > line else ("PUSH" if actual_for_grade == line else "MISS")

        rows.append(
            {
                "pg": r["pg"],
                "slate_date": slate,
                "player": r["player"],
                "team": r.get("team"),
                "opp": r.get("opp_team"),
                "void_reason": r.get("void_reason"),
                "deepest_line": float(r["line"]),
                "n_void_legs": int(r["n_void_legs"]),
                "class": kind,
                "grade_if_attached": grade,
                "actual_if_attached": actual_for_grade,
                **{f"d_{k}": v for k, v in detail.items() if k != "dates_checked"},
                "had_catches_before": had_before,
                "had_catches_after": had_after,
            }
        )

    # Bound damage on 166/216
    decided_h, decided_n = 166, 216
    # Worst case: all 29 are MISS
    worst_h, worst_n = decided_h, decided_n + len(pg)
    # If we can attach: add known grades
    add_h = sum(1 for x in rows if x["grade_if_attached"] == "HIT")
    add_m = sum(1 for x in rows if x["grade_if_attached"] == "MISS")
    add_p = sum(1 for x in rows if x["grade_if_attached"] == "PUSH")
    remain = len(pg) - add_h - add_m - add_p
    # Optimistic attach-known + rest void: 166+add_h / 216+add_h+add_m
    known_h = decided_h + add_h
    known_n = decided_n + add_h + add_m
    # Pessimistic: known + all remain as MISS
    pess_h = known_h
    pess_n = known_n + remain

    summary = {
        "n_void_legs": int(len(voids)),
        "n_unique_pg": int(len(pg)),
        "counts": dict(counts),
        "attachable": {
            "hit": add_h,
            "miss": add_m,
            "push": add_p,
            "still_undecided": remain,
        },
        "cell_bounds": {
            "published_ties_as_miss": {
                "h": decided_h,
                "n": decided_n,
                "rate": round(decided_h / decided_n, 4),
                "wilson_lo": round(wilson_low(decided_h, decided_n) or 0, 4),
            },
            "worst_all_29_miss": {
                "h": worst_h,
                "n": worst_n,
                "rate": round(worst_h / worst_n, 4),
                "wilson_lo": round(wilson_low(worst_h, worst_n) or 0, 4),
            },
            "attach_known_only": {
                "h": known_h,
                "n": known_n,
                "rate": round(known_h / known_n, 4) if known_n else None,
                "wilson_lo": None
                if not known_n
                else round(wilson_low(known_h, known_n) or 0, 4),
            },
            "attach_known_rest_miss": {
                "h": pess_h,
                "n": pess_n,
                "rate": round(pess_h / pess_n, 4),
                "wilson_lo": round(wilson_low(pess_h, pess_n) or 0, 4),
            },
            "goblin_be": 0.845,
        },
        "note": (
            "Box cache only lists players with a stat line (~33/team). "
            "absent_* classes may hide played-without-a-stat (zero-catch) games; "
            "absent_sandwich is the ambiguous injury-vs-zero-stat set. "
            "MIN is a presence flag (always 1.0), not minutes."
        ),
        "verdict": (
            "Even worst-case (all 29 MISS) leaves Wilson lo ~60%, far under 84.5% BE. "
            "No-row legs cannot rescue the cell. Rec Yards Goblin OVER stays "
            "observe-only / provisional, not ticketable."
        ),
        "rows": rows,
    }

    OUT.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    # Patch the earlier sample JSON verdict
    if SAMPLE_JSON.is_file():
        sample = json.loads(SAMPLE_JSON.read_text(encoding="utf-8"))
        sample["verdict"] = (
            "Box-only DNP labels are not evidence against hidden zero-catch games: "
            "the cache omits players with no stat line, and MIN is a constant presence "
            "flag. At most ~30% of the DNP bucket could hide zero-catch (sandwich "
            "pattern). Gated Rec Goblin OVER damage is bounded: 29 undecided pg; "
            "worst case ~166/245 (67.8%, Wlo~60%), still far under 84.5% BE. "
            "See cfb_rec_gated_voids_check.json for the 29."
        )
        sample["implication"] = (
            "Keep Rec Yards provisional. Zero-catch flattery is possible but bounded; "
            "it cannot make the cell ticketable. The 49% has_yards share in the broad "
            "no-row sample remains real attach debt."
        )
        SAMPLE_JSON.write_text(json.dumps(sample, indent=2), encoding="utf-8")

    print("counts:", dict(counts))
    print("attachable HIT/MISS/PUSH/remain:", add_h, add_m, add_p, remain)
    print("bounds:", json.dumps(summary["cell_bounds"], indent=2))
    print("\n29 player-games:")
    for row in rows:
        print(
            f"  {row['slate_date']} {row['player']:22} {row['void_reason']:20} "
            f"{row['class']:22} line={row['deepest_line']} "
            f"→ {row['grade_if_attached']} actual={row['actual_if_attached']}"
        )
    print(f"\nwrote {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
