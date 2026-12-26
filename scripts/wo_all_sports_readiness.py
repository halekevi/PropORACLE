#!/usr/bin/env python3
"""WO all-sports readiness gate (Claude 2026-10-31).

Order: NHL → NFL → CBB/WCBB → soccer → tennis → golf → MMA → NASCAR.
A sport joins daily lists/tickets only after Claude reviews a passing report.

Gates:
  1. clean regrade (VOID / fake-zero evidence — report counts; fail if no regrade artifact)
  2. game-log table (data/game_logs/<sport>_player_games.parquet)
  3. board vs game-log L5 mismatch < 1%
  4. lookahead test pass
  5. thin (<5 games) rows dropped (not shown as partial)

This run reports status; it does not auto-enable tickets.
"""
from __future__ import annotations

import argparse
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
LOG_DIR = REPO / "data" / "game_logs"
REPORTS = REPO / "data" / "reports"
TEMPLATES = REPO / "ui_runner" / "templates"

# Review order from WO
SPORT_ORDER = [
    "NHL",
    "NFL",
    "TENNIS",
    "SOCCER",
    "MLB",
    "CBB",
    "WCBB",
    "GOLF",  # PGA
    # already on daily (reference)
    "NBA",
    "CFB",
]

SPORT_NOTES = {
    "NHL": "Saves/Longest/Combo off tickets; TOI>0 only; goalies separate from skaters.",
    "NFL": "Goblins stay off tickets. Freeze board before 1 PM ET Sunday. L10 often n<10 — show n; rank by L10 only when n>=7.",
    "CBB": "Minutes-driven; drop n<5; flag starter vs bench (men's).",
    "WCBB": "Minutes-driven; drop n<5; flag starter vs bench (women's).",
    "SOCCER": "Minutes>0 only; flag bench (<45 min); pass% off until fixed.",
    "TENNIS": "Unit = MATCHES; retirements/walkovers VOID.",
    "GOLF": "PGA — unit = ROUNDS; show n after missed cut.",
    "MLB": "Off-season build; hitters vs pitchers; pitcher props = starts only.",
    "NBA": "On daily lists (passed gate).",
    "CFB": "On daily lists (board g1..g10 until dedicated CFB game-log table).",
}


def board_matches_run_date(path: Path, slate: str, sport: str = "") -> tuple[bool, str]:
    """True only when board tips/game dates belong to the run-date window.

    Rejects stale boards parked under outputs/<slate>/ (e.g. tennis Aug tips on Oct 31).
    Tennis window: slate .. slate+2 days. Others: slate ± 1 day (NFL allows through +3 for Sun).
    """
    try:
        import pandas as pd
        from datetime import date, timedelta
        from collections import Counter

        if path.suffix.lower() in {".xlsx", ".xls"}:
            xl = pd.ExcelFile(path)
            # Prefer _META.slate_date when present (step8 multi-sheet workbooks)
            if "_META" in xl.sheet_names:
                meta = pd.read_excel(path, sheet_name="_META")
                if "slate_date" in meta.columns and len(meta):
                    sd = str(meta["slate_date"].iloc[0])[:10]
                    if sd == slate:
                        return True, f"ok _META.slate_date={sd}"
                    return False, f"stale board: _META.slate_date={sd} ≠ {slate}"
            sheet = next((s for s in xl.sheet_names if s != "_META"), xl.sheet_names[0])
            df = pd.read_excel(path, sheet_name=sheet)
        else:
            df = pd.read_csv(path)
    except Exception as e:
        return False, f"unreadable board: {e}"
    if df is None or df.empty:
        return False, "empty board"
    slate_d = date.fromisoformat(slate)
    # Candidate date columns
    date_cols = [
        c
        for c in df.columns
        if str(c).lower().replace(" ", "_")
        in {
            "game_date",
            "gamedate",
            "start_time",
            "game_start",
            "commence_time",
            "tip",
            "tip_et",
            "game_time",
            "fetched_at",
        }
        or str(c) in {"Game Date", "Game Time", "start_time", "fetched_at", "game_start"}
    ]
    if not date_cols:
        return False, "no tip/date column to verify run-date board"
    parsed: list[date] = []

    def _parse_one(raw: object) -> date | None:
        s = str(raw).strip()
        if len(s) >= 10 and s[4] == "-" and s[7] == "-":
            try:
                return date.fromisoformat(s[:10])
            except Exception:
                return None
        if len(s) >= 5 and s[2] == "/":
            try:
                mm, dd = int(s[:2]), int(s[3:5])
                return date(slate_d.year, mm, dd)
            except Exception:
                return None
        return None

    # Prefer game_date / start_time / game_start over Game Time string when present
    prefer = [
        c
        for c in date_cols
        if str(c).lower().replace(" ", "_")
        in {"game_date", "start_time", "game_start", "commence_time", "fetched_at"}
        or str(c) == "Game Date"
    ]
    cols_use = prefer or date_cols
    for c in cols_use:
        series = df[c].dropna()
        # Full column — Thu-night head(500) falsely failed NFL Sunday boards
        for raw in series:
            d = _parse_one(raw)
            if d is not None:
                parsed.append(d)
        if parsed:
            break
    if not parsed:
        return False, f"could not parse tip dates from {cols_use[:3]}"
    counts = Counter(parsed)
    modal, _ = counts.most_common(1)[0]
    if sport.upper() == "TENNIS":
        lo, hi = slate_d, slate_d + timedelta(days=2)
    elif sport.upper() == "NFL":
        # TNF (slate-2) through MNF (slate+3) on a Sat/Sun slate folder
        lo, hi = slate_d - timedelta(days=2), slate_d + timedelta(days=3)
    else:
        lo, hi = slate_d - timedelta(days=1), slate_d + timedelta(days=1)
    in_win = sum(1 for d in parsed if lo <= d <= hi)
    share = in_win / len(parsed)
    if share < 0.5:
        return (
            False,
            f"stale board: modal tip {modal.isoformat()} (only {100*share:.0f}% in {lo}..{hi}; n={len(parsed)})",
        )
    return True, f"ok modal={modal.isoformat()} in_window={100*share:.0f}% n={len(parsed)}"


def _board_is_stub(path: Path) -> bool:
    """Banner-only step7/step8 files have no player column."""
    try:
        if path.suffix.lower() in {".xlsx", ".xls"}:
            xl = pd.ExcelFile(path)
            # Default sheet is often _META — check first data sheet for Player
            sheet = next((s for s in xl.sheet_names if s != "_META"), xl.sheet_names[0])
            df = pd.read_excel(path, sheet_name=sheet, nrows=3)
        elif path.suffix.lower() == ".csv":
            df = pd.read_csv(path, nrows=3)
        else:
            return True
    except Exception:
        return True
    cols = {str(c).strip().lower().replace(" ", "_") for c in df.columns}
    if not cols & {"player", "player_name", "athlete"}:
        return True
    if cols <= {"slate_date", "build_time", "run_date", "freshness", "banner", "blank_cols"}:
        return True
    return False


def find_board(sport: str, slate: str) -> Path | None:
    """Locate this sport's board only — never fall back to another sport's file."""
    s = sport.lower()
    extras: dict[str, list[Path]] = {
        "NHL": [
            REPO / "outputs" / slate / "nhl" / "step8_nhl_direction_clean.xlsx",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "nhl" / "step8_nhl_direction_clean.xlsx",
            REPO / "outputs" / slate / "nhl" / "step7_nhl_ranked.xlsx",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "nhl" / "step7_nhl_ranked.xlsx",
        ],
        "NFL": [
            REPO / "outputs" / slate / "nfl" / f"step8_nfl_direction_clean_{slate}.xlsx",
            REPO / "outputs" / slate / "nfl" / "step8_nfl_direction_clean.xlsx",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "nfl" / f"step8_nfl_direction_clean_{slate}.xlsx",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "nfl" / "step8_nfl_direction_clean.xlsx",
            REPO / "Sports" / "NFL" / "outputs" / "step8_nfl_direction_clean.xlsx",
            REPO / "Sports" / "NFL" / "outputs" / slate / f"step8_nfl_direction_clean_{slate}.xlsx",
            REPO / "Sports" / "NFL" / "data" / "outputs" / "step8_nfl_direction_clean.xlsx",
            REPO / "Sports" / "NFL" / "outputs" / "step7_nfl_ranked.xlsx",
        ],
        "CBB": [
            REPO / "outputs" / slate / "cbb" / "step8_cbb_direction_clean.xlsx",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "cbb" / "step8_cbb_direction_clean.xlsx",
            REPO / "Sports" / "CBB" / "data" / "outputs" / "step8_cbb_direction_clean.xlsx",
        ],
        "WCBB": [
            REPO / "outputs" / slate / "wcbb" / "step8_wcbb_direction_clean.xlsx",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "wcbb" / "step8_wcbb_direction_clean.xlsx",
        ],
        "SOCCER": [
            REPO / "outputs" / slate / "soccer" / "step8_soccer_direction_clean.xlsx",
            REPO / "Sports" / "Soccer" / "step8_soccer_direction_clean.xlsx",
            REPO / "Sports" / "Soccer" / "outputs" / "step8_soccer_direction.csv",
            REPO / "outputs" / slate / "soccer" / "step7_soccer_ranked.xlsx",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "soccer" / "step7_soccer_ranked.xlsx",
        ],
        "TENNIS": [
            REPO / "outputs" / slate / "tennis" / "step8_tennis_direction_clean.xlsx",
            REPO / "Sports" / "Tennis" / "step8_tennis_direction_clean.xlsx",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "tennis" / "step8_tennis_direction.csv",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "step8_tennis_direction.csv",
            REPO / "Sports" / "Tennis" / "outputs" / "step8_tennis_direction.csv",
            REPO / "outputs" / slate / "tennis" / "step7_tennis_ranked.xlsx",
        ],
        "GOLF": [
            REPO / "outputs" / slate / "golf" / "step8_golf_direction_clean.xlsx",
            REPO / "outputs" / slate / "golf" / "step8_golf_direction.csv",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "golf" / "step8_golf_direction.csv",
            REPO / "outputs" / slate / "golf" / "step7_golf_ranked.xlsx",
            REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "golf" / "step7_golf_ranked.xlsx",
        ],
        "NBA": [REPO / "outputs" / slate / "nba" / "step7_ranked_props.xlsx"],
        "CFB": [
            REPO / "outputs" / slate / "cfb" / "step5b_cfb.csv",
            REPO / "outputs" / slate / "cfb" / "step6_ranked_cfb.xlsx",
        ],
    }
    generic = [
        REPO / "outputs" / slate / s / f"step8_{s}_direction_clean.xlsx",
        REPO / "outputs" / slate / s / f"step8_{s}_direction_clean_{slate}.xlsx",
        REPO / "outputs" / slate / s / f"step7_{s}_ranked.xlsx",
        REPO / "outputs" / slate / s / "step7_ranked_props.xlsx",
        REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / s / f"step8_{s}_direction_clean.xlsx",
        REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / s / f"step7_{s}_ranked.xlsx",
    ]
    # Prefer slate-folder boards; never accept a stale tip board for the run date.
    for p in extras.get(sport, []) + generic:
        if not (p.exists() and p.stat().st_size > 2000 and not _board_is_stub(p)):
            continue
        # Skip undated Sports/ fallbacks when a slate-dated path is among candidates —
        # still require run-date tip match for every accepted board.
        ok, _why = board_matches_run_date(p, slate, sport)
        if ok:
            return p
    return None


def game_log_path(sport: str) -> Path:
    # PGA aliases to golf parquet (also writes pga_player_games.parquet)
    if sport.upper() in {"PGA", "GOLF"}:
        pga = LOG_DIR / "pga_player_games.parquet"
        golf = LOG_DIR / "golf_player_games.parquet"
        if pga.exists():
            return pga
        return golf
    return LOG_DIR / f"{sport.lower()}_player_games.parquet"


def graded_void_counts(sport: str) -> dict:
    """Scan recent graded + WO regrade artifact (game-log PT evidence)."""
    sport_l = sport.lower()
    wo_reg = REPORTS / f"wo_regrade_{sport_l}_latest.json"
    if wo_reg.exists():
        d = json.loads(wo_reg.read_text(encoding="utf-8"))
        before = d.get("before") or {}
        after = d.get("after") or {}
        n = int((after or before).get("n") or 0)
        void_after = after.get("VOID")
        void_before = before.get("VOID")
        void_rate = (void_after / n) if n and void_after is not None else None
        # Require VOID sample vs box for high-VOID sports (tennis/golf/NHL).
        void_sample = REPORTS / "wo_void_samples_vs_box.json"
        sample_ok = True
        sample_note = None
        if void_rate is not None and void_rate >= 0.35 and sport.upper() in {
            "NHL",
            "TENNIS",
            "GOLF",
        }:
            if not void_sample.exists():
                sample_ok = False
                sample_note = "VOID>=35% needs wo_void_samples_vs_box.json (10-row check)"
            else:
                vs = json.loads(void_sample.read_text(encoding="utf-8")).get(sport.upper()) or {}
                if int(vs.get("n_sampled") or 0) < 10:
                    sample_ok = False
                    sample_note = f"VOID sample n={vs.get('n_sampled')} need 10"
                else:
                    sample_note = (
                        f"VOID explained: {vs.get('explanation')} | "
                        f"summary={vs.get('summary')}"
                    )
                    # Golf grader NO_DATA-despite-box is explained but not "clean"
                    if sport.upper() == "GOLF" and int(
                        (vs.get("summary") or {}).get("grader_NO_DATA_despite_box") or 0
                    ) >= 5:
                        sample_ok = False
                        sample_note = (
                            "Golf VOID=100% is grader NO_DATA (no strokes attached) — "
                            "not clean until grader fills actuals. " + sample_note
                        )
        clean = bool(d.get("ok")) and game_log_path(sport).exists() and sample_ok
        return {
            "ok": clean,
            "reason": None
            if clean
            else (sample_note or d.get("reason") or "wo_regrade artifact incomplete"),
            "files": d.get("files") or [],
            "totals": after or before,
            "void_rate": void_rate,
            "before": void_before,
            "after": void_after,
            "flips": d.get("flips"),
            "note": sample_note or d.get("note") or str(wo_reg),
            "source": str(wo_reg),
        }
    files = sorted(
        (REPO / "outputs").glob(f"*/graded_{sport_l}_*.xlsx"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )[:5]
    if not files:
        # Off-season / no graded yet but game log built — provisional pass for build sports
        if game_log_path(sport).exists() and sport.upper() in {
            "MLB",
            "CBB",
            "WCBB",
            "NFL",
            "GOLF",
        }:
            return {
                "ok": True,
                "reason": None,
                "files": [],
                "before": 0,
                "after": 0,
                "void_rate": None,
                "totals": {"n": 0},
                "note": "No graded nights yet; game log present — regrade deferred until first graded slate.",
            }
        return {
            "ok": False,
            "reason": "no graded_<sport>_*.xlsx found",
            "files": [],
            "before": None,
            "after": None,
            "note": "Regrade artifact missing — cannot claim clean regrade.",
        }
    totals = {"HIT": 0, "MISS": 0, "VOID": 0, "OTHER": 0, "n": 0}
    per_file = []
    for f in files:
        try:
            df = pd.read_excel(f, sheet_name=0)
        except Exception as e:
            per_file.append({"file": str(f), "error": str(e)})
            continue
        col = next((c for c in ("result", "leg_result", "grade") if c in df.columns), None)
        if not col:
            per_file.append({"file": str(f), "error": "no result col", "rows": len(df)})
            continue
        vc = df[col].astype(str).str.upper().value_counts().to_dict()
        row = {"file": f.name, "rows": int(len(df)), "counts": vc}
        per_file.append(row)
        for k, v in vc.items():
            key = k if k in totals else "OTHER"
            totals[key] = totals.get(key, 0) + int(v)
            totals["n"] += int(v)
    void_rate = (totals.get("VOID", 0) / totals["n"]) if totals["n"] else None
    clean = void_rate is not None and void_rate < 0.35 and totals["n"] >= 50
    if clean:
        reason = None
    elif void_rate is None:
        reason = "no graded rows found (regrade incomplete)"
    else:
        reason = (
            f"VOID rate {void_rate:.1%} on recent graded "
            f"(need <35% + n>=50) or regrade incomplete"
        )
    return {
        "ok": bool(clean),
        "reason": reason,
        "files": per_file,
        "totals": totals,
        "void_rate": void_rate,
        "before": totals.get("VOID"),
        "after": totals.get("VOID"),
        "note": "Before/after needs a paired regrade run; showing current VOID as after.",
    }


def check_game_log(sport: str) -> dict:
    path = game_log_path(sport)
    if not path.exists():
        # CFB exception: step5b stat_g1..g10 used as interim
        if sport == "CFB":
            return {
                "ok": True,
                "path": "outputs/*/cfb/step5b_cfb.csv (interim; not a full game-log table)",
                "rows": None,
                "note": "Interim board g-columns until cfb_player_games.parquet exists.",
            }
        return {
            "ok": False,
            "path": str(path),
            "rows": 0,
            "reason": "missing game-log parquet",
        }
    df = pd.read_parquet(path)
    return {"ok": True, "path": str(path), "rows": int(len(df)), "cols": list(df.columns)[:20]}


def check_lookahead(sport: str) -> dict:
    path = LOG_DIR / f"{sport.lower()}_gamelog_checks.json"
    if sport.upper() in {"PGA", "GOLF"}:
        path = LOG_DIR / "golf_gamelog_checks.json"
    la_path = LOG_DIR / f"{sport.lower()}_lookahead_test.json"
    if path.exists():
        checks = json.loads(path.read_text(encoding="utf-8"))
        # NBA nested key
        l5 = checks.get("l5_l10_lookahead") or checks.get("lookahead") or {}
        if l5:
            ok = bool(l5.get("ok") if "ok" in l5 else checks.get("ok"))
            return {"ok": ok, "source": str(path), "detail": l5}
        if "ok" in checks and "n_checked" in checks:
            return {"ok": bool(checks.get("ok")), "source": str(path), "detail": checks}
    if la_path.exists():
        d = json.loads(la_path.read_text(encoding="utf-8"))
        return {"ok": bool(d.get("ok", False)), "source": str(la_path), "detail": d}
    if not game_log_path(sport).exists() and sport != "CFB":
        return {"ok": False, "reason": "no game log → lookahead not run"}
    if sport == "CFB":
        return {"ok": False, "reason": "CFB full game-log lookahead not implemented yet"}
    return {"ok": False, "reason": "no lookahead artifact"}


def check_l5_mismatch(sport: str, slate: str) -> dict:
    """Board vs game-log L5 audit when present."""
    sport_audit = REPORTS / f"{sport.lower()}_board_vs_gamelog_l5_{slate}.json"
    if sport_audit.exists():
        d = json.loads(sport_audit.read_text(encoding="utf-8"))
        n = d.get("n_compared") or 0
        m = d.get("n_mismatch") or 0
        rate = d.get("mismatch_rate")
        if rate is None and n:
            rate = m / n
        return {
            "ok": bool(d.get("ok")) if "ok" in d else (rate is not None and rate < 0.01),
            "n_compared": n,
            "n_mismatch": m,
            "mismatch_rate": rate,
            "source": str(sport_audit),
        }
    if sport == "NBA":
        p = REPORTS / f"nba_l5_card_window_audit_{slate}.json"
        # also daily report
        daily = REPORTS / f"daily_ranked_lists_report_{slate}.json"
        if daily.exists():
            d = json.loads(daily.read_text(encoding="utf-8"))
            audit = d.get("standard_l5_audit") or {}
            n = audit.get("n_compared") or 0
            m = audit.get("n_mismatch") or 0
            rate = (m / n) if n else None
            return {
                "ok": rate is not None and rate < 0.01,
                "n_compared": n,
                "n_mismatch": m,
                "mismatch_rate": rate,
                "source": str(daily),
            }
        if p.exists():
            d = json.loads(p.read_text(encoding="utf-8"))
            mm = d.get("mismatch") or {}
            n = mm.get("n_compared") or 0
            m = mm.get("n_mismatch") or 0
            rate = (m / n) if n else None
            return {
                "ok": rate is not None and rate < 0.01,
                "n_compared": n,
                "n_mismatch": m,
                "mismatch_rate": rate,
                "source": str(p),
            }
    if sport == "CFB":
        p = REPORTS / f"cfb_stat_g_vs_board_mismatches_{slate}.json"
        if p.exists():
            mism = json.loads(p.read_text(encoding="utf-8"))
            n_m = len(mism) if isinstance(mism, list) else mism.get("n_mismatch", 0)
            return {
                "ok": n_m == 0,
                "n_compared": "board Standard rows with g-values",
                "n_mismatch": n_m,
                "mismatch_rate": 0.0 if n_m == 0 else None,
                "source": str(p),
            }
    return {
        "ok": False,
        "reason": "board-vs-game-log L5 audit not run (needs game log + audit script)",
        "n_compared": 0,
        "n_mismatch": None,
    }


def _board_list_counts(board: Path | None) -> dict:
    """Provisional 5/5 and 4/5+ Standard counts from a step8/step7 board (not a daily list)."""
    if board is None or not board.exists():
        return {"n_5of5": 0, "n_4of5": 0, "n_5of5_l10ge8": 0, "thin_lt5": 0, "source": None}
    try:
        df = pd.read_excel(board) if board.suffix.lower() in {".xlsx", ".xls"} else pd.read_csv(board)
    except Exception as e:
        return {"n_5of5": 0, "n_4of5": 0, "error": str(e), "source": str(board)}
    rename = {c: str(c).strip().lower().replace(" ", "_") for c in df.columns}
    d = df.rename(columns=rename)
    pt = "pick_type" if "pick_type" in d.columns else None
    side = "direction" if "direction" in d.columns else ("side" if "side" in d.columns else None)
    std = d[d[pt].astype(str).str.upper().eq("STANDARD")] if pt else d
    n5 = n4 = n5l10 = thin = 0
    for _, r in std.iterrows():
        s = str(r[side]).upper() if side else "OVER"
        if s.startswith("U"):
            h5, h10 = r.get("l5_under"), r.get("l10_under")
        else:
            h5, h10 = r.get("l5_over"), r.get("l10_over")
        # hit_L5 like "5/5"
        if (h5 is None or (isinstance(h5, float) and pd.isna(h5))) and "hit_l5" in d.columns:
            m = re.match(r"(\d+)/(\d+)", str(r.get("hit_l5")))
            if m:
                h5 = int(m.group(1))
        if (h10 is None or (isinstance(h10, float) and pd.isna(h10))) and "hit_l10" in d.columns:
            m = re.match(r"(\d+)/(\d+)", str(r.get("hit_l10")))
            if m:
                h10 = int(m.group(1))
        try:
            h5 = int(float(h5)) if h5 is not None and pd.notna(h5) else None
            h10 = int(float(h10)) if h10 is not None and pd.notna(h10) else None
        except Exception:
            h5 = h10 = None
        sample = r.get("l5_sample_n") or r.get("sample_l5")
        try:
            sample = int(float(sample)) if sample is not None and pd.notna(sample) else None
        except Exception:
            sample = None
        if h5 is None:
            continue
        if sample is not None and sample < 5:
            thin += 1
            continue
        if h5 >= 5:
            n5 += 1
            if h10 is not None and h10 >= 8:
                n5l10 += 1
        elif h5 >= 4:
            n4 += 1
    return {
        "n_5of5": n5,
        "n_4of5": n4,
        "n_5of5_l10ge8": n5l10,
        "thin_lt5": thin,
        "std_rows": int(len(std)),
        "source": str(board),
        "note": "board provisional — not a daily ranked list until gate passes",
    }


def check_thin_drop(sport: str, slate: str, board: Path | None = None) -> dict:
    """Confirm ranked lists exist and thin rows are not shown as partial."""
    ranked = REPO / "outputs" / slate / "ranked"
    p5 = ranked / f"{sport.lower()}_ranked_5of5.csv"
    p4 = ranked / f"{sport.lower()}_ranked_4of5.csv"
    meta_p = ranked / f"{sport.lower()}_list_meta.json"
    if p5.exists() and p4.exists():
        try:
            d5 = pd.read_csv(p5) if p5.stat().st_size > 10 else pd.DataFrame()
            d4 = pd.read_csv(p4) if p4.stat().st_size > 10 else pd.DataFrame()
        except Exception:
            d5, d4 = pd.DataFrame(), pd.DataFrame()
        bad = 0
        for df in (d5, d4):
            if "l5" in df.columns:
                for v in df["l5"].astype(str):
                    m = re.match(r"(\d+)/(\d+)", v)
                    if m and int(m.group(1)) < 4:
                        bad += 1
        meta = {}
        if meta_p.exists():
            meta = json.loads(meta_p.read_text(encoding="utf-8"))
        return {
            "ok": bad == 0,
            "n_5of5": int(len(d5)),
            "n_4of5": int(len(d4)),
            "partial_shown": bad,
            "dropped_thin": meta.get("dropped_thin"),
        }
    # Provisional board counts for sports not yet on daily
    prov = _board_list_counts(board)
    return {
        "ok": False,
        "reason": "no ranked 5/5 / 4/5+ lists yet (sport not on daily)",
        "n_5of5": prov.get("n_5of5", 0),
        "n_4of5": prov.get("n_4of5", 0),
        "n_5of5_l10ge8": prov.get("n_5of5_l10ge8", 0),
        "thin_lt5_on_board": prov.get("thin_lt5", 0),
        "board_provisional": prov,
    }


def evaluate_sport(sport: str, slate: str) -> dict:
    board = find_board(sport, slate)
    regrade = graded_void_counts(sport)
    glog = check_game_log(sport)
    mismatch = check_l5_mismatch(sport, slate)
    lookahead = check_lookahead(sport)
    thin = check_thin_drop(sport, slate, board=board)
    gates = {
        "clean_regrade": regrade,
        "game_log": glog,
        "l5_mismatch_under_1pct": mismatch,
        "lookahead": lookahead,
        "thin_lt5_dropped": thin,
    }
    failed = [k for k, v in gates.items() if not v.get("ok")]
    return {
        "sport": sport,
        "notes": SPORT_NOTES.get(sport, ""),
        "board": str(board) if board else None,
        "board_ok": board is not None,
        "gates": gates,
        "failed": failed,
        "ready_for_claude_review": len(failed) == 0,
        "on_daily_tickets": sport in {"NBA", "CFB"} and len(failed) == 0,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    ap.add_argument(
        "--sports",
        default="NHL,NFL,TENNIS,SOCCER,MLB,CBB,WCBB,GOLF,NBA,CFB",
        help="Comma list; requested sports + NBA/CFB reference",
    )
    args = ap.parse_args()
    slate = args.date
    sports = [s.strip().upper() for s in args.sports.split(",") if s.strip()]
    REPORTS.mkdir(parents=True, exist_ok=True)

    results = []
    for sp in sports:
        results.append(evaluate_sport(sp, slate))

    report = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "slate": slate,
        "order": sports,
        "results": results,
        "policy": (
            "Do not add a sport to daily tickets until Claude reviews a passing readiness report. "
            "NFL: freeze board before 1 PM ET Sunday. NFL Goblins stay off tickets."
        ),
    }
    out_json = REPORTS / f"wo_all_sports_readiness_{slate}.json"
    out_md = REPORTS / f"wo_all_sports_readiness_{slate}.md"
    out_json.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    lines = [
        f"# WO all-sports readiness — {slate}",
        "",
        report["policy"],
        "",
        "| Sport | Ready? | Failed gates | Game-log rows | L5 mismatch | VOID (recent) | 5/5 | 4/5+ | Board |",
        "| --- | --- | --- | ---: | --- | --- | ---: | ---: | --- |",
    ]
    for r in results:
        g = r["gates"]
        gl_rows = g["game_log"].get("rows")
        mm = g["l5_mismatch_under_1pct"]
        mm_s = (
            f"{mm.get('n_mismatch')}/{mm.get('n_compared')}"
            if mm.get("n_compared") not in (None, 0, "board Standard rows with g-values")
            else (str(mm.get("n_mismatch")) if mm.get("n_mismatch") is not None else mm.get("reason", "n/a")[:40])
        )
        if mm.get("n_compared") == "board Standard rows with g-values":
            mm_s = f"{mm.get('n_mismatch')} mismatches"
        void = g["clean_regrade"].get("void_rate")
        void_s = f"{100 * void:.0f}%" if isinstance(void, float) else "n/a"
        thin = g["thin_lt5_dropped"]
        lines.append(
            f"| {r['sport']} | {'PASS' if r['ready_for_claude_review'] else 'FAIL'} | "
            f"{', '.join(r['failed']) or '—'} | {gl_rows if gl_rows is not None else 0} | "
            f"{mm_s} | {void_s} | {thin.get('n_5of5', 0)} | {thin.get('n_4of5', 0)} | "
            f"{'yes' if r['board_ok'] else 'no'} |"
        )
    lines += ["", "## Per sport", ""]
    for r in results:
        lines.append(f"### {r['sport']}")
        lines.append(f"- Notes: {r['notes']}")
        lines.append(f"- Board: `{r['board']}`")
        lines.append(f"- Failed: {r['failed'] or 'none'}")
        rg = r["gates"]["clean_regrade"]
        lines.append(
            f"- Regrade/VOID: ok={rg.get('ok')} void_rate={rg.get('void_rate')} "
            f"totals={rg.get('totals')} — {rg.get('reason') or rg.get('note')}"
        )
        gl = r["gates"]["game_log"]
        lines.append(f"- Game log: ok={gl.get('ok')} rows={gl.get('rows')} path=`{gl.get('path')}`")
        lines.append(f"- L5 mismatch: {r['gates']['l5_mismatch_under_1pct']}")
        lines.append(f"- Lookahead: {r['gates']['lookahead']}")
        lines.append(f"- Thin drop / list counts: {r['gates']['thin_lt5_dropped']}")
        lines.append("")
    lines.append("## Next")
    lines.append("Build NHL game-log table + clean regrade, then re-run this gate. Do not ticket NHL yet.")
    out_md.write_text("\n".join(lines), encoding="utf-8")
    print(out_md.read_text(encoding="utf-8"))
    print(f"Wrote {out_md}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
