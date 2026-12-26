#!/usr/bin/env python3
"""Rebuild WO ranked lists (Kevin 1a/1b, 2026-10-31).

Three books per sport: Standard, Goblin (More-only), Demon (More-only).
Same L5/L10 gates. Exclude: Longest*, Shortest*, Combo, Fantasy, saves.
Demon rows are routed to Demon lists — never dropped_demon.
Drop-reason funnel written per sport (short/empty Demon lists included).

  py -3.14 scripts/wo_rebuild_ranked_lists.py --date 2026-10-31
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from wo_all_sports_readiness import find_board  # noqa: E402
from wo_fix_readiness_gates import PROP_TO_LOG, PT_COL  # noqa: E402
from utils.game_log_windows import norm_player  # noqa: E402

REPORTS = REPO / "data" / "reports"
LOG_DIR = REPO / "data" / "game_logs"


def _load_log(sport: str) -> pd.DataFrame | None:
    p = LOG_DIR / f"{sport.lower()}_player_games.parquet"
    if sport.upper() == "GOLF" and not p.exists():
        p = LOG_DIR / "pga_player_games.parquet"
    if not p.exists():
        return None
    df = pd.read_parquet(p)
    df["game_date"] = df["game_date"].astype(str).str[:10]
    if "player_key" not in df.columns:
        df["player_key"] = df["player"].map(norm_player)
    # Derive combo stocks when absent (NBA Blks+Stls)
    if sport.upper() == "NBA" and "stocks" not in df.columns and {"blk", "stl"}.issubset(df.columns):
        df["stocks"] = pd.to_numeric(df["blk"], errors="coerce").fillna(0) + pd.to_numeric(
            df["stl"], errors="coerce"
        ).fillna(0)
    return df


def _l10_clears(h10: int | None, n10: int | None, sport: str) -> bool:
    """L10 gate: NBA ≥8/10 (n≥10); other sports ≥80% with n≥7."""
    if h10 is None or n10 is None:
        return False
    n10 = int(n10)
    h10 = int(h10)
    if sport.upper() == "NBA":
        return n10 >= 10 and h10 >= 8
    if n10 < 7:
        return False
    return (h10 / n10) >= 0.8


def _log_dir_hits(
    log_by: dict,
    *,
    player: object,
    prop: object,
    side: str,
    line: object,
    asof: str,
    sport: str,
) -> tuple[int | None, int | None, int, int]:
    """Return (l5_hits, l10_hits, n5, n10) from game log. None hits = unmapped/thin."""
    pmap = PROP_TO_LOG.get(sport.upper(), {})
    prop_s = str(prop or "").lower().strip()
    stat = pmap.get(prop_s) or pmap.get(prop_s.replace(" ", "_"))
    if not stat:
        return None, None, 0, 0
    pk = norm_player(player)
    g = log_by.get(pk)
    if g is None or g.empty:
        return None, None, 0, 0
    if stat not in g.columns:
        return None, None, 0, 0
    pt_col = PT_COL.get(sport.upper(), "minutes")
    played = g[
        (g["game_date"] < str(asof)[:10])
        & (pd.to_numeric(g[pt_col], errors="coerce").fillna(0) > 0)
    ]
    if "phase" in played.columns:
        played = played[played["phase"].astype(str).isin(["REGULAR", "PLAYOFF", "PLAYIN"])]
    # Tennis: retirements/walkovers must not pad Games Won L5 (matches=0 already DNP;
    # also drop void_match==1 and RET/W/O scores if present).
    if sport.upper() == "TENNIS":
        if "void_match" in played.columns:
            played = played[pd.to_numeric(played["void_match"], errors="coerce").fillna(0) == 0]
        if "score" in played.columns:
            sc = played["score"].astype(str).str.upper()
            played = played[
                ~sc.str.contains(r"\bRET\b|\bW/O\b|\bWO\b|\bWALKOVER\b|\bDEF\b", regex=True, na=False)
            ]
    played = played[played[stat].notna()]
    if played.empty:
        return None, None, 0, 0
    played = played.sort_values("game_date")
    line_f = pd.to_numeric(line, errors="coerce")
    if pd.isna(line_f):
        return None, None, 0, 0
    under = str(side or "OVER").upper().startswith("U")

    def _hits(window: pd.DataFrame) -> int:
        vals = pd.to_numeric(window[stat], errors="coerce")
        if under:
            return int((vals < float(line_f)).sum())
        return int((vals > float(line_f)).sum())

    n5 = min(5, len(played))
    n10 = min(10, len(played))
    if n5 < 5:
        return None, None, n5, n10
    w5 = played.tail(5)
    w10 = played.tail(n10)
    h5 = _hits(w5)
    h10 = _hits(w10) if n10 else None
    return h5, h10, n5, n10

_LONGEST_RE = re.compile(
    r"longest|shortest|combo|fantasy|anytime_td|anytime td",
    re.I,
)
# Soccer: Goalie Saves / Saves off tickets (and off WO lists) by rule
_SAVES_RE = re.compile(r"^\s*(goalie\s+)?saves?\s*$", re.I)


def _norm_cols(df: pd.DataFrame) -> pd.DataFrame:
    out = df.rename(columns={c: str(c).strip().lower().replace(" ", "_") for c in df.columns})
    if out.columns.duplicated().any():
        out = out.loc[:, ~out.columns.duplicated()].copy()
    return out


def _format_tip(raw: object, slate: str) -> str:
    """Ensure tip has a parseable datetime for the tip-buffer filter."""
    s = str(raw or "").strip()
    if not s or s.lower() in {"nan", "none"}:
        return ""
    # Already ISO / slate-dated
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        # Guard against "2026-10-31 08/30 11:00" double-prefix from MM/DD tips
        rest = s[10:].strip()
        if rest[:2].isdigit() and "/" in rest[:5]:
            s = rest  # fall through to MM/DD parse below
        else:
            return s[:19]
    # MM/DD or MM/DD/YYYY + time
    for fmt in (
        "%m/%d/%Y %I:%M %p",
        "%m/%d/%Y %H:%M",
        "%m/%d %I:%M %p",
        "%m/%d %H:%M",
        "%m/%d/%Y %I:%M%p",
        "%m/%d %I:%M%p",
    ):
        try:
            from datetime import datetime as _dt

            dt = _dt.strptime(s.replace(" ET", "").strip(), fmt)
            year = int(slate[:4]) if len(slate) >= 4 else dt.year
            if dt.year == 1900:
                dt = dt.replace(year=year)
            return dt.strftime("%Y-%m-%d %H:%M")
        except Exception:
            continue
    # time-only like "4:00 PM" / "19:00"
    return f"{slate} {s}"[:22]


def _is_excluded_prop(prop: object, sport: str = "") -> bool:
    s = str(prop or "")
    if _LONGEST_RE.search(s):
        return True
    if "combo" in s.lower() or "(combo)" in s.lower():
        return True
    if sport.upper() == "SOCCER" and _SAVES_RE.match(s):
        return True
    return False


def _dir_hits(row: pd.Series, window: str) -> int | None:
    side = str(row.get("direction") or row.get("bet_direction") or row.get("side") or "OVER").upper()
    over = not side.startswith("U")
    col = f"l{window}_{'over' if over else 'under'}"
    v = row.get(col)
    try:
        return int(float(v)) if v is not None and pd.notna(v) else None
    except Exception:
        return None


def _sample_n(row: pd.Series, window: str) -> int | None:
    for c in (f"sample_l{window}", f"l{window}_sample_n", f"l{window}_games_played"):
        if c in row.index and pd.notna(row.get(c)):
            try:
                return int(float(row.get(c)))
            except Exception:
                pass
    # infer from hit frac if present
    return None


def rebuild_sport(sport: str, slate: str, ranked_dir: Path) -> dict:
    from wo_all_sports_readiness import board_matches_run_date  # noqa: WPS433

    board_path = find_board(sport, slate)
    funnel: Counter[str] = Counter()
    empty_meta = {
        "ok": True,
        "n_5of5": 0,
        "n_4of5": 0,
        "n_goblin_5of5": 0,
        "n_goblin_4of5": 0,
        "n_demon_5of5": 0,
        "n_demon_4of5": 0,
        "board_standard": 0,
        "board_goblin": 0,
        "board_demon": 0,
    }
    if board_path is None:
        funnel["no_board_for_run_date"] = 1
        _write_empty(ranked_dir, sport, funnel)
        return {
            "sport": sport,
            **empty_meta,
            "funnel": dict(funnel),
            "board": None,
            "skip_reason": "no board for run date (missing or stale tips)",
        }

    ok_board, board_why = board_matches_run_date(board_path, slate, sport)
    funnel["board_date_check"] = board_why
    if not ok_board:
        funnel["skipped_stale_board"] = 1
        _write_empty(ranked_dir, sport, funnel)
        return {
            "sport": sport,
            **empty_meta,
            "funnel": dict(funnel),
            "board": str(board_path),
            "skip_reason": board_why,
        }

    if board_path.suffix in {".xlsx", ".xls"}:
        xl = pd.ExcelFile(board_path)
        sheet = next((s for s in xl.sheet_names if s != "_META"), xl.sheet_names[0])
        raw = pd.read_excel(board_path, sheet_name=sheet)
        funnel["board_sheet"] = sheet
    else:
        raw = pd.read_csv(board_path)
    d = _norm_cols(raw)
    funnel["board_rows"] = len(d)
    # Claude 2026-10-31: list L5/L10 from game log, not board's L5 (tennis 109 fake 5/5).
    log = _load_log(sport)
    log_by: dict = {}
    if log is not None:
        log_by = {k: g for k, g in log.groupby("player_key", sort=False)}
        funnel["l5_source"] = "game_log"
    else:
        funnel["l5_source"] = "board_fallback_no_log"

    # pick type
    if "pick_type" in d.columns:
        d["_pt"] = d["pick_type"].astype(str).str.upper()
    else:
        d["_pt"] = "STANDARD"
        funnel["pick_type_missing_assumed_standard"] = len(d)

    goblins = d[d["_pt"] == "GOBLIN"].copy()
    demons = d[d["_pt"] == "DEMON"].copy()
    std = d[d["_pt"] == "STANDARD"].copy()
    funnel["standard_rows"] = len(std)
    funnel["goblin_rows"] = len(goblins)
    funnel["demon_rows"] = len(demons)  # routed to Demon book — never drop

    side_c = next(
        (c for c in ("direction", "bet_direction", "side") if c in d.columns),
        None,
    )
    prop_c = next((c for c in ("prop_type", "prop", "prop_norm", "prop_display") if c in d.columns), None)
    player_c = next((c for c in ("player", "player_name") if c in d.columns), None)
    team_c = next((c for c in ("team", "team_name", "team_abbr") if c in d.columns), None)
    tip_c = next(
        (c for c in ("tip", "tip_et", "game_time", "start_time", "commence_time", "game_date") if c in d.columns),
        None,
    )
    # Standard line lookup for same player+prop (Demon list shows both lines)
    std_line_by: dict[tuple[str, str], float] = {}
    for _, sr in std.iterrows():
        pk = norm_player(sr.get(player_c) if player_c else "")
        prop_k = str(sr.get(prop_c) or "").lower().strip()
        line_v = pd.to_numeric(sr.get("line"), errors="coerce")
        if pk and prop_k and pd.notna(line_v):
            std_line_by[(pk, prop_k)] = float(line_v)

    rows5: list[dict] = []
    rows4: list[dict] = []
    g5: list[dict] = []

    for _, r in std.iterrows():
        prop = r.get(prop_c) if prop_c else ""
        if _is_excluded_prop(prop, sport):
            if sport.upper() == "SOCCER" and _SAVES_RE.match(str(prop or "")):
                funnel["dropped_saves_off_tickets"] += 1
            else:
                funnel["dropped_longest_combo_fantasy"] += 1
            continue
        side = str(r.get(side_c) or "OVER").upper() if side_c else "OVER"
        if log_by:
            h5, h10, n5, n10 = _log_dir_hits(
                log_by,
                player=r.get(player_c) if player_c else "",
                prop=prop,
                side=side,
                line=r.get("line"),
                asof=slate,
                sport=sport,
            )
            if h5 is None:
                # Unmapped prop or thin history — do not trust board L5
                funnel["dropped_no_gamelog_l5"] += 1
                continue
        else:
            h5 = _dir_hits(r, "5")
            h10 = _dir_hits(r, "10")
            n5 = _sample_n(r, "5")
            n10 = _sample_n(r, "10")
            if h5 is None:
                funnel["dropped_no_l5"] += 1
                continue
        if n5 is not None and n5 < 5:
            funnel["dropped_thin_lt5_games"] += 1
            continue
        if h5 < 4:
            funnel["dropped_l5_below_4"] += 1
            continue
        model = r.get("model") or r.get("model_prob") or r.get("ml_prob") or r.get("score") or ""
        rec = {
            "rank": 0,
            "player": r.get(player_c) if player_c else "",
            "team": r.get(team_c) if team_c else "",
            "side": side,
            "prop": prop,
            "line": r.get("line"),
            "pick_type": "Standard",
            "std_line": "",
            "l10": f"{h10}/{n10 or 10}" if h10 is not None else "",
            "l5": f"{h5}/5",
            "model_or_score": model,
            "tip": _format_tip(r.get(tip_c) if tip_c else "", slate),
            "sport": sport,
            "l10_hits": h10 if h10 is not None else -1,
            "l5_hits": h5,
            "l10_n": n10 if n10 is not None else (10 if h10 is not None else 0),
            "player_team": f"{r.get(player_c)} ({r.get(team_c)})" if team_c else str(r.get(player_c) or ""),
        }

        # L10 gate on BOTH 5/5 and 4/5+ (regression fix 2026-10-31)
        if not _l10_clears(h10, rec["l10_n"], sport):
            if h10 is None:
                funnel["dropped_l10_missing"] += 1
            else:
                funnel["dropped_l10_below_gate"] += 1
            continue
        if h5 == 5:
            funnel["kept_5of5"] += 1
            rows5.append(rec)
        else:
            funnel["kept_4of5"] += 1
            rows4.append(rec)

    # Goblin OVER: L5=5 → goblin_5of5; L5=4 → goblin_4of5; both need L10 gate
    g4: list[dict] = []
    for _, r in goblins.iterrows():
        prop = r.get(prop_c) if prop_c else ""
        if _is_excluded_prop(prop, sport):
            if sport.upper() == "SOCCER" and _SAVES_RE.match(str(prop or "")):
                funnel["goblin_dropped_saves"] += 1
            else:
                funnel["goblin_dropped_longest_combo"] += 1
            continue
        if log_by:
            h5, h10, _n5, n10 = _log_dir_hits(
                log_by,
                player=r.get(player_c) if player_c else "",
                prop=prop,
                side="OVER",
                line=r.get("line"),
                asof=slate,
                sport=sport,
            )
            n10 = n10 or 0
        else:
            try:
                h5 = int(float(r.get("l5_over"))) if pd.notna(r.get("l5_over")) else None
            except Exception:
                h5 = None
            try:
                h10 = int(float(r.get("l10_over"))) if pd.notna(r.get("l10_over")) else None
            except Exception:
                h10 = None
            n10 = _sample_n(r, "10") or 10
        if h5 is None or h5 < 4:
            funnel["goblin_dropped_l5"] += 1
            continue
        if not _l10_clears(h10, n10, sport):
            funnel["goblin_dropped_l10"] += 1
            continue
        grec = {
            "rank": 0,
            "player": r.get(player_c) if player_c else "",
            "team": r.get(team_c) if team_c else "",
            "side": "OVER",
            "prop": prop,
            "line": r.get("line"),
            "pick_type": "Goblin",
            "std_line": "",
            "l10": f"{h10}/{n10}",
            "l5": f"{h5}/5",
            "model_or_score": "",
            "tip": _format_tip(r.get(tip_c) if tip_c else "", slate),
            "sport": sport,
            "l10_hits": h10,
            "l5_hits": h5,
        }
        if h5 == 5:
            g5.append(grec)
            funnel["goblin_kept_5of5"] += 1
        else:
            g4.append(grec)
            funnel["goblin_kept_4of5"] += 1

    # Demon OVER only (Kevin 1a): same L5/L10 gates; short lists reported with funnel
    d5: list[dict] = []
    d4: list[dict] = []
    for _, r in demons.iterrows():
        prop = r.get(prop_c) if prop_c else ""
        if _is_excluded_prop(prop, sport):
            if sport.upper() == "SOCCER" and _SAVES_RE.match(str(prop or "")):
                funnel["demon_dropped_saves"] += 1
            else:
                funnel["demon_dropped_longest_combo"] += 1
            continue
        # More only — never list Demon UNDER
        side = str(r.get(side_c) or "OVER").upper() if side_c else "OVER"
        if side.startswith("U"):
            funnel["demon_dropped_under"] += 1
            continue
        if log_by:
            h5, h10, _n5, n10 = _log_dir_hits(
                log_by,
                player=r.get(player_c) if player_c else "",
                prop=prop,
                side="OVER",
                line=r.get("line"),
                asof=slate,
                sport=sport,
            )
            n10 = n10 or 0
        else:
            try:
                h5 = int(float(r.get("l5_over"))) if pd.notna(r.get("l5_over")) else None
            except Exception:
                h5 = None
            try:
                h10 = int(float(r.get("l10_over"))) if pd.notna(r.get("l10_over")) else None
            except Exception:
                h10 = None
            n10 = _sample_n(r, "10") or 10
        if h5 is None:
            funnel["demon_dropped_no_gamelog_l5"] += 1
            continue
        if h5 < 4:
            funnel["demon_dropped_l5"] += 1
            continue
        if not _l10_clears(h10, n10, sport):
            funnel["demon_dropped_l10"] += 1
            continue
        pk = norm_player(r.get(player_c) if player_c else "")
        prop_k = str(prop or "").lower().strip()
        std_line = std_line_by.get((pk, prop_k), "")
        drec = {
            "rank": 0,
            "player": r.get(player_c) if player_c else "",
            "team": r.get(team_c) if team_c else "",
            "side": "OVER",
            "prop": prop,
            "line": r.get("line"),
            "pick_type": "Demon",
            "std_line": std_line,
            "l10": f"{h10}/{n10}",
            "l5": f"{h5}/5",
            "model_or_score": "",
            "tip": _format_tip(r.get(tip_c) if tip_c else "", slate),
            "sport": sport,
            "l10_hits": h10,
            "l5_hits": h5,
        }
        if h5 == 5:
            d5.append(drec)
            funnel["demon_kept_5of5"] += 1
        else:
            d4.append(drec)
            funnel["demon_kept_4of5"] += 1

    rows5.sort(key=lambda r: (-r["l10_hits"], -r["l5_hits"], str(r["player"])))
    rows4.sort(key=lambda r: (-r["l10_hits"], -r["l5_hits"], str(r["player"])))
    g5.sort(key=lambda r: (-r["l10_hits"], -r["l5_hits"], str(r["player"])))
    g4.sort(key=lambda r: (-r["l10_hits"], -r["l5_hits"], str(r["player"])))
    d5.sort(key=lambda r: (-r["l10_hits"], -r["l5_hits"], str(r["player"])))
    d4.sort(key=lambda r: (-r["l10_hits"], -r["l5_hits"], str(r["player"])))
    for i, r in enumerate(rows5, 1):
        r["rank"] = i
    for i, r in enumerate(rows4, 1):
        r["rank"] = i
    for i, r in enumerate(g5, 1):
        r["rank"] = i
    for i, r in enumerate(g4, 1):
        r["rank"] = i
    for i, r in enumerate(d5, 1):
        r["rank"] = i
    for i, r in enumerate(d4, 1):
        r["rank"] = i

    cols = [
        "rank",
        "player",
        "team",
        "side",
        "prop",
        "line",
        "pick_type",
        "std_line",
        "l10",
        "l5",
        "model_or_score",
        "tip",
        "sport",
        "player_team",
        "l10_hits",
        "l5_hits",
    ]
    ranked_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows5, columns=cols).to_csv(ranked_dir / f"{sport.lower()}_ranked_5of5.csv", index=False)
    pd.DataFrame(rows4, columns=cols).to_csv(ranked_dir / f"{sport.lower()}_ranked_4of5.csv", index=False)
    gcols = [c for c in cols if c != "player_team"]
    pd.DataFrame(g5, columns=gcols).to_csv(ranked_dir / f"{sport.lower()}_goblin_5of5.csv", index=False)
    pd.DataFrame(g4, columns=gcols).to_csv(ranked_dir / f"{sport.lower()}_goblin_4of5.csv", index=False)
    pd.DataFrame(d5, columns=gcols).to_csv(ranked_dir / f"{sport.lower()}_demon_5of5.csv", index=False)
    pd.DataFrame(d4, columns=gcols).to_csv(ranked_dir / f"{sport.lower()}_demon_4of5.csv", index=False)
    # Remove stale uncapped alt/uncapped goblin leftovers that bypassed L10
    for stale in (
        ranked_dir / f"{sport.lower()}_goblin_4of5_alt_lines.csv",
        ranked_dir / f"{sport.lower()}_goblin_5of5_alt_lines.csv",
        ranked_dir / f"{sport.lower()}_goblin_5of5_uncapped.csv",
    ):
        stale.unlink(missing_ok=True)

    meta = {
        "sport": sport,
        "board": str(board_path),
        "ok": True,
        "n_5of5": len(rows5),
        "n_4of5": len(rows4),
        "n_goblin_5of5": len(g5),
        "n_goblin_4of5": len(g4),
        "n_demon_5of5": len(d5),
        "n_demon_4of5": len(d4),
        "board_standard": int(funnel.get("standard_rows", 0)),
        "board_goblin": int(funnel.get("goblin_rows", 0)),
        "board_demon": int(funnel.get("demon_rows", 0)),
        "partial_shown": 0,
        "dropped_thin": funnel.get("dropped_thin_lt5_games", 0),
        "funnel": dict(funnel),
        "gates": {
            "5of5": "Standard, L5=5, L10 gate (NBA≥8/10 n≥10; else ≥80% n≥7)",
            "4of5": "Standard, L5≥4, SAME L10 gate (never L10 5–7)",
            "goblin": "Goblin OVER, L5≥4, SAME L10 gate",
            "demon": "Demon OVER only, L5≥4, SAME L10 gate",
        },
    }
    (ranked_dir / f"{sport.lower()}_list_meta.json").write_text(
        json.dumps(meta, indent=2), encoding="utf-8"
    )
    REPORTS.mkdir(parents=True, exist_ok=True)
    (REPORTS / f"wo_list_funnel_{sport.lower()}_{slate}.json").write_text(
        json.dumps(meta, indent=2), encoding="utf-8"
    )
    return meta


def _write_empty(ranked_dir: Path, sport: str, funnel: Counter) -> None:
    ranked_dir.mkdir(parents=True, exist_ok=True)
    cols = [
        "rank",
        "player",
        "team",
        "side",
        "prop",
        "line",
        "pick_type",
        "std_line",
        "l10",
        "l5",
        "model_or_score",
        "tip",
        "sport",
        "player_team",
        "l10_hits",
        "l5_hits",
    ]
    pd.DataFrame(columns=cols).to_csv(ranked_dir / f"{sport.lower()}_ranked_5of5.csv", index=False)
    pd.DataFrame(columns=cols).to_csv(ranked_dir / f"{sport.lower()}_ranked_4of5.csv", index=False)
    gcols = [c for c in cols if c != "player_team"]
    pd.DataFrame(columns=gcols).to_csv(ranked_dir / f"{sport.lower()}_goblin_5of5.csv", index=False)
    pd.DataFrame(columns=gcols).to_csv(ranked_dir / f"{sport.lower()}_goblin_4of5.csv", index=False)
    pd.DataFrame(columns=gcols).to_csv(ranked_dir / f"{sport.lower()}_demon_5of5.csv", index=False)
    pd.DataFrame(columns=gcols).to_csv(ranked_dir / f"{sport.lower()}_demon_4of5.csv", index=False)
    for stale in (
        ranked_dir / f"{sport.lower()}_goblin_4of5_alt_lines.csv",
        ranked_dir / f"{sport.lower()}_goblin_5of5_alt_lines.csv",
        ranked_dir / f"{sport.lower()}_goblin_5of5_uncapped.csv",
    ):
        stale.unlink(missing_ok=True)
    meta = {
        "sport": sport,
        "ok": True,
        "n_5of5": 0,
        "n_4of5": 0,
        "n_goblin_5of5": 0,
        "n_goblin_4of5": 0,
        "n_demon_5of5": 0,
        "n_demon_4of5": 0,
        "board_standard": 0,
        "board_goblin": 0,
        "board_demon": 0,
        "funnel": dict(funnel),
        "dropped_thin": 0,
        "partial_shown": 0,
    }
    (ranked_dir / f"{sport.lower()}_list_meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    ap.add_argument(
        "--sports",
        default="NBA,CFB,NHL,NFL,TENNIS,SOCCER,GOLF,MLB,CBB,WCBB",
    )
    args = ap.parse_args()
    slate = args.date
    sports = [s.strip().upper() for s in args.sports.split(",") if s.strip()]
    ranked = REPO / "outputs" / slate / "ranked"
    results = []
    for sp in sports:
        print(f"=== {sp} ===", flush=True)
        m = rebuild_sport(sp, slate, ranked)
        results.append(m)
        print(
            f"  Std board={m.get('board_standard')} 5/5={m.get('n_5of5')} 4/5+={m.get('n_4of5')} · "
            f"Gob board={m.get('board_goblin')} 5/5={m.get('n_goblin_5of5')} 4/5+={m.get('n_goblin_4of5')} · "
            f"Dem board={m.get('board_demon')} 5/5={m.get('n_demon_5of5')} 4/5+={m.get('n_demon_4of5')}",
            flush=True,
        )
    out = REPORTS / f"wo_list_funnels_{slate}.json"
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    # markdown summary
    lines = [f"# WO list funnels — {slate}", ""]
    for m in results:
        lines.append(f"## {m['sport']}")
        lines.append(
            f"- Board Std/Gob/Dem: **{m.get('board_standard')}** / "
            f"**{m.get('board_goblin')}** / **{m.get('board_demon')}**"
        )
        lines.append(
            f"- Standard 5/5: **{m.get('n_5of5')}** · 4/5+: **{m.get('n_4of5')}** · "
            f"Goblin 5/5: **{m.get('n_goblin_5of5')}** · 4/5+: **{m.get('n_goblin_4of5')}** · "
            f"Demon 5/5: **{m.get('n_demon_5of5')}** · 4/5+: **{m.get('n_demon_4of5')}**"
        )
        lines.append("- Drop / funnel reasons:")
        for k, v in sorted(
        (m.get("funnel") or {}).items(),
        key=lambda kv: (-(kv[1] if isinstance(kv[1], (int, float)) else 0), str(kv[0])),
    ):
            lines.append(f"  - `{k}`: {v}")
        lines.append("")
    md = REPORTS / f"wo_list_funnels_{slate}.md"
    md.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {md}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
