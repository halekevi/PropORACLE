#!/usr/bin/env python3
"""Build the CFB master graded tape — keep every row; flag quality at selection.

Nothing is discarded. Selection-time filters use the ``flag_*`` columns.

Sources
-------
1. Ledger ``current_legs()`` CFB rows (graded ingest).
2. Missing graded CFB dates ingested from ``PropORACLE_main_cp`` /
   local ``ui_runner/templates/graded_props_*.json`` when present.
3. **Step8 + actuals fallback** for slates that have a CFB step8 board and
   ``actuals_cfb_*.csv`` but no (or empty) CFB graded file — e.g. 9/19,
   10/24. Rows are graded against actuals and tagged
   ``source=step8_actuals_fallback``.
4. **Neighbor-date re-attach** for ledger VOID/NO_ACTUAL /
   NOT_ON_GAME_ROSTER legs: CFB boards are often slate-dated Thu/Fri while
   ``actuals_cfb_*.csv`` lands on the game day (+0..+3). Also composes
   Pass+Rush / Rush+Rec from component yards.

Outputs use the ``cfb_master_tape_ledger*`` prefix so they do not overwrite
the own-L5 tape CSV (``cfb_master_tape_own_l5.csv``).

**Quote only ``selection_clean`` (and gate cuts on that mask).** The raw
``all decided`` rates for Pass Attempts / Longest* include zero-fill
artifacts — do not cite them.

  py -3.14 scripts/build_cfb_master_tape.py
"""
from __future__ import annotations

import json
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from difflib import get_close_matches
from pathlib import Path

import pandas as pd

_REPO = Path(__file__).resolve().parents[1]
_MAIN = Path(r"H:\PropORACLE_main_cp")
sys.path[:0] = [str(_REPO), str(_REPO / "scripts")]

from proporacle.data.leg_ledger import (  # noqa: E402
    current_legs,
    ingest_graded_file,
)
from utils.cfb_playoff_metadata import cfb_abbr_lookup_keys  # noqa: E402
from utils.fantasy_prop_filter import is_fantasy_prop_label  # noqa: E402
from utils.prop_norm import canon_prop  # noqa: E402

# Distinct from own-L5 tape filenames in main_cp.
OUT_PARQUET = _REPO / "data" / "reports" / "cfb_master_tape_ledger.parquet"
OUT_CSV_GZ = _REPO / "data" / "reports" / "cfb_master_tape_ledger.csv.gz"
OUT_CSV = _REPO / "data" / "reports" / "cfb_master_tape_ledger.csv"
OUT_SUMMARY = _REPO / "data" / "reports" / "cfb_master_tape_ledger_summary.json"
OUT_NPM_SAMPLE = _REPO / "data" / "reports" / "cfb_master_no_player_match_sample.json"

# Slate date → actuals file may land up to 3 days later (Thu board / Sat tip).
_ACTUALS_WINDOW = (-1, 3)

_PROP_TO_ACTUALS: dict[str, tuple[str, ...]] = {
    "pass_yds": ("passing_yards",),
    "rush_yds": ("rushing_yards",),
    "rec_yds": ("receiving_yards",),
    "receptions": ("receptions",),
    "pass_td": ("passing_tds",),
    "rush_td": ("rushing_tds",),
    "rec_td": ("receiving_tds",),
    # Prefer anytime_td — matches PP player-TD actuals more often than
    # the rushing/receiving-only player_touchdowns column.
    "player_td": ("anytime_td", "player_touchdowns"),
    "anytime_td": ("anytime_td", "player_touchdowns"),
    "pass_att": ("pass_attempts",),
    "rush_att": ("rushing_attempts",),
    "pass_comp": ("completions",),
    "completions": ("completions",),
    "int": ("interceptions",),
    "kick_pts": ("kicking_points",),
    "fg_made": ("fg_made",),
    "pat_made": ("pat_made",),
    "longest_rec": ("longest_reception",),
    "longest_rush": ("longest_rush",),
    "longest_comp": ("longest_completion",),
    "pass_rush_yds": ("pass_rush_yds",),
    "rush_rec_yds": ("rush_rec_yds",),
    "fantasy": ("fantasy_score",),
    "fantasy_score": ("fantasy_score",),
}

# CFB ticket cover floors (yards / counts). Used for gate_cover_ok.
_COVER_FLOOR: dict[str, float] = {
    "pass_yds": 15.0,
    "rush_yds": 8.0,
    "rec_yds": 8.0,
    "receptions": 0.8,
    "pass_td": 0.5,
    "rush_td": 0.5,
    "rec_td": 0.5,
    "player_td": 0.5,
    "anytime_td": 0.5,
    "pass_rush_yds": 15.0,
    "rush_rec_yds": 8.0,
    "kick_pts": 1.0,
}

_MULTI_STAT = frozenset({"pass_rush_yds", "rush_rec_yds", "pass+rush_yds", "rush+rec_yds"})
_VOID_NO_PLAYER = frozenset(
    {"NOT_ON_GAME_ROSTER", "DNP", "PLAYER_NOT_FOUND", "NO_PLAYER", "NAME_MISMATCH"}
)


def _s(v: object) -> str:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ""
    return str(v).strip()


def _norm_player(name: object) -> str:
    s = _s(name).casefold()
    s = re.sub(r"[^a-z0-9\s]", "", s)
    return re.sub(r"\s+", " ", s).strip()


def _fold_prop(raw: object) -> str:
    return re.sub(r"[^a-z0-9]+", "", _s(raw).lower())


def _norm_pick(raw: object) -> str:
    p = _s(raw).lower()
    if "goblin" in p:
        return "Goblin"
    if "demon" in p:
        return "Demon"
    if "standard" in p or not p:
        return "Standard"
    return _s(raw).title() or "Standard"


def _norm_side(raw: object) -> str:
    s = _s(raw).upper()
    if s in {"OVER", "UNDER"}:
        return s
    if "under" in s.lower():
        return "UNDER"
    return "OVER"


def _actuals_keys_for_prop(prop_raw: object, prop_canon: object) -> tuple[str, ...]:
    canon = _s(prop_canon).lower() or canon_prop("CFB", _s(prop_raw))
    if canon in _PROP_TO_ACTUALS:
        return _PROP_TO_ACTUALS[canon]
    fold = _fold_prop(prop_raw)
    for key, keys in _PROP_TO_ACTUALS.items():
        if _fold_prop(key) == fold or fold.endswith(_fold_prop(key)):
            return keys
    return (fold,) if fold else ()


def _is_two_player_combo(prop: object) -> bool:
    return bool(re.search(r"\(combos?\)\s*$", _s(prop), re.I))


def _is_same_player_multi(prop: object, prop_canon: object) -> bool:
    if _is_two_player_combo(prop):
        return False
    raw = _s(prop)
    canon = _s(prop_canon).lower()
    if canon in _MULTI_STAT or canon.replace("+", "_") in _MULTI_STAT:
        return True
    return bool(re.search(r"pass\s*\+\s*rush|rush\s*\+\s*rec|pass\+rush|rush\+rec", raw, re.I))


def _book(pick: object, side: object) -> str:
    p = _norm_pick(pick)
    s = _norm_side(side)
    return f"{p} {s}"


def _find_actuals(date: str) -> Path | None:
    name = f"actuals_cfb_{date}.csv"
    for root in (_REPO / "outputs" / date, _MAIN / "outputs" / date):
        p = root / name
        if p.is_file() and p.stat().st_size > 0:
            return p
    q = _REPO / "data" / "quarantine" / "cfb_actuals_copied" / name
    if q.is_file() and q.stat().st_size > 0:
        return q
    return None


def _load_actuals_night(date: str) -> dict:
    path = _find_actuals(date)
    empty = {
        "path": str(path) if path else "",
        "props_present": set(),
        "players": set(),
        "player_props": set(),
        "values": {},  # (player_norm, prop_key) -> float
        "df": None,
        "n_rows": 0,
    }
    if path is None:
        return empty
    try:
        df = pd.read_csv(path)
    except Exception:
        return empty
    if df.empty:
        return empty
    prop_col = next((c for c in df.columns if "prop" in c.lower()), None)
    player_col = next((c for c in df.columns if c.lower() in {"player", "player_name"}), None)
    val_col = next((c for c in df.columns if c.lower() in {"actual", "value", "actual_value"}), None)
    if not prop_col or not player_col:
        return empty
    props = set(df[prop_col].astype(str).str.strip().str.lower())
    players = {_norm_player(p) for p in df[player_col].tolist()}
    player_props: set[tuple[str, str]] = set()
    values: dict[tuple[str, str], float] = {}
    for _, r in df.iterrows():
        pn = _norm_player(r[player_col])
        pk = str(r[prop_col]).strip().lower()
        player_props.add((pn, pk))
        if val_col is not None:
            try:
                values[(pn, pk)] = float(r[val_col])
            except (TypeError, ValueError):
                pass
    return {
        "path": str(path),
        "props_present": props,
        "players": players,
        "player_props": player_props,
        "values": values,
        "df": df,
        "n_rows": len(df),
    }


def _parse_ymd(date: str):
    try:
        return datetime.strptime(str(date)[:10], "%Y-%m-%d").date()
    except Exception:
        return None


def _window_dates(slate: str) -> list[str]:
    d0 = _parse_ymd(slate)
    if d0 is None:
        return [str(slate)[:10]]
    lo, hi = _ACTUALS_WINDOW
    return [(d0 + timedelta(days=i)).isoformat() for i in range(lo, hi + 1)]


def _build_actuals_index() -> dict:
    """Cross-date index for neighbor re-attach.

    Returns dict with:
      values: (player_norm, prop_key) -> list[(date, actual, team)]
      players_by_date: date -> set(player_norm)
      props_by_date: date -> set(prop_key)
    """
    values: dict[tuple[str, str], list[tuple[str, float, str]]] = defaultdict(list)
    players_by_date: dict[str, set[str]] = defaultdict(set)
    props_by_date: dict[str, set[str]] = defaultdict(set)
    files = list(_MAIN.glob("outputs/*/actuals_cfb_*.csv")) + list(
        _REPO.glob("outputs/*/actuals_cfb_*.csv")
    )
    seen: set[tuple[str, str]] = set()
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
        prop_col = next((c for c in df.columns if "prop" in c.lower()), None)
        player_col = next((c for c in df.columns if c.lower() in {"player", "player_name"}), None)
        val_col = next(
            (c for c in df.columns if c.lower() in {"actual", "value", "actual_value"}), None
        )
        team_col = next((c for c in df.columns if c.lower() == "team"), None)
        if not prop_col or not player_col or val_col is None:
            continue
        date = path.parent.name
        for _, r in df.iterrows():
            pn = _norm_player(r[player_col])
            if not pn:
                continue
            pk = str(r[prop_col]).strip().lower()
            try:
                val = float(r[val_col])
            except (TypeError, ValueError):
                continue
            team = ""
            if team_col is not None and not pd.isna(r[team_col]):
                team = str(r[team_col]).strip()
            values[(pn, pk)].append((date, val, team))
            players_by_date[date].add(pn)
            props_by_date[date].add(pk)
    return {
        "values": values,
        "players_by_date": players_by_date,
        "props_by_date": props_by_date,
        "n_files": len(seen),
        "n_keys": len(values),
    }


def _team_codes_match(board_team: str, actuals_team: str) -> bool:
    """Team equality via CFB alias set (BSU↔BOIS, etc.). Empty = no match."""
    b_keys = cfb_abbr_lookup_keys(board_team)
    a_keys = cfb_abbr_lookup_keys(actuals_team)
    if not b_keys or not a_keys:
        return False
    return bool(b_keys & a_keys)


def _pick_indexed_actual(
    index: dict,
    player_norm: str,
    prop_keys: tuple[str, ...],
    slate: str,
    team: str = "",
) -> tuple[float, str, str] | None:
    """Return (actual, actuals_date, mode) or None. mode is same_date|neighbor.

    When the board carries a team, only team-matched actuals rows are used
    (avoids Jeremiah Smith LA Tech vs Ohio State style collisions).
    """
    slate_d = _parse_ymd(slate)
    if slate_d is None or not player_norm or not prop_keys:
        return None
    values = index["values"]
    board_team = _s(team)
    cands: list[tuple[int, int, str, float, str]] = []
    for pk in prop_keys:
        for date, val, t in values.get((player_norm, pk.lower()), []):
            d = _parse_ymd(date)
            if d is None:
                continue
            delta = (d - slate_d).days
            lo, hi = _ACTUALS_WINDOW
            if delta < lo or delta > hi:
                continue
            if board_team and not _team_codes_match(board_team, t):
                continue
            cands.append((abs(delta), delta, date, float(val), pk.lower()))
    if not cands and board_team:
        # No team-scoped hit — do not fall back to another school's row.
        return None
    if not cands:
        return None
    cands.sort()
    _score, delta, date, val, _pk = cands[0]
    mode = "same_date" if delta == 0 else "neighbor"
    return val, date, mode


def _compose_multi_actual(
    index: dict, player_norm: str, prop_canon: str, prop_raw: str, slate: str, team: str = ""
) -> tuple[float, str, str] | None:
    """Pass+Rush / Rush+Rec from component yard columns."""
    canon = _s(prop_canon).lower() or canon_prop("CFB", _s(prop_raw)).lower()
    raw = _s(prop_raw).lower()
    if "pass" in raw and "rush" in raw and "rec" not in raw.replace("rush", ""):
        comps = ("passing_yards", "rushing_yards")
        label = "compose_pass_rush"
    elif ("rush" in raw and "rec" in raw) or canon in {"rush_rec_yds", "rush+rec_yds"}:
        comps = ("rushing_yards", "receiving_yards")
        label = "compose_rush_rec"
    elif canon in {"pass_rush_yds", "pass+rush_yds"}:
        comps = ("passing_yards", "rushing_yards")
        label = "compose_pass_rush"
    else:
        return None
    total = 0.0
    dates: list[str] = []
    for ck in comps:
        hit = _pick_indexed_actual(index, player_norm, (ck,), slate, team)
        if hit is None:
            return None
        total += float(hit[0])
        dates.append(hit[1])
    # Prefer the later component date as attach stamp
    attach_date = max(dates)
    return total, attach_date, label


def _zero_fill_candidate(
    index: dict, player_norm: str, prop_keys: tuple[str, ...], slate: str, team: str = ""
) -> tuple[float, str, str] | None:
    """Player on a window night + prop carried, and no name+prop row anywhere → 0.

    If a (player, prop) row exists for *any* team in the window, do not invent 0 —
    that usually means the team-scoped join missed (abbr mismatch), not a true blank.
    """
    if not player_norm or not prop_keys:
        return None
    values = index["values"]
    players_by_date = index["players_by_date"]
    props_by_date = index["props_by_date"]
    window = set(_window_dates(slate))
    # Refuse zero-fill when the stat exists under this name on any team in-window.
    for pk in prop_keys:
        for date, _val, _t in values.get((player_norm, pk.lower()), []):
            if date in window:
                return None
    for d in _window_dates(slate):
        if player_norm not in players_by_date.get(d, set()):
            continue
        carried = props_by_date.get(d, set())
        if any(pk.lower() in carried for pk in prop_keys):
            return 0.0, d, "zero_fill"
    return None


_MAPPED_ACTUAL_KEYS = frozenset(k for keys in _PROP_TO_ACTUALS.values() for k in keys)


def _reattach_voids_from_actuals(df: pd.DataFrame, index: dict) -> pd.DataFrame:
    """Re-grade voids and overwrite ledger actuals that disagree with team-scoped CSV."""
    out = df.reset_index(drop=True).copy()
    n = len(out)
    attach_mode = [""] * n
    attach_date = [""] * n
    reattached = 0
    by_mode: Counter = Counter()

    for pos in range(n):
        r = out.iloc[pos]
        res = _s(r.get("result")).upper()
        void = _s(r.get("void_reason")).upper()
        is_void = res == "VOID" or "NO_ACTUAL" in void or any(
            v in void for v in _VOID_NO_PLAYER
        )
        av_raw = r.get("actual_value")
        try:
            av = float(av_raw)
            has_av = True
        except (TypeError, ValueError):
            av = None
            has_av = False
        if has_av and isinstance(av_raw, float) and pd.isna(av_raw):
            has_av = False
            av = None

        pn = _norm_player(r.get("player")) or _s(r.get("player_fold"))
        prop = _s(r.get("prop"))
        canon = _s(r.get("prop_canon")) or canon_prop("CFB", prop)
        keys = _actuals_keys_for_prop(prop, canon)
        slate = str(r.get("slate_date") or r.get("slate_date_et") or "")[:10]
        team = _s(r.get("team"))
        side = _norm_side(r.get("direction"))
        try:
            line = float(r.get("line"))
        except (TypeError, ValueError):
            continue

        hit = _pick_indexed_actual(index, pn, keys, slate, team)
        if hit is None:
            hit = _compose_multi_actual(index, pn, canon, prop, slate, team)

        # Zero-fill only for true voids — never overwrite a real ledger actual with 0.
        if hit is None and is_void and keys and any(
            k.lower() in _MAPPED_ACTUAL_KEYS for k in keys
        ):
            hit = _zero_fill_candidate(index, pn, keys, slate, team)
        if hit is None:
            continue

        actual, adate, mode = hit
        disagree = has_av and abs(float(actual) - float(av)) > 0.01
        missing = not has_av
        if not (is_void or missing or disagree):
            continue
        if disagree and mode == "zero_fill":
            continue

        if disagree and not is_void:
            mode = f"ledger_override_{mode}"

        grade = _grade_value(side, line, float(actual))
        out.at[pos, "actual_value"] = float(actual)
        out.at[pos, "result"] = grade
        out.at[pos, "hit"] = 1 if grade == "HIT" else (0 if grade == "MISS" else None)
        out.at[pos, "void_reason"] = ""
        attach_mode[pos] = mode
        attach_date[pos] = adate
        reattached += 1
        by_mode[mode] += 1

    out["actual_reattach_mode"] = attach_mode
    out["actual_reattach_date"] = attach_date
    print(f"[reattach] fixed={reattached} by_mode={dict(by_mode)}")
    return out


def _iter_step8_files() -> list[tuple[str, Path]]:
    out: list[tuple[str, Path]] = []
    for root in (_REPO, _MAIN):
        outputs = root / "outputs"
        if not outputs.is_dir():
            continue
        for day in outputs.iterdir():
            if not day.is_dir() or not re.match(r"\d{4}-\d{2}-\d{2}$", day.name):
                continue
            cfb = day / "cfb"
            if not cfb.is_dir():
                continue
            # Prefer parquet ALL, then dated xlsx, then generic
            cands = (
                list(cfb.glob("step8_cfb_direction_clean_*_ALL.parquet"))
                + list(cfb.glob("step8_cfb_direction_clean_ALL.parquet"))
                + list(cfb.glob(f"step8_cfb_direction_clean_{day.name}.xlsx"))
                + list(cfb.glob("step8_cfb_direction_clean.xlsx"))
            )
            if cands:
                out.append((day.name, cands[0]))
    # Prefer this checkout over main_cp when both exist for a date
    by_date: dict[str, Path] = {}
    for date, path in out:
        if date not in by_date or _REPO.name in str(path):
            by_date[date] = path
    return sorted(by_date.items())


def _read_step8(path: Path) -> pd.DataFrame:
    if path.suffix.lower() == ".parquet":
        df = pd.read_parquet(path)
    else:
        df = pd.read_excel(path)
    # Drop META / tier-only sheets already handled if multi-sheet — read_excel default first
    colmap = {c: c for c in df.columns}

    def col(*names):
        for n in names:
            for c in df.columns:
                if str(c).strip().lower() == n.lower():
                    return c
        return None

    player = col("Player", "player")
    prop = col("Prop", "prop", "prop_type")
    pick = col("Pick Type", "pick_type")
    line = col("Line", "line")
    direction = col("Direction", "direction", "over_under")
    l5o = col("L5 Over", "l5_over")
    l5u = col("L5 Under", "l5_under")
    edge = col("Edge", "edge")
    deft = col("Def Tier", "def_tier", "opp_def_tier")
    team = col("Team", "team")
    opp = col("Opp", "opp", "opp_team")
    if not player or not prop or line is None:
        return pd.DataFrame()
    out = pd.DataFrame(
        {
            "player": df[player].map(_s),
            "prop": df[prop].map(_s),
            "pick_type": df[pick].map(_norm_pick) if pick else "Standard",
            "line": pd.to_numeric(df[line], errors="coerce"),
            "direction": df[direction].map(_norm_side) if direction else "OVER",
            "l5_over": pd.to_numeric(df[l5o], errors="coerce") if l5o else pd.NA,
            "l5_under": pd.to_numeric(df[l5u], errors="coerce") if l5u else pd.NA,
            "edge": pd.to_numeric(df[edge], errors="coerce") if edge else pd.NA,
            "def_tier": df[deft].map(_s) if deft else "",
            "team": df[team].map(_s) if team else "",
            "opp_team": df[opp].map(_s) if opp else "",
        }
    )
    out = out[out["player"].astype(bool) & out["prop"].astype(bool)]
    out["player_fold"] = out["player"].map(_norm_player)
    out["prop_canon"] = out["prop"].map(lambda p: canon_prop("CFB", p))
    out["join_key"] = (
        out["player_fold"]
        + "|"
        + out["prop_canon"].astype(str)
        + "|"
        + out["line"].map(lambda x: f"{float(x):.1f}" if pd.notna(x) else "")
        + "|"
        + out["direction"].astype(str)
        + "|"
        + out["pick_type"].astype(str).str.lower()
    )
    # Soft key without pick (blank-prop recovery)
    out["soft_key"] = (
        out["player_fold"]
        + "|"
        + out["line"].map(lambda x: f"{float(x):.1f}" if pd.notna(x) else "")
        + "|"
        + out["direction"].astype(str)
    )
    return out.reset_index(drop=True)


def _load_all_step8() -> dict[str, pd.DataFrame]:
    tables: dict[str, pd.DataFrame] = {}
    for date, path in _iter_step8_files():
        try:
            df = _read_step8(path)
        except Exception as exc:
            print(f"[step8] skip {path}: {exc}")
            continue
        if df.empty:
            continue
        df["slate_date"] = date
        df["step8_path"] = str(path)
        tables[date] = df
        print(f"[step8] {date} n={len(df)} from {path.name}")
    return tables


def _grade_value(side: str, line: float, actual: float) -> str:
    if side == "UNDER":
        if actual < line:
            return "HIT"
        if actual > line:
            return "MISS"
        return "PUSH"
    if actual > line:
        return "HIT"
    if actual < line:
        return "MISS"
    return "PUSH"


def _fallback_rows_for_date(date: str, step8: pd.DataFrame, night: dict) -> list[dict]:
    """Grade step8 board against actuals when graded CFB is missing."""
    rows: list[dict] = []
    values = night.get("values") or {}
    players = night.get("players") or set()
    props_present = night.get("props_present") or set()
    for _, r in step8.iterrows():
        prop = _s(r["prop"])
        if is_fantasy_prop_label(prop):
            continue
        pick = _norm_pick(r["pick_type"])
        if pick == "Demon":
            continue
        side = _norm_side(r["direction"])
        line = r["line"]
        if pd.isna(line):
            continue
        canon = _s(r["prop_canon"]) or canon_prop("CFB", prop)
        keys = _actuals_keys_for_prop(prop, canon)
        pn = _s(r["player_fold"]) or _norm_player(r["player"])
        actual = None
        for k in keys:
            if (pn, k.lower()) in values:
                actual = values[(pn, k.lower())]
                break
        void = ""
        if actual is None:
            if not players or pn not in players:
                result, void = "VOID", "NOT_ON_GAME_ROSTER"
            elif keys and props_present and not any(k.lower() in props_present for k in keys):
                result, void = "VOID", "NO_ACTUAL"  # stat absent from file
            else:
                result, void = "VOID", "NO_ACTUAL"
            hit = None
        else:
            result = _grade_value(side, float(line), float(actual))
            hit = 1 if result == "HIT" else (0 if result == "MISS" else None)
        leg_id = f"fallback|{date}|{pn}|{canon}|{line}|{side}|{pick}"
        rows.append(
            {
                "leg_id": leg_id,
                "leg_id_version": 1,
                "slate_date_et": date,
                "sport": "CFB",
                "player_fold": pn,
                "prop_canon": canon,
                "line_norm": float(line),
                "direction_norm": side,
                "pick_norm": pick.lower(),
                "slate_date": date,
                "league": "CFB",
                "player": _s(r["player"]),
                "team": _s(r.get("team")),
                "opp_team": _s(r.get("opp_team")),
                "prop": prop,
                "line": float(line),
                "direction": side,
                "pick_type": pick,
                "pp_projection_id": "",
                "result": result,
                "hit": hit,
                "actual_value": actual,
                "void_reason": void,
                "on_ticket": False,
                "on_shadow_ticket": False,
                "ticket_id": None,
                "source": "step8_actuals_fallback",
                "source_filename": Path(_s(r.get("step8_path"))).name,
                "source_sha256": "",
                "ingested_at": "",
                "source_path": _s(r.get("step8_path")),
                "face_status": "fallback",
                "face_verified": True,
                "stat_attach_reason": "",
                "stat_attach_status": "ok",
                "stat_attach_ok": True,
                "l5_over": r.get("l5_over"),
                "l5_under": r.get("l5_under"),
                "edge": r.get("edge"),
                "def_tier": r.get("def_tier"),
            }
        )
    return rows


def _ingest_missing_graded(have_dates: set[str]) -> list[str]:
    """Ingest graded JSON that contain CFB and are missing from the ledger dates."""
    added: list[str] = []
    for root in (_REPO, _MAIN):
        folder = root / "ui_runner" / "templates"
        if not folder.is_dir():
            continue
        for path in sorted(folder.glob("graded_props_*.json")):
            date = path.stem.replace("graded_props_", "")[:10]
            if date in have_dates:
                continue
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                continue
            props = payload.get("props") or []
            n_cfb = sum(1 for r in props if str(r.get("sport") or "").upper() == "CFB")
            if n_cfb <= 0:
                continue
            # root=None → default data/ledger (do NOT pass repo root — that
            # writes parts under <repo>/legs and current_legs never sees them).
            out = ingest_graded_file(path, root=None)
            print(
                f"[ingest] {path.name} cfb_in_file={n_cfb} "
                f"legs={out.get('legs')} skipped={out.get('skipped')}"
            )
            if not out.get("skipped"):
                added.append(date)
                have_dates.add(date)
    return added


def _stamp_dupe_mask(df: pd.DataFrame) -> pd.Series:
    out = pd.Series(False, index=df.index)
    if df.empty:
        return out
    work = df.copy()
    work["_date"] = pd.to_datetime(work["slate_date"].astype(str).str[:10], errors="coerce")
    work["_line"] = pd.to_numeric(work["line"], errors="coerce")
    work["_pick"] = work["pick_type"].astype(str).str.lower()
    work["_side"] = work["direction"].astype(str).str.upper()
    work["_pf"] = work["player_fold"].astype(str)
    work["_pc"] = work["prop_canon"].astype(str)
    work = work.sort_values(["_pf", "_pc", "_pick", "_side", "_date", "leg_id"])
    groups: dict[tuple, list] = defaultdict(list)
    for idx, r in work.iterrows():
        groups[(r["_pf"], r["_pc"], r["_pick"], r["_side"])].append(
            (idx, r["_date"], r["_line"])
        )
    for rows in groups.values():
        kept_date = kept_line = None
        for i, (idx, dt, line) in enumerate(rows):
            if i == 0 or pd.isna(dt) or kept_date is None:
                kept_date, kept_line = dt, line
                continue
            same = (
                abs((dt - kept_date).days) <= 1
                and pd.notna(line)
                and pd.notna(kept_line)
                and abs(float(line) - float(kept_line)) <= 1.0
            )
            if same:
                out.loc[idx] = True
            else:
                kept_date, kept_line = dt, line
    return out


def _attach_gates_from_step8(df: pd.DataFrame, step8_by_date: dict[str, pd.DataFrame]) -> pd.DataFrame:
    out = df.copy()
    # Ensure gate cols exist
    for c in ("l5_over", "l5_under", "edge", "def_tier"):
        if c not in out.columns:
            out[c] = pd.NA if c != "def_tier" else ""

    for date, s8 in step8_by_date.items():
        mask = out["slate_date"].astype(str).str[:10].eq(date)
        if not mask.any():
            continue
        by_join = s8.drop_duplicates("join_key", keep="last").set_index("join_key")
        by_soft = (
            s8.sort_values("prop")
            .drop_duplicates("soft_key", keep="last")
            .set_index("soft_key")
        )
        idxs = out.index[mask]
        for idx in idxs:
            r = out.loc[idx]
            pf = _norm_player(r.get("player")) or _s(r.get("player_fold"))
            pc = _s(r.get("prop_canon")) or canon_prop("CFB", _s(r.get("prop")))
            try:
                line_s = f"{float(r.get('line')):.1f}"
            except (TypeError, ValueError):
                line_s = ""
            side = _norm_side(r.get("direction"))
            pick = _norm_pick(r.get("pick_type")).lower()
            jk = f"{pf}|{pc}|{line_s}|{side}|{pick}"
            sk = f"{pf}|{line_s}|{side}"
            hit = by_join.loc[jk] if jk in by_join.index else None
            if hit is None and sk in by_soft.index:
                hit = by_soft.loc[sk]
            if hit is None:
                continue
            if isinstance(hit, pd.DataFrame):
                hit = hit.iloc[0]
            # Recover blank prop
            if _s(r.get("prop")) in {"", "—", "-", "nan", "None"} and _s(hit.get("prop")):
                out.at[idx, "prop"] = _s(hit.get("prop"))
                out.at[idx, "prop_canon"] = _s(hit.get("prop_canon")) or canon_prop(
                    "CFB", _s(hit.get("prop"))
                )
                out.at[idx, "prop_recovered_from_step8"] = True
            for col in ("l5_over", "l5_under", "edge", "def_tier"):
                val = hit.get(col)
                cur = out.at[idx, col] if col in out.columns else pd.NA
                if col == "def_tier":
                    if not _s(cur) and _s(val):
                        out.at[idx, col] = _s(val)
                elif pd.isna(cur) and pd.notna(val):
                    out.at[idx, col] = val
    if "prop_recovered_from_step8" not in out.columns:
        out["prop_recovered_from_step8"] = False
    else:
        out["prop_recovered_from_step8"] = out["prop_recovered_from_step8"].fillna(False)

    # Gate booleans
    side = out["direction"].map(_norm_side)
    l5o = pd.to_numeric(out["l5_over"], errors="coerce")
    l5u = pd.to_numeric(out["l5_under"], errors="coerce")
    l5_hits = l5o.where(side.eq("OVER"), l5u)
    out["gate_l5_eq5"] = l5_hits >= 5
    edge = pd.to_numeric(out["edge"], errors="coerce")
    floors = out["prop_canon"].map(lambda c: _COVER_FLOOR.get(_s(c).lower()))
    # Signed edge: OVER wants edge >= floor; UNDER wants edge >= floor as well
    # when Edge is already directional (step8 signed gap).
    out["gate_cover_ok"] = edge.notna() & floors.notna() & (edge >= floors)
    # Pass Yards Goblin OVER skips D
    skip_d = (
        out["prop_canon"].astype(str).str.lower().eq("pass_yds")
        & out["pick_type"].map(_norm_pick).eq("Goblin")
        & side.eq("OVER")
    )
    deft = out["def_tier"].astype(str)
    d_over = deft.str.contains("Weak|Below", case=False, na=False)
    d_under = deft.str.contains("Elite|Above", case=False, na=False)
    d_pass = (side.eq("OVER") & d_over) | (side.eq("UNDER") & d_under)
    out["gate_d_pass"] = skip_d | d_pass
    out["gate_d_skip"] = skip_d
    out["gate_stack_ok"] = out["gate_l5_eq5"] & out["gate_cover_ok"] & out["gate_d_pass"]
    return out


def _apply_quality_flags(df: pd.DataFrame, nights: dict[str, dict]) -> pd.DataFrame:
    out = df.copy()
    actuals_stat_absent = []
    no_player_match = []
    zero_fill = []
    for _, r in out.iterrows():
        date = str(r.get("slate_date") or "")[:10]
        night = nights.get(date) or {}
        props_present = night.get("props_present") or set()
        players = night.get("players") or set()
        player_props = night.get("player_props") or set()
        keys = _actuals_keys_for_prop(r.get("prop"), r.get("prop_canon"))
        keys_l = tuple(k.lower() for k in keys)
        void = _s(r.get("void_reason")).upper()
        pn = _norm_player(r.get("player")) or _s(r.get("player_fold")).casefold()

        if keys_l and props_present:
            absent = not any(k in props_present for k in keys_l)
        elif keys_l and night.get("path") and not props_present:
            absent = True
        elif keys_l and not night.get("path"):
            absent = True
        else:
            absent = False
        actuals_stat_absent.append(bool(absent))

        reattach = _s(r.get("actual_reattach_mode"))
        in_file = bool(pn) and pn in players
        void_np = any(v in void for v in _VOID_NO_PLAYER)
        # Neighbor re-attach already proved the player+stat exists on a window night.
        if reattach and reattach != "zero_fill":
            no_player_match.append(False)
        else:
            no_player_match.append(
                bool(void_np or (night.get("path") and pn and not in_file and not reattach))
            )

        if reattach == "zero_fill":
            zf = True
        elif reattach:
            zf = False
        elif in_file and keys_l and props_present and any(k in props_present for k in keys_l):
            has_row = any((pn, k) in player_props for k in keys_l)
            zf = not has_row
        elif in_file and void == "NO_ACTUAL":
            zf = True
        else:
            zf = False
        zero_fill.append(bool(zf))

    out["flag_actuals_stat_absent"] = actuals_stat_absent
    out["flag_no_player_match"] = no_player_match
    out["flag_zero_fill"] = zero_fill
    out["flag_stamp_dupe"] = _stamp_dupe_mask(out)
    out["flag_two_player_combo"] = out["prop"].map(_is_two_player_combo)
    out["flag_same_player_multi_stat"] = [
        _is_same_player_multi(p, c) for p, c in zip(out["prop"], out["prop_canon"])
    ]
    out["flag_fantasy"] = out["prop"].map(is_fantasy_prop_label) | out["prop_canon"].map(
        is_fantasy_prop_label
    )
    attach_ok = out["stat_attach_ok"] if "stat_attach_ok" in out.columns else True
    out["flag_stat_attach_invalid"] = ~pd.Series(attach_ok, index=out.index).astype(bool)
    face_ok = out["face_verified"] if "face_verified" in out.columns else True
    out["flag_face_unverified"] = ~pd.Series(face_ok, index=out.index).astype(bool)
    out["flag_blank_prop"] = out["prop"].astype(str).str.strip().isin(
        {"", "—", "-", "nan", "None"}
    )
    out["selection_clean"] = ~(
        out["flag_actuals_stat_absent"]
        | out["flag_no_player_match"]
        | out["flag_zero_fill"]
        | out["flag_stamp_dupe"]
        | out["flag_two_player_combo"]
        | out["flag_fantasy"]
        | out["flag_stat_attach_invalid"]
        | out["flag_blank_prop"]
    )
    out["actuals_path"] = out["slate_date"].astype(str).str[:10].map(
        lambda d: (nights.get(d) or {}).get("path") or ""
    )
    out["actuals_n_rows"] = out["slate_date"].astype(str).str[:10].map(
        lambda d: int((nights.get(d) or {}).get("n_rows") or 0)
    )
    out["book"] = [_book(p, s) for p, s in zip(out["pick_type"], out["direction"])]
    return out


def _sample_no_player_match(df: pd.DataFrame, nights: dict[str, dict], n: int = 40) -> dict:
    """Hand-check sample: fuzzy name match vs real absence from actuals file."""
    sub = df[df["flag_no_player_match"]].copy()
    if sub.empty:
        return {"n_flagged": 0, "sampled": []}
    # Stratify a bit by date
    sample = sub.sample(n=min(n, len(sub)), random_state=42)
    rows = []
    for _, r in sample.iterrows():
        date = str(r["slate_date"])[:10]
        night = nights.get(date) or {}
        players = sorted(night.get("players") or [])
        pn = _norm_player(r.get("player")) or _s(r.get("player_fold"))
        close = get_close_matches(pn, players, n=3, cutoff=0.72) if players else []
        rows.append(
            {
                "slate_date": date,
                "player": _s(r.get("player")),
                "player_fold": pn,
                "prop": _s(r.get("prop")),
                "void_reason": _s(r.get("void_reason")),
                "actuals_n_players": len(players),
                "fuzzy_matches": close,
                "likely": (
                    "name_mismatch"
                    if close
                    else ("dnp_or_absent" if players else "no_actuals_file")
                ),
            }
        )
    likely = Counter(x["likely"] for x in rows)
    return {
        "n_flagged": int(len(sub)),
        "n_sampled": len(rows),
        "likely_counts": dict(likely),
        "note": (
            "fuzzy cutoff 0.72 on normalized names vs that night's actuals players. "
            "name_mismatch = close match exists; dnp_or_absent = no close name in file."
        ),
        "sampled": rows,
    }


def _pack(hits: list[int]) -> dict:
    n = len(hits)
    h = int(sum(hits))
    return {"h": h, "n": n, "rate": round(h / n, 4) if n else None}


def summarize(df: pd.DataFrame) -> dict:
    flag_cols = [c for c in df.columns if c.startswith("flag_")]
    flag_counts = {c: int(df[c].sum()) for c in flag_cols}
    flag_counts["selection_clean"] = int(df["selection_clean"].sum())
    flag_counts["prop_recovered_from_step8"] = int(
        df["prop_recovered_from_step8"].sum()
    ) if "prop_recovered_from_step8" in df.columns else 0
    flag_counts["source_step8_fallback"] = int(
        (df["source"].astype(str) == "step8_actuals_fallback").sum()
    )

    decided = df[df["result"].isin(["HIT", "MISS"])].copy()
    decided["hit_i"] = (decided["result"] == "HIT").astype(int)

    def cell_table(mask: pd.Series) -> dict:
        sub = decided.loc[mask.reindex(decided.index).fillna(False).astype(bool)]
        out: dict[str, dict] = {}
        for (prop, book), g in sub.groupby(["prop", "book"], dropna=False):
            out[f"{prop} | {book}"] = _pack(g["hit_i"].tolist())
        return dict(sorted(out.items(), key=lambda kv: (-(kv[1]["n"] or 0), kv[0])))

    clean = decided["selection_clean"].reindex(decided.index).fillna(False).astype(bool)
    clean_l5 = clean & decided["gate_l5_eq5"].reindex(decided.index).fillna(False).astype(bool)
    clean_stack = clean & decided["gate_stack_ok"].reindex(decided.index).fillna(False).astype(
        bool
    )

    return {
        "track": "cfb_master_tape",
        "n_rows": int(len(df)),
        "n_decided": int(len(decided)),
        "slate_dates": sorted(df["slate_date"].astype(str).str[:10].unique()),
        "flag_counts": flag_counts,
        "quote_policy": (
            "Cite ungated_selection_clean and gate cuts on that mask only. "
            "Do NOT cite all-decided for Pass Attempts / Longest* — those rates "
            "are zero-fill artifacts when the actuals file lacks the stat."
        ),
        "ungated_selection_clean": cell_table(clean),
        "l5eq5_selection_clean": cell_table(clean_l5),
        "gate_stack_selection_clean": cell_table(clean_stack),
        # Kept for debugging only — explicitly not for citation.
        "debug_all_decided_DO_NOT_CITE": cell_table(
            pd.Series(True, index=decided.index)
        ),
    }


def build() -> pd.DataFrame:
    # 1) Ingest any graded files with CFB that ledger dates miss
    legs0 = current_legs()
    have = set(
        legs0.loc[legs0["sport"].astype(str).str.upper().eq("CFB"), "slate_date"]
        .astype(str)
        .str[:10]
        .unique()
    )
    added = _ingest_missing_graded(have)
    if added:
        print(f"[ingest] refreshed ledger for {added}")

    legs = current_legs()
    cfb = legs[legs["sport"].astype(str).str.upper().eq("CFB")].copy()
    print(f"[ledger] CFB rows={len(cfb)} dates={sorted(cfb.slate_date.astype(str).str[:10].unique())}")

    # 2) Step8 tables
    step8_by_date = _load_all_step8()

    # 3) Fallback for step8 dates with actuals but no ledger CFB
    ledger_dates = set(cfb["slate_date"].astype(str).str[:10])
    fallback_frames: list[pd.DataFrame] = []
    for date, s8 in step8_by_date.items():
        if date in ledger_dates:
            continue
        night = _load_actuals_night(date)
        if not night.get("path") or int(night.get("n_rows") or 0) <= 0:
            print(f"[fallback] skip {date}: no usable actuals")
            continue
        rows = _fallback_rows_for_date(date, s8, night)
        print(
            f"[fallback] {date} step8={len(s8)} graded_rows={len(rows)} "
            f"actuals={night['n_rows']}"
        )
        if rows:
            fallback_frames.append(pd.DataFrame(rows))

    if fallback_frames:
        cfb = pd.concat([cfb] + fallback_frames, ignore_index=True, sort=False)

    # 4) Cross-date actuals index + per-slate nights for flags
    print("[actuals] building cross-date index…")
    actuals_index = _build_actuals_index()
    print(
        f"[actuals] files={actuals_index['n_files']} "
        f"keys={actuals_index['n_keys']}"
    )
    cfb = _reattach_voids_from_actuals(cfb, actuals_index)

    dates = sorted(cfb["slate_date"].astype(str).str[:10].unique())
    nights = {d: _load_actuals_night(d) for d in dates}

    # 5) Attach gates + recover blank props
    cfb = _attach_gates_from_step8(cfb, step8_by_date)

    # 6) Quality flags (after re-attach so recovered legs are not void-flagged)
    cfb = _apply_quality_flags(cfb, nights)

    # 7) no_player_match sample
    sample = _sample_no_player_match(cfb, nights)
    OUT_NPM_SAMPLE.write_text(json.dumps(sample, indent=2), encoding="utf-8")
    print(
        f"[npm-sample] flagged={sample['n_flagged']} "
        f"likely={sample.get('likely_counts')}"
    )
    return cfb


def _coerce_for_parquet(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for c in out.columns:
        if c in {"leg_id_version", "on_ticket", "on_shadow_ticket", "hit"}:
            out[c] = pd.to_numeric(out[c], errors="coerce")
        elif out[c].dtype == object:
            # Mixed None/str/bool → string for stable parquet
            if c.startswith("flag_") or c in {
                "selection_clean",
                "gate_l5_eq5",
                "gate_cover_ok",
                "gate_d_pass",
                "gate_d_skip",
                "gate_stack_ok",
                "prop_recovered_from_step8",
                "face_verified",
                "stat_attach_ok",
            }:
                out[c] = out[c].astype("boolean")
            elif c in {"line", "line_norm", "actual_value", "l5_over", "l5_under", "edge"}:
                out[c] = pd.to_numeric(out[c], errors="coerce")
            else:
                out[c] = out[c].map(
                    lambda v: None
                    if v is None or (isinstance(v, float) and pd.isna(v))
                    else str(v)
                )
    return out


def main() -> int:
    df = build()
    df = _coerce_for_parquet(df)
    OUT_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(OUT_PARQUET, index=False)
    df.to_csv(OUT_CSV_GZ, index=False, compression="gzip")
    df.to_csv(OUT_CSV, index=False)
    summary = summarize(df)
    # Reattach counts for the summary JSON
    if "actual_reattach_mode" in df.columns:
        modes = df["actual_reattach_mode"].fillna("").astype(str)
        summary["reattach_counts"] = {
            m: int((modes == m).sum()) for m in sorted(modes.unique()) if m
        }
        summary["n_reattached"] = int((modes != "").sum())
    OUT_SUMMARY.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(f"rows={len(df):,} decided={summary['n_decided']:,}")
    if summary.get("n_reattached"):
        print(f"reattached={summary['n_reattached']:,} {summary.get('reattach_counts')}")
    print("flag_counts:")
    for k, v in summary["flag_counts"].items():
        print(f"  {k:36} {v:6,}")
    print(f"wrote {OUT_PARQUET}")
    print(f"wrote {OUT_CSV_GZ}")
    print(f"wrote {OUT_CSV}")
    print(f"wrote {OUT_SUMMARY}")
    print(f"wrote {OUT_NPM_SAMPLE}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

