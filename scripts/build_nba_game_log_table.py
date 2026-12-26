#!/usr/bin/env python3
"""Build NBA player-game log table for Standard gate search (Step 2, NBA-first).

Source: data/cache/proporacle_ref.db ``nba`` (ESPN via build_boxscore_ref).
One row per player per game.

Phase rules:
  PRESEASON  — season_window contains pre, OR game_date <= 2025-10-20,
               OR 2026-10-03..2026-10-16
  PLAYIN     — 2026-04-14..2026-04-17 (Apr mm-dd 14–17 heuristic)
  PLAYOFF    — Apr 18–Jun 30 (or season_window playoff, after play-in split)
  REGULAR    — otherwise

Exclusions:
  All-Star World / Stars / Stripes mini-games (event IDs 401838140–401838143)
  and exhibition squad team names
  Blank player names (listed to data/reports/nba_gamelog_blank_players_dropped.csv)

Starter flag: prior same-phase L10 *played* mean minutes >= 28
  (ESPN ``starter`` is ~8% filled — unused for gates).
  minutes_tier uses board bands (<=20 LOW / <=30 MEDIUM / >30 HIGH) on that avg.

L5 / L10 (WO 2026-10-31): last 5 / 10 *played* games across REGULAR +
  PLAYIN + PLAYOFF (newest first) — matches PrizePicks card window.
  PRESEASON stays out of the window. Phase column kept; not used to drop
  L5/L10 games. DNP (listed, 0 minutes) excluded. Blank until 5 / 10
  played card-window games exist. dnp_last10 counts 0-minute appearances
  among the prior 10 listed card-window rows.

  py -3.14 scripts/build_nba_game_log_table.py
  py -3.14 scripts/build_nba_game_log_table.py --checks-only
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
REF_DB = REPO / "data" / "cache" / "proporacle_ref.db"
GAME_LINES = REPO / "data" / "cache" / "game_lines.db"
OUT_DIR = REPO / "data" / "game_logs"
OUT_PARQUET = OUT_DIR / "nba_player_games.parquet"
OUT_CSV = OUT_DIR / "nba_player_games.csv"
OUT_META = OUT_DIR / "nba_player_games_meta.json"
RAW_STAMP = OUT_DIR / "nba_raw_pull_stamp.json"
REPORTS = REPO / "data" / "reports"
BLANK_LIST = REPORTS / "nba_gamelog_blank_players_dropped.csv"
MISSING_LIST = REPORTS / "nba_gamelog_missing_graded_rebounds.json"
CHECKS_PATH = OUT_DIR / "nba_gamelog_checks.json"
GRADED_VERIFY = REPORTS / "nba_gamelog_graded_verify.json"

# World / Stars / Stripes mini-games 2026-02-15 — not real NBA games.
_ALLSTAR_EVENT_IDS = frozenset(
    {"401838140", "401838141", "401838142", "401838143"}
)

_ALLSTAR_TEAMS = frozenset(
    {
        "STARS",
        "STRIPES",
        "WORLD",
        "USA",
        "RISING",
        "TEAM DURANT",
        "TEAM LEBRON",
        "TEAM GIANNIS",
        "EAST",
        "WEST",
    }
)

# Everything on or before this date is PRESEASON (2025 board).
_PRESEASON_THROUGH = "2025-10-20"
_PRESEASON_2026 = ("2026-10-03", "2026-10-16")
_PLAYIN_MMDD = ("04-14", "04-17")

ROLE_STARTER_MIN_AVG = 28.0  # prior same-phase played L10 mean minutes
_ROLE_ROTATION_FLOOR = 16.0  # board-aligned rotation band under starter cutoff

STAT_COLS = ("pts", "reb", "ast", "stl", "blk", "tov", "fg3m", "minutes")


def norm_player(s: object) -> str:
    s = str(s or "").strip().lower()
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = s.replace(".", "")
    for suf in (" jr", " sr", " iii", " ii", " iv"):
        if s.endswith(suf):
            s = s[: -len(suf)]
    s = re.sub(r"[^a-z0-9 ]", "", s)
    # Drop name particles so PP "Tristan Silva" matches ESPN "Tristan da Silva".
    parts = [p for p in s.split() if p not in {"da", "de", "del", "la", "le", "van", "von"}]
    return " ".join(parts)


def _load_nba() -> pd.DataFrame:
    if not REF_DB.is_file():
        raise SystemExit(f"missing {REF_DB}")
    con = sqlite3.connect(str(REF_DB))
    df = pd.read_sql_query("SELECT * FROM nba", con)
    con.close()
    return df


def _is_allstar_row(row: pd.Series) -> bool:
    eid = str(row.get("event_id") or "").strip()
    if eid in _ALLSTAR_EVENT_IDS:
        return True
    for col in ("team", "home_team", "away_team"):
        v = str(row.get(col) or "").strip().upper()
        if v in _ALLSTAR_TEAMS:
            return True
    league = str(row.get("league") or "").strip().lower()
    if "all" in league and "star" in league:
        return True
    return False


def _phase(season_window: object, game_date: object) -> str:
    s = str(season_window or "").strip().lower()
    gd = str(game_date or "")[:10]
    if len(gd) == 10:
        if gd <= _PRESEASON_THROUGH:
            return "PRESEASON"
        if _PRESEASON_2026[0] <= gd <= _PRESEASON_2026[1]:
            return "PRESEASON"
    if "pre" in s:
        return "PRESEASON"
    if len(gd) == 10:
        mmdd = gd[5:]
        if _PLAYIN_MMDD[0] <= mmdd <= _PLAYIN_MMDD[1]:
            return "PLAYIN"
        if "04-18" <= mmdd <= "06-30":
            return "PLAYOFF"
    if "playoff" in s:
        if len(gd) == 10:
            mmdd = gd[5:]
            if _PLAYIN_MMDD[0] <= mmdd <= _PLAYIN_MMDD[1]:
                return "PLAYIN"
        return "PLAYOFF"
    return "REGULAR"


def _minutes_tier(mpg: float | None) -> str:
    """Board minutes bands: <=20 LOW / <=30 MEDIUM / >30 HIGH."""
    if mpg is None or mpg != mpg:
        return "UNKNOWN"
    if mpg <= 20:
        return "LOW"
    if mpg <= 30:
        return "MEDIUM"
    return "HIGH"


def _role_from_mpg(mpg: float | None) -> str:
    """starter (>=28) / rotation (16–<28) / bench (<16) — aligned with board tiers."""
    if mpg is None or mpg != mpg:
        return ""
    if mpg >= ROLE_STARTER_MIN_AVG:
        return "starter"
    if mpg >= _ROLE_ROTATION_FLOOR:
        return "rotation"
    return "bench"


def _attach_spread_total(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["spread"] = pd.NA
    out["game_total"] = pd.NA
    if not GAME_LINES.is_file():
        return out
    con = sqlite3.connect(str(GAME_LINES))
    try:
        gl = pd.read_sql_query(
            "SELECT game_date, home_team, away_team, spread, total FROM game_lines WHERE sport='NBA'",
            con,
        )
    finally:
        con.close()
    if gl.empty:
        return out
    index: dict[tuple[str, str], tuple[float | None, float | None]] = {}
    for r in gl.itertuples(index=False):
        gd = str(r.game_date)[:10]
        ht = str(r.home_team or "").upper()
        at = str(r.away_team or "").upper()
        try:
            sp = float(r.spread) if r.spread is not None else None
        except (TypeError, ValueError):
            sp = None
        try:
            tot = float(r.total) if r.total is not None else None
        except (TypeError, ValueError):
            tot = None
        index[(gd, ht)] = (sp, tot)
        index[(gd, at)] = (-sp if sp is not None else None, tot)

    spreads = []
    totals = []
    for _, r in out.iterrows():
        gd = str(r.get("game_date") or "")[:10]
        team = str(r.get("team") or "").upper()
        hit = index.get((gd, team))
        if not hit:
            spreads.append(None)
            totals.append(None)
        else:
            spreads.append(hit[0])
            totals.append(hit[1])
    out["spread"] = spreads
    out["game_total"] = totals
    return out


def _add_rest_b2b(df: pd.DataFrame) -> pd.DataFrame:
    """Rest/B2B from prior real games only (same player, earlier calendar date)."""
    out = df.copy()
    out["game_date"] = out["game_date"].astype(str).str[:10]
    out = out.sort_values(["player_key", "game_date", "event_id"])
    prev = out.groupby("player_key")["game_date"].shift(1)
    g = pd.to_datetime(out["game_date"], errors="coerce")
    p = pd.to_datetime(prev, errors="coerce")
    gap = (g - p).dt.days
    out["rest_days"] = gap - 1
    out["back_to_back"] = gap.eq(1).astype("Int64")
    out.loc[prev.isna(), "rest_days"] = pd.NA
    out.loc[prev.isna(), "back_to_back"] = pd.NA
    return out


def _is_dnp(minutes: object) -> bool:
    m = pd.to_numeric(minutes, errors="coerce")
    if pd.isna(m):
        return False
    return float(m) <= 0.0


_CARD_PHASES = frozenset({"REGULAR", "PLAYIN", "PLAYOFF"})


def _add_l5_l10_starter(df: pd.DataFrame) -> pd.DataFrame:
    """Card-window L5/L10 (RS+playin+playoff) + same-phase starter + dnp_last10.

    L5/L10: no lookahead; DNP excluded; PRESEASON excluded from the window
    (PrizePicks card = RS + playoffs). Phase column is kept for display /
    starter only — it does not drop games from L5/L10.
    starter_flag / role still use prior *same-phase* played L10 minutes.
    """
    out = df.sort_values(["player_key", "game_date", "event_id"]).reset_index(drop=True)
    out["is_dnp"] = out["minutes"].map(_is_dnp)
    out["in_card_window"] = out["phase"].astype(str).isin(_CARD_PHASES)

    n = len(out)
    l5_n: list[object] = [pd.NA] * n
    l10_n: list[object] = [pd.NA] * n
    dnp10: list[object] = [pd.NA] * n
    starter: list[object] = [pd.NA] * n
    role = [""] * n
    min_tier = ["UNKNOWN"] * n
    min_l10: list[object] = [pd.NA] * n
    stat_bufs: dict[str, dict[str, list[object]]] = {
        c: {"l5": [pd.NA] * n, "l10": [pd.NA] * n} for c in STAT_COLS
    }

    # --- Card-window L5/L10 (cross-phase RS+playoff) ---
    for _, g in out.groupby("player_key", sort=False):
        positions = g.index.to_list()
        dates = g["game_date"].tolist()
        dnps = [bool(x) for x in g["is_dnp"].tolist()]
        in_card = [bool(x) for x in g["in_card_window"].tolist()]
        stats = {
            c: pd.to_numeric(g[c], errors="coerce").tolist()
            if c in g.columns
            else [float("nan")] * len(positions)
            for c in STAT_COLS
        }
        for i, pos in enumerate(positions):
            if not in_card[i]:
                # Preseason (and any non-card) rows: leave L5/L10 blank.
                continue
            prior_card = [
                j
                for j in range(i)
                if in_card[j] and dates[j] < dates[i]
            ]
            last_listed = prior_card[-10:]
            dnp10[pos] = int(sum(1 for j in last_listed if dnps[j]))
            played = [j for j in prior_card if not dnps[j]]
            l5_n[pos] = int(min(len(played), 5))
            l10_n[pos] = int(min(len(played), 10))
            if len(played) >= 5:
                w5 = played[-5:]
                for c in STAT_COLS:
                    vals = [float(stats[c][j]) for j in w5 if stats[c][j] == stats[c][j]]
                    stat_bufs[c]["l5"][pos] = (
                        sum(vals) / len(vals) if vals else pd.NA
                    )
            if len(played) >= 10:
                w10 = played[-10:]
                for c in STAT_COLS:
                    vals = [
                        float(stats[c][j]) for j in w10 if stats[c][j] == stats[c][j]
                    ]
                    avg = sum(vals) / len(vals) if vals else float("nan")
                    stat_bufs[c]["l10"][pos] = avg if avg == avg else pd.NA

    # --- Same-phase starter / minutes tier (unchanged gate) ---
    out2 = out.sort_values(["player_key", "phase", "game_date", "event_id"])
    for _, g in out2.groupby(["player_key", "phase"], sort=False):
        positions = g.index.to_list()
        dates = g["game_date"].tolist()
        mins = pd.to_numeric(g["minutes"], errors="coerce").tolist()
        dnps = [bool(x) for x in g["is_dnp"].tolist()]
        for i, pos in enumerate(positions):
            prior_i = [j for j in range(i) if dates[j] < dates[i]]
            played = [j for j in prior_i if not dnps[j]]
            if len(played) < 10:
                continue
            w10 = played[-10:]
            mvals = [float(mins[j]) for j in w10 if mins[j] == mins[j]]
            if not mvals:
                continue
            mavg = sum(mvals) / len(mvals)
            min_l10[pos] = mavg
            starter[pos] = 1 if mavg >= ROLE_STARTER_MIN_AVG else 0
            role[pos] = _role_from_mpg(mavg)
            min_tier[pos] = _minutes_tier(mavg)

    out["l5_n"] = l5_n
    out["l10_n"] = l10_n
    out["dnp_last10"] = dnp10
    out["starter_flag"] = pd.array(starter, dtype="Int64")
    out["role_tier"] = role
    out["minutes_tier"] = min_tier
    out["minutes_l10_avg"] = min_l10
    for c in STAT_COLS:
        if c == "minutes":
            out["l5_minutes"] = stat_bufs[c]["l5"]
            out["l10_minutes"] = stat_bufs[c]["l10"]
        else:
            out[f"l5_{c}"] = stat_bufs[c]["l5"]
            out[f"l10_{c}"] = stat_bufs[c]["l10"]
    return out


def build() -> pd.DataFrame:
    raw = _load_nba()
    stamp = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source_db": str(REF_DB),
        "provider": "ESPN via build_boxscore_ref.py",
        "n_raw": int(len(raw)),
        "date_min": str(raw["game_date"].min()) if len(raw) else None,
        "date_max": str(raw["game_date"].max()) if len(raw) else None,
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    REPORTS.mkdir(parents=True, exist_ok=True)
    RAW_STAMP.write_text(json.dumps(stamp, indent=2) + "\n", encoding="utf-8")

    df = raw.copy()
    allstar_mask = df.apply(_is_allstar_row, axis=1)
    n_allstar = int(allstar_mask.sum())
    n_allstar_by_id = int(
        df["event_id"].astype(str).isin(_ALLSTAR_EVENT_IDS).sum()
    )
    df = df.loc[~allstar_mask].copy()

    blank = (
        df["player"].isna()
        | (df["player"].astype(str).str.strip() == "")
        | (df["player"].astype(str).str.lower().isin({"nan", "none", "null"}))
    )
    n_blank = int(blank.sum())
    blank_rows = df.loc[blank].copy()
    if n_blank:
        blank_rows = blank_rows.assign(
            drop_reason="blank_player_name_zero_stats_row"
        )
        cols = [
            c
            for c in [
                "game_date",
                "event_id",
                "player",
                "team",
                "home_team",
                "away_team",
                "minutes",
                "pts",
                "reb",
                "ast",
                "drop_reason",
            ]
            if c in blank_rows.columns or c == "drop_reason"
        ]
        blank_rows[cols].to_csv(BLANK_LIST, index=False)
    df = df.loc[~blank].copy()

    df["phase"] = [
        _phase(sw, gd)
        for sw, gd in zip(
            df.get("season_window", pd.Series([""] * len(df))),
            df.get("game_date", pd.Series([""] * len(df))),
            strict=False,
        )
    ]
    df["player_key"] = df["player"].map(norm_player)
    df["home_away"] = [
        "HOME"
        if str(r.team).upper() == str(r.home_team).upper()
        else "AWAY"
        if str(r.team).upper() == str(r.away_team).upper()
        else ""
        for r in df.itertuples(index=False)
    ]
    df["opponent"] = [
        str(r.away_team)
        if str(r.team).upper() == str(r.home_team).upper()
        else str(r.home_team)
        if str(r.team).upper() == str(r.away_team).upper()
        else ""
        for r in df.itertuples(index=False)
    ]
    df = _attach_spread_total(df)
    df = _add_rest_b2b(df)
    df = _add_l5_l10_starter(df)

    # ESPN starter kept for audit only.
    df["starter_flag_espn"] = pd.to_numeric(df.get("starter"), errors="coerce")
    df["starter_flag_usable"] = False

    before = len(df)
    df = df.drop_duplicates(subset=["event_id", "player", "team"], keep="last")
    meta = {
        **stamp,
        "n_rows": int(len(df)),
        "n_deduped_from": int(before),
        "n_dropped_allstar": n_allstar,
        "n_dropped_allstar_by_event_id": n_allstar_by_id,
        "allstar_event_ids": sorted(_ALLSTAR_EVENT_IDS),
        "n_dropped_blank_player": n_blank,
        "blank_players_list": str(BLANK_LIST),
        "n_players": int(df["player"].nunique()),
        "n_games": int(df["event_id"].nunique()),
        "phase_counts": {str(k): int(v) for k, v in df["phase"].value_counts().items()},
        "minutes_non_null_pct": float(
            pd.to_numeric(df["minutes"], errors="coerce").notna().mean()
        ),
        "spread_non_null_pct": float(
            pd.to_numeric(df["spread"], errors="coerce").notna().mean()
        ),
        "starter_espn_fill_pct": float(
            pd.to_numeric(df["starter_flag_espn"], errors="coerce").notna().mean()
        ),
        "starter_flag_rule": (
            f"starter_flag=1 when mean minutes over last 10 prior same-phase "
            f"played games (minutes>0) >= {ROLE_STARTER_MIN_AVG}; else 0; "
            f"blank until 10 same-phase played games exist. "
            f"ESPN starter unused (fill ~7.8%)."
        ),
        "starter_minutes_cutoff": ROLE_STARTER_MIN_AVG,
        "role_tier_rule": (
            f"starter>={ROLE_STARTER_MIN_AVG}; "
            f"rotation [{_ROLE_ROTATION_FLOOR},{ROLE_STARTER_MIN_AVG}); "
            f"bench <{_ROLE_ROTATION_FLOOR}. minutes_tier uses board bands "
            f"(<=20 LOW / <=30 MEDIUM / >30 HIGH) on the same L10 avg."
        ),
        "l5_l10_rule": (
            "Card window: REGULAR+PLAYIN+PLAYOFF played games only (newest first), "
            "matching PrizePicks L5/L10. PRESEASON excluded. Phase is a column "
            "only — not used to drop L5/L10 games. DNP (minutes==0) excluded. "
            "Blank until 5 / 10 card-window played games exist. No lookahead."
        ),
        "dnp_rule": (
            "Listed rows with minutes==0 are excluded from L5/L10 windows and "
            "counted in dnp_last10 (among prior 10 listed card-window rows)."
        ),
        "preseason_rule": (
            f"game_date <= {_PRESEASON_THROUGH} OR "
            f"{_PRESEASON_2026[0]}..{_PRESEASON_2026[1]} OR season_window pre → PRESEASON"
        ),
        "playin_rule": "2026-04-14..2026-04-17 (mm-dd 04-14..04-17) → PLAYIN; PLAYOFF from 04-18",
        "spread_total_gates": "deferred until fill improves (currently ~22%)",
        "output_parquet": str(OUT_PARQUET),
    }
    df.to_parquet(OUT_PARQUET, index=False)
    df.to_csv(OUT_CSV, index=False)
    OUT_META.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(meta, indent=2))
    return df


def rest_b2b_lookahead_test(df: pd.DataFrame) -> dict:
    d = df.sort_values(["player_key", "game_date", "event_id"]).copy()
    d["game_date"] = d["game_date"].astype(str).str[:10]
    prev = d.groupby("player_key")["game_date"].shift(1)
    g = pd.to_datetime(d["game_date"], errors="coerce")
    p = pd.to_datetime(prev, errors="coerce")
    expect_rest = (g - p).dt.days - 1
    got = pd.to_numeric(d["rest_days"], errors="coerce")
    mask = prev.notna() & got.notna()
    bad = mask & (got != expect_rest)
    same_day = mask & ((g - p).dt.days == 0)
    return {
        "ok": int(bad.sum()) == 0,
        "n_checked": int(mask.sum()),
        "n_mismatch": int(bad.sum()),
        "n_same_day_pairs": int(same_day.sum()),
        "rule": "rest_days = (game_date - prior_game_date).days - 1; prior strictly earlier",
    }


def l5_l10_lookahead_test(df: pd.DataFrame) -> dict:
    """Recompute L5/L10 on ALL rows with l5 filled; fail on any leak or mismatch."""
    d = df.sort_values(["player_key", "phase", "game_date", "event_id"]).copy()
    d["game_date"] = d["game_date"].astype(str).str[:10]
    if "player_key" not in d.columns:
        d["player_key"] = d["player"].map(norm_player)
    if "is_dnp" not in d.columns:
        d["is_dnp"] = d["minutes"].map(_is_dnp)
    n_checked = 0
    n_bad = 0
    n_value_mismatch = 0
    has_l5 = pd.to_numeric(d.get("l5_reb"), errors="coerce").notna()
    sample = d.loc[has_l5]
    if "in_card_window" not in d.columns:
        d = d.copy()
        d["in_card_window"] = d["phase"].astype(str).isin(_CARD_PHASES)
    by = {k: g for k, g in d.groupby("player_key", sort=False)}
    for r in sample.itertuples(index=False):
        g = by.get(r.player_key)
        if g is None:
            continue
        card = g[g["in_card_window"].astype(bool)] if "in_card_window" in g.columns else g
        prior = card[
            (card["game_date"] < r.game_date) & (~card["is_dnp"].astype(bool))
        ].sort_values(["game_date", "event_id"])
        n_checked += 1
        if len(prior) < 5:
            if pd.notna(getattr(r, "l5_reb", None)):
                n_bad += 1
            continue
        w5 = prior.tail(5)
        if (w5["game_date"] >= r.game_date).any():
            n_bad += 1
            continue
        mean_reb = float(pd.to_numeric(w5["reb"], errors="coerce").mean())
        got = float(r.l5_reb)
        if abs(mean_reb - got) > 1e-6:
            n_value_mismatch += 1
        if pd.notna(getattr(r, "l10_reb", None)):
            if len(prior) < 10:
                n_bad += 1
            else:
                w10 = prior.tail(10)
                if (w10["game_date"] >= r.game_date).any():
                    n_bad += 1
    return {
        "ok": n_bad == 0 and n_value_mismatch == 0,
        "n_checked": n_checked,
        "n_rows_with_l5": int(has_l5.sum()),
        "n_lookahead_or_thin_fail": n_bad,
        "n_value_mismatch": n_value_mismatch,
        "rule": (
            "ALL rows with l5_reb: L5/L10 use only card-window "
            "(REGULAR+PLAYIN+PLAYOFF) played games with game_date < row date"
        ),
    }


def audit_missing_rebounds(df: pd.DataFrame) -> dict:
    """Explain graded rebound nights absent from the table (window).

    Reports both Standard-only and all-pick-type unique player-nights. The WO's
    ~6.6% (128/1930) matches the all-pick exact-name miss rate on this window.
    """
    templates = REPO / "ui_runner" / "templates"
    log = df.copy()
    log["game_date"] = log["game_date"].astype(str).str[:10]
    log["player_key"] = log["player"].map(norm_player)
    log_keys = set(zip(log["player_key"], log["game_date"]))
    exact_keys = set(zip(log["player"].astype(str).str.strip(), log["game_date"]))
    dates = set(log["game_date"])
    players_key = set(log["player_key"])

    rows_std = []
    rows_all = []
    for f in sorted(templates.glob("graded_props_*.json")):
        m = re.search(r"graded_props_(\d{4}-\d{2}-\d{2})", f.name)
        file_date = m.group(1) if m else ""
        d = json.loads(f.read_text(encoding="utf-8"))
        for r in d.get("props") or []:
            if str(r.get("sport") or "").upper() != "NBA":
                continue
            prop = str(r.get("prop") or "").strip().lower()
            if prop not in {"rebounds", "reb"}:
                continue
            player = str(r.get("player") or "").strip()
            if not player or "+" in player:
                continue
            result = str(r.get("result") or "").strip().upper()
            if result not in {"HIT", "MISS"}:
                continue
            st = str(r.get("start_time") or "")[:10]
            gd = st if re.match(r"\d{4}-\d{2}-\d{2}", st) else file_date
            if not ("2026-03-24" <= gd <= "2026-10-20"):
                continue
            av = r.get("actual_value")
            try:
                av = float(av) if av is not None and str(av).strip() != "" else None
            except (TypeError, ValueError):
                av = None
            pick = str(r.get("pick_type") or "").strip().lower()
            rec = {
                "player": player,
                "player_key": norm_player(player),
                "game_date": gd,
                "actual": av,
                "pick_type": pick,
            }
            rows_all.append(rec)
            if pick == "standard":
                rows_std.append(rec)
    faces = pd.DataFrame(rows_std).drop_duplicates(
        ["player_key", "game_date"], keep="last"
    ) if rows_std else pd.DataFrame()
    faces_exact = (
        pd.DataFrame(rows_std).drop_duplicates(["player", "game_date"], keep="last")
        if rows_std
        else pd.DataFrame()
    )
    faces_all_exact = (
        pd.DataFrame(rows_all).drop_duplicates(["player", "game_date"], keep="last")
        if rows_all
        else pd.DataFrame()
    )
    faces_all_key = (
        pd.DataFrame(rows_all).drop_duplicates(["player_key", "game_date"], keep="last")
        if rows_all
        else pd.DataFrame()
    )

    def classify(player: str, pk: str, gd: str, actual: float | None) -> dict:
        if (pk, gd) in log_keys:
            return {"why": "present_via_player_key", "note": ""}
        # date shift ±1 with matching actual
        for delta, adj in [(-1, "prior_day"), (1, "next_day")]:
            y, m, dd = int(gd[:4]), int(gd[5:7]), int(gd[8:10])
            try:
                from datetime import date, timedelta

                adj_d = (date(y, m, dd) + timedelta(days=delta)).isoformat()
            except ValueError:
                continue
            hit = log[(log["player_key"] == pk) & (log["game_date"] == adj_d)]
            if hit.empty:
                continue
            reb = float(hit.iloc[0]["reb"]) if pd.notna(hit.iloc[0]["reb"]) else None
            if actual is not None and reb is not None and abs(reb - actual) < 1e-6:
                return {
                    "why": "graded_date_shift",
                    "note": f"row on {adj_d} ({adj}) matches actual {actual}",
                }
            return {
                "why": "graded_date_shift_actual_mismatch",
                "note": f"row on {adj_d} reb={reb} actual={actual}",
            }
        if pk not in players_key:
            return {"why": "player_missing", "note": "player_key never in log"}
        if gd not in dates:
            return {
                "why": "game_date_missing",
                "note": "no ESPN events that calendar date (scoreboard empty)",
            }
        # player exists, date exists, no row
        return {
            "why": "player_ok_date_ok_no_row",
            "note": "DNP/inactive/scratched — no box row that night",
        }

    missing_exact = []
    for r in faces_exact.itertuples(index=False):
        if (r.player, r.game_date) in exact_keys:
            continue
        # exact name miss — refine with key / shift
        cls = classify(r.player, norm_player(r.player), r.game_date, r.actual)
        if cls["why"] == "present_via_player_key":
            why = "name_key_mismatch"
            note = "in log under Jr./accent-normalized player_key"
        else:
            why = cls["why"]
            note = cls["note"]
        missing_exact.append(
            {
                "player": r.player,
                "game_date": r.game_date,
                "actual": r.actual,
                "why": why,
                "note": note,
            }
        )

    missing_key = []
    for r in faces.itertuples(index=False):
        if (r.player_key, r.game_date) in log_keys:
            continue
        cls = classify(r.player, r.player_key, r.game_date, r.actual)
        if cls["why"] == "present_via_player_key":
            continue
        missing_key.append(
            {
                "player": r.player,
                "player_key": r.player_key,
                "game_date": r.game_date,
                "actual": r.actual,
                "why": cls["why"],
                "note": cls["note"],
            }
        )

    missing_all_exact = []
    for r in faces_all_exact.itertuples(index=False):
        if (r.player, r.game_date) in exact_keys:
            continue
        cls = classify(r.player, norm_player(r.player), r.game_date, r.actual)
        if cls["why"] == "present_via_player_key":
            why, note = "name_key_mismatch", "in log under Jr./accent/particle-normalized player_key"
        else:
            why, note = cls["why"], cls["note"]
        missing_all_exact.append(
            {
                "player": r.player,
                "game_date": r.game_date,
                "actual": r.actual,
                "why": why,
                "note": note,
            }
        )

    missing_all_key = []
    for r in faces_all_key.itertuples(index=False):
        if (r.player_key, r.game_date) in log_keys:
            continue
        cls = classify(r.player, r.player_key, r.game_date, r.actual)
        if cls["why"] == "present_via_player_key":
            continue
        missing_all_key.append(
            {
                "player": r.player,
                "player_key": r.player_key,
                "game_date": r.game_date,
                "actual": r.actual,
                "why": cls["why"],
                "note": cls["note"],
            }
        )

    from collections import Counter

    n_all = int(len(faces_all_exact))
    report = {
        "window": "2026-03-24..2026-10-20",
        "wo_note": (
            f"All-pick exact-name miss rate {len(missing_all_exact)}/{n_all} "
            f"({100.0 * len(missing_all_exact) / n_all:.1f}%) ≈ WO 128/1930 (6.6%). "
            "After player_key (Jr./accent/da) most resolve; residual is graded_date_shift "
            "on 2026-05-14→05-15 and rare true absences."
        ),
        "all_pick_reb_nights_exact_name": n_all,
        "all_pick_missing_exact_name_count": len(missing_all_exact),
        "all_pick_missing_exact_name_by_why": dict(
            Counter(m["why"] for m in missing_all_exact)
        ),
        "all_pick_missing_player_key_count": len(missing_all_key),
        "all_pick_missing_player_key_by_why": dict(
            Counter(m["why"] for m in missing_all_key)
        ),
        "graded_standard_reb_nights_exact_name": int(len(faces_exact)),
        "graded_standard_reb_nights_player_key": int(len(faces)),
        "missing_exact_name_count": len(missing_exact),
        "missing_exact_name_by_why": dict(Counter(m["why"] for m in missing_exact)),
        "missing_player_key_count": len(missing_key),
        "missing_player_key_by_why": dict(Counter(m["why"] for m in missing_key)),
        "pull_fix": (
            "ESPN scoreboard 2026-05-14 returns 0 events. Those nights match "
            "2026-05-15 box rows exactly (graded file date vs ESPN local date) — "
            "not a missing pull. Tristan Silva → Tristan da Silva via particle strip. "
            "Remaining exact-name misses are Jr./accent labels resolved by player_key. "
            "DNP/inactive nights (player_ok_date_ok_no_row) stay out of the box by design."
        ),
        "missing_exact_name_list": missing_exact,
        "missing_player_key_list": missing_key,
        "all_pick_missing_exact_name_list": missing_all_exact,
        "all_pick_missing_player_key_list": missing_all_key,
    }
    MISSING_LIST.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def verify_graded_actuals(df: pd.DataFrame) -> dict:
    """Exact-date Standard faces vs log (deduped player_key×date). No ±1 shift."""
    templates = REPO / "ui_runner" / "templates"
    log = df.copy()
    log["game_date"] = log["game_date"].astype(str).str[:10]
    log["player_key"] = log["player"].map(norm_player)
    index: dict[tuple[str, str], object] = {}
    for r in log.itertuples(index=False):
        index[(r.player_key, r.game_date)] = r

    prop_map = {
        "points": "pts",
        "pts": "pts",
        "rebounds": "reb",
        "reb": "reb",
        "assists": "ast",
        "ast": "ast",
    }
    out: dict[str, dict] = {}
    for prop_name, col in [("rebounds", "reb"), ("points", "pts"), ("assists", "ast")]:
        seen: set[tuple[str, str]] = set()
        matched = 0
        exact = 0
        mismatch = []
        for f in sorted(templates.glob("graded_props_*.json")):
            m = re.search(r"graded_props_(\d{4}-\d{2}-\d{2})", f.name)
            file_date = m.group(1) if m else ""
            d = json.loads(f.read_text(encoding="utf-8"))
            for r in d.get("props") or []:
                if str(r.get("sport") or "").upper() != "NBA":
                    continue
                if str(r.get("pick_type") or "").strip().lower() != "standard":
                    continue
                prop = str(r.get("prop") or "").strip().lower()
                if prop not in prop_map or prop_map[prop] != col:
                    continue
                player = str(r.get("player") or "").strip()
                if not player or "+" in player:
                    continue
                result = str(r.get("result") or "").strip().upper()
                if result not in {"HIT", "MISS"}:
                    continue
                st = str(r.get("start_time") or "")[:10]
                gd = st if re.match(r"\d{4}-\d{2}-\d{2}", st) else file_date
                av = r.get("actual_value")
                try:
                    av = float(av) if av is not None and str(av).strip() != "" else None
                except (TypeError, ValueError):
                    av = None
                if av is None:
                    continue
                pk = norm_player(player)
                key = (pk, gd)
                if key in seen:
                    continue
                seen.add(key)
                row = index.get(key)
                if row is None:
                    continue
                matched += 1
                got = getattr(row, col, None)
                try:
                    got_f = float(got) if got is not None and got == got else None
                except (TypeError, ValueError):
                    got_f = None
                if got_f is not None and abs(got_f - av) < 1e-6:
                    exact += 1
                elif len(mismatch) < 20:
                    mismatch.append(
                        {
                            "player": player,
                            "game_date": gd,
                            "actual": av,
                            "log": got_f,
                        }
                    )
        out[prop_name] = {
            "scope": "NBA Standard HIT/MISS, exact calendar date, deduped player_key×date",
            "matched_player_nights": matched,
            "exact_matches": exact,
            "mismatches": matched - exact,
            "ok": matched == exact and matched > 0,
            "sample_mismatches": mismatch,
        }
    GRADED_VERIFY.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    return out


def run_checks(df: pd.DataFrame | None = None) -> dict:
    if df is None:
        if not OUT_PARQUET.is_file():
            raise SystemExit("missing game log; build first")
        df = pd.read_parquet(OUT_PARQUET)
        if "player_key" not in df.columns:
            df = df.copy()
            df["player_key"] = df["player"].map(norm_player)
        if "is_dnp" not in df.columns:
            df = df.copy()
            df["is_dnp"] = df["minutes"].map(_is_dnp)
    rest = rest_b2b_lookahead_test(df)
    l5 = l5_l10_lookahead_test(df)
    missing = audit_missing_rebounds(df)
    graded = verify_graded_actuals(df)
    report = {
        "rest_b2b_lookahead": rest,
        "l5_l10_lookahead": l5,
        "missing_rebounds": {
            "wo_note": missing.get("wo_note"),
            "all_pick_nights": missing.get("all_pick_reb_nights_exact_name"),
            "all_pick_exact_name_missing": missing.get(
                "all_pick_missing_exact_name_count"
            ),
            "all_pick_exact_by_why": missing.get("all_pick_missing_exact_name_by_why"),
            "all_pick_player_key_missing": missing.get(
                "all_pick_missing_player_key_count"
            ),
            "all_pick_player_key_by_why": missing.get(
                "all_pick_missing_player_key_by_why"
            ),
            "standard_exact_name_missing": missing["missing_exact_name_count"],
            "standard_exact_by_why": missing["missing_exact_name_by_why"],
            "standard_player_key_missing": missing["missing_player_key_count"],
            "standard_player_key_by_why": missing["missing_player_key_by_why"],
            "pull_fix": missing["pull_fix"],
            "list_path": str(MISSING_LIST),
        },
        "graded_verify": graded,
        "phase_counts": {
            str(k): int(v) for k, v in df["phase"].value_counts().items()
        },
        "n_rows": int(len(df)),
    }
    CHECKS_PATH.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    return report


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--checks-only", action="store_true")
    ap.add_argument("--lookahead-test-only", action="store_true")
    args = ap.parse_args()
    if args.checks_only or args.lookahead_test_only:
        run_checks()
        return 0
    df = build()
    run_checks(df)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
