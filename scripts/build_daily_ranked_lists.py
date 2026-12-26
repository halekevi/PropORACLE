#!/usr/bin/env python3
"""Daily ranked Standard + Goblin lists (WO B–E + G2).

Standards first (rebuilt Model/Score + CFB g1..g10 L5/L10). Goblins separate.
No tickets until Claude reviews.
"""
from __future__ import annotations

import argparse
import json
import math
import re
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from utils.daily_ranked_scoring import (  # noqa: E402
    NbaStandardLogistic,
    cfb_consistency_score,
    cfb_vals_from_row,
    night_bootstrap_rates,
    prop_category,
    side_hits,
)

ET = ZoneInfo("America/New_York")
CARD = frozenset({"REGULAR", "PLAYIN", "PLAYOFF"})
NBA_LOG = REPO / "data" / "game_logs" / "nba_player_games.parquet"
GOBLIN_BREAKEVEN = 0.68

PROP_COL = {
    "points": "pts",
    "pts": "pts",
    "rebounds": "reb",
    "reb": "reb",
    "assists": "ast",
    "ast": "ast",
    "steals": "stl",
    "blocks": "blk",
    "blockedshots": "blk",
    "turnovers": "tov",
    "tov": "tov",
    "3ptmade": "fg3m",
    "3-ptmade": "fg3m",
    "threes": "fg3m",
    "3ptattempted": "fg3a",
    "3-ptattempted": "fg3a",
    "fgmade": "fgm",
    "fgattempted": "fga",
    "twopointersmade": "fg2m",
    "2ptmade": "fg2m",
    "twopointersattempted": "fg2a",
    "2ptattempted": "fg2a",
    "freethrowsmade": "ftm",
    "freethrowsattempted": "fta",
    "fta": "fta",
    "offensiverebounds": "oreb",
    "defensiverebounds": "dreb",
    "personalfouls": "pf",
    "pts+rebs+asts": "pra",
    "pts-rebs-asts": "pra",
    "pra": "pra",
    "pts+rebs": "pr",
    "pts+asts": "pa",
    "rebs+asts": "ra",
    "blks+stls": "bs",
    "fantasyscore": "fantasy_score",
}

MISSING_HIT_COUNTS_EXPLAIN = (
    "missing_hit_counts = board rows where line_hits_over_5 / under_5 / over_10 / under_10 "
    "are NaN (no attached L5/L10 on the step file). For CFB we now recompute from "
    "stat_g1..g10 instead; rows with no contiguous g-values are dropped as thin_no_stat_g "
    "(e.g. Atkinson ORST — all NaN). Previously those NaN board counts were counted here."
)


def _norm_prop(p: str) -> str:
    s = str(p or "").strip().lower().replace("(combo)", "").strip()
    s = re.sub(r"[\s_]+", "", s)
    return s.replace("–", "-").replace("—", "-")


def _norm_player(p: str) -> str:
    s = str(p or "").lower().strip()
    s = re.sub(r"[^a-z0-9\s]+", "", s)
    return re.sub(r"\s+", " ", s).strip()


def _is_excluded_prop(prop: str) -> bool:
    s = str(prop or "").lower()
    return ("longest" in s) or ("combo" in s) or (s.strip() in {"saves", "save"})


def _parse_tip(raw) -> datetime | None:
    if raw is None or (isinstance(raw, float) and math.isnan(raw)):
        return None
    if isinstance(raw, datetime):
        return raw.replace(tzinfo=ET) if raw.tzinfo is None else raw.astimezone(ET)
    s = str(raw).strip()
    if not s or s.lower() == "nan":
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt.replace(tzinfo=ET) if dt.tzinfo is None else dt.astimezone(ET)
    except Exception:
        return None


def _mode_of(vals: list[float]) -> float | None:
    if not vals:
        return None
    return float(Counter(round(v, 1) for v in vals).most_common(1)[0][0])


def game_key_of(team: str, opp: str, tip: datetime) -> str:
    a, b = sorted([str(team or "").upper(), str(opp or "").upper()])
    return f"{a}vs{b}|{tip.strftime('%Y-%m-%d %H:%M')}"


def matchup_from_def_tier(side: str, def_tier: str | None) -> str:
    t = str(def_tier or "").strip().lower()
    weak = t in {"weak", "below avg", "below", "below average"}
    elite = t in {"elite", "above avg", "above", "above average"}
    if side == "OVER":
        if weak:
            return "FOR"
        if elite:
            return "AGAINST"
        return "MIXED"
    if elite:
        return "FOR"
    if weak:
        return "AGAINST"
    return "MIXED"


def load_nba_log() -> pd.DataFrame:
    df = pd.read_parquet(NBA_LOG)
    df["game_date"] = df["game_date"].astype(str).str[:10]
    df["minutes"] = pd.to_numeric(df["minutes"], errors="coerce")
    df["played"] = df["minutes"].fillna(0) > 0
    df["player_key"] = (
        df["player_key"].map(_norm_player)
        if "player_key" in df.columns
        else df["player"].map(_norm_player)
    )
    for c in ("pts", "reb", "ast", "stl", "blk", "tov", "fta", "ftm", "fga", "fgm", "fg3m", "fg3a", "pf"):
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    if "pra" not in df.columns:
        df["pra"] = df["pts"] + df["reb"] + df["ast"]
    if "pr" not in df.columns:
        df["pr"] = df["pts"] + df["reb"]
    if "pa" not in df.columns:
        df["pa"] = df["pts"] + df["ast"]
    if "ra" not in df.columns:
        df["ra"] = df["reb"] + df["ast"]
    if "bs" not in df.columns and "blk" in df.columns and "stl" in df.columns:
        df["bs"] = df["blk"] + df["stl"]
    return df


def nba_window(log: pd.DataFrame, player: str, prop: str, asof: str, n: int) -> dict:
    col = PROP_COL.get(_norm_prop(prop))
    if not col or col not in log.columns:
        return {"ok": False, "reason": f"unmapped_prop:{prop}"}
    g = log[
        (log["player_key"] == _norm_player(player))
        & (log["phase"].isin(CARD))
        & (log["game_date"] < asof)
        & (log["played"])
    ].sort_values(["game_date", "event_id"])
    if len(g) < n:
        return {"ok": False, "reason": "thin", "n": int(len(g))}
    w = g.tail(n)
    vals = [float(x) for x in pd.to_numeric(w[col], errors="coerce").tolist()]
    mins = [float(x) for x in pd.to_numeric(w["minutes"], errors="coerce").fillna(0).tolist()]
    dates = w["game_date"].astype(str).str[:10].tolist()
    phases = w["phase"].astype(str).tolist()
    return {
        "ok": True,
        "vals": vals,
        "mins": mins,
        "vals_newest_first": list(reversed(vals)),
        "dates": dates,
        "phases": phases,
        "oldest_date": dates[0],
    }


def standard_line_lookup(df: pd.DataFrame) -> dict[tuple[str, str], float]:
    out: dict[tuple[str, str], float] = {}
    pcol = "player" if "player" in df.columns else "Player"
    propcol = next((c for c in ("prop_type", "Prop", "prop") if c in df.columns), None)
    lcol = next((c for c in ("line", "Line") if c in df.columns), None)
    if not propcol or not lcol:
        return out
    for r in df.to_dict(orient="records"):
        key = (_norm_player(r.get(pcol)), _norm_prop(r.get(propcol)))
        line = pd.to_numeric(r.get(lcol), errors="coerce")
        if pd.isna(line):
            continue
        out.setdefault(key, float(line))
    return out


def rank_frame(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    out = df.sort_values(
        ["l10_hits", "model_or_score", "l5_hits"],
        ascending=[False, False, False],
        kind="mergesort",
    ).reset_index(drop=True)
    out.insert(0, "rank", range(1, len(out) + 1))
    return out


def dedupe_player_prop(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    if df.empty:
        return df, df.copy()
    ranked = rank_frame(df)
    kept_idx, alts, seen = [], [], set()
    for i, r in ranked.iterrows():
        key = (_norm_player(r["player"]), _norm_prop(r["prop"]))
        if key in seen:
            alts.append(r.to_dict())
        else:
            seen.add(key)
            kept_idx.append(i)
    kept = rank_frame(ranked.loc[kept_idx].drop(columns=["rank"], errors="ignore"))
    return kept, pd.DataFrame(alts)


def cap_goblin_5of5(df: pd.DataFrame, *, max_per_game: int = 2, max_per_player: int = 1) -> pd.DataFrame:
    """Display/ticket-prep cap on Goblin 5/5: 2 picks/game, 1/player (keep best rank)."""
    if df.empty:
        return df
    ranked = rank_frame(df.drop(columns=["rank"], errors="ignore"))
    keep = []
    by_game: Counter = Counter()
    by_player: Counter = Counter()
    for _, r in ranked.iterrows():
        pk = _norm_player(r["player"])
        gk = str(r.get("game_key") or "")
        if by_player[pk] >= max_per_player:
            continue
        if by_game[gk] >= max_per_game:
            continue
        d = r.to_dict()
        d.pop("rank", None)
        keep.append(d)
        by_player[pk] += 1
        by_game[gk] += 1
    return rank_frame(pd.DataFrame(keep))


def cluster_flags(df: pd.DataFrame, *, goblin: bool = False) -> list[str]:
    flags: list[str] = []
    if df.empty:
        return flags
    for g, n in df.groupby("game_key").size().items():
        if n >= 3 and g and g != "nan":
            flags.append(f"same-game cluster ({n}): {g}")
    for t, n in df.groupby("team").size().items():
        if n >= 3 and t and str(t) != "nan":
            flags.append(f"same-team cluster ({n}): {t}")
    if "stale_window_flag" in df.columns:
        n = int(df["stale_window_flag"].sum())
        if n:
            flags.append(f"stale L10 window (>120d): {n} picks")
    if "role_change_flag" in df.columns:
        n = int(df["role_change_flag"].sum())
        if n:
            flags.append(f"NBA minutes role-change flag: {n} picks")
    if goblin and "below_goblin_breakeven" in df.columns:
        n = int(df["below_goblin_breakeven"].sum())
        if n:
            flags.append(f"model below Goblin break-even ({100 * GOBLIN_BREAKEVEN:.0f}%): {n} picks")
    return flags


CSV_COLS = [
    "rank",
    "player_team",
    "side",
    "prop",
    "line",
    "standard_line",
    "l10",
    "l5",
    "model_or_score",
    "matchup",
    "tip",
    "days_since_oldest",
    "stale_window_flag",
    "role_change_flag",
    "below_goblin_breakeven",
    "phase_l5",
    "phase_l10",
    "last10_values",
    "minutes_tier",
    "opponent",
    "season_average",
    "median",
    "mode",
    "player",
    "team",
    "l10_hits",
    "l5_hits",
    "game_key",
    "min_l5_avg",
    "min_l10_avg",
    "model_source",
    "cfb_note",
    "l10_n",
    "l10_avg",
    "book",
]


def write_md(path, *, sport, list_name, slate, rows, flags, honest, goblin, extra_lines=None):
    lines = [
        f"# {sport} {'Goblin' if goblin else 'Standard'} ranked {list_name} — {slate}",
        "",
        f"**Honest limits:** {honest}",
        "",
    ]
    if extra_lines:
        lines.extend(extra_lines)
        lines.append("")
    if flags:
        lines.append("## Flags")
        for f in flags:
            lines.append(f"- {f}")
        lines.append("")
    show = [
        c
        for c in [
            "rank",
            "player_team",
            "side",
            "prop",
            "line",
            "standard_line",
            "l10",
            "l5",
            "model_or_score",
            "matchup",
            "tip",
            "days_since_oldest",
            "stale_window_flag",
            "below_goblin_breakeven",
            "phase_l5",
        ]
        if c in rows.columns and (goblin or c not in ("standard_line", "below_goblin_breakeven"))
    ]
    header = [
        ("Model" if c == "model_or_score" and sport == "NBA" else "Score" if c == "model_or_score" else c)
        for c in show
    ]
    if rows.empty:
        lines.append("_No rows cleared the gates._")
    else:
        lines.append("| " + " | ".join(header) + " |")
        lines.append("| " + " | ".join("---" for _ in show) + " |")
        for r in rows.to_dict(orient="records"):
            cells = []
            for c in show:
                v = r.get(c, "")
                if c == "model_or_score" and isinstance(v, (int, float)):
                    cells.append(f"{float(v):.3f}")
                else:
                    cells.append("" if v is None else str(v))
            lines.append("| " + " | ".join(cells) + " |")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def save_list(df, alts, stem, sport, list_name, slate, *, goblin, honest, extra_md=None):
    flags = cluster_flags(df, goblin=goblin)
    cols = [c for c in CSV_COLS if c in df.columns]
    df[cols].to_csv(stem.with_suffix(".csv"), index=False)
    if not alts.empty:
        acols = [c for c in CSV_COLS if c in alts.columns]
        alts[acols].to_csv(stem.with_name(stem.name + "_alt_lines.csv"), index=False)
    write_md(
        stem.with_suffix(".md"),
        sport=sport,
        list_name=list_name,
        slate=slate,
        rows=df,
        flags=flags,
        honest=honest,
        goblin=goblin,
        extra_lines=extra_md,
    )
    return flags


def build_nba(
    *,
    slate,
    board,
    log,
    tip_buffer_min,
    now_et,
    drops,
    espn_diffs,
    book,
    sides,
    logistic: NbaStandardLogistic | None,
    std_lines=None,
    goblin_ml_note="",
):
    rows_out = []
    want = book.lower()
    for row in board.to_dict(orient="records"):
        pick = str(row.get("pick_type") or "").strip().lower()
        if pick != want:
            drops["not_target_pick"] += 1
            continue
        prop = str(row.get("prop_type") or "")
        if _is_excluded_prop(prop):
            drops["excluded_prop"] += 1
            continue
        player = str(row.get("player") or "")
        line = pd.to_numeric(row.get("line"), errors="coerce")
        if pd.isna(line):
            drops["bad_line"] += 1
            continue
        line = float(line)
        tip = _parse_tip(row.get("start_time"))
        if tip is None:
            drops["no_tip"] += 1
            continue
        if tip <= now_et + timedelta(minutes=tip_buffer_min):
            drops["tip_buffer"] += 1
            continue
        asof = str(row.get("game_date") or slate)[:10]
        w10 = nba_window(log, player, prop, asof, 10)
        if not w10.get("ok"):
            if str(w10.get("reason", "")).startswith("unmapped"):
                drops["unmapped_prop"] += 1
            else:
                drops["thin_l10_lt10"] += 1
            continue
        vals, mins = w10["vals"], w10["mins"]
        vals5 = vals[-5:]
        # ESPN vs board L5
        board_o = pd.to_numeric(row.get("last5_over", row.get("line_hits_over_5")), errors="coerce")
        board_u = pd.to_numeric(row.get("last5_under", row.get("line_hits_under_5")), errors="coerce")
        ours_o = sum(1 for v in vals5 if v > line)
        ours_u = sum(1 for v in vals5 if v < line)
        if pd.notna(board_o) and pd.notna(board_u) and (int(board_o) != ours_o or int(board_u) != ours_u):
            espn_diffs.append(
                {
                    "sport": "NBA",
                    "book": book,
                    "player": player,
                    "prop": prop,
                    "line": line,
                    "board_over": int(board_o),
                    "board_under": int(board_u),
                    "espn_over": ours_o,
                    "espn_under": ours_u,
                    "espn_vals_newest_first": list(reversed(vals5)),
                    "note": "kept ESPN",
                }
            )
        oldest = datetime.strptime(w10["oldest_date"], "%Y-%m-%d").date()
        days_since = (datetime.strptime(asof, "%Y-%m-%d").date() - oldest).days
        stale = days_since > 120
        avg5 = statistics.mean(mins[-5:])
        avg10 = statistics.mean(mins)
        role_change = avg10 > 0 and (avg5 < avg10 * 0.70 or (avg10 - avg5) >= 8.0)
        team = str(row.get("team") or "")
        opp = str(row.get("opp_team") or "")
        def_tier = row.get("DEF_TIER") or row.get("def_tier")
        season_avg = pd.to_numeric(row.get("stat_season_avg", row.get("intel_season_avg")), errors="coerce")
        std_line = None if std_lines is None else std_lines.get((_norm_player(player), _norm_prop(prop)))
        ml_board = pd.to_numeric(row.get("ml_prob"), errors="coerce")

        for side in sides:
            l10_hits = side_hits(vals, line, side)
            l5_hits = side_hits(vals5, line, side)
            if l10_hits < 8:
                drops["l10_gate_fail"] += 1
                continue
            if l5_hits < 4:
                drops["l5_lt4"] += 1
                continue
            if want == "standard":
                if logistic is None:
                    raise RuntimeError("NBA Standard logistic required")
                model = logistic.predict(prop=prop, side=side, vals=vals, mins=mins, line=line)
                model_source = logistic.source
            else:
                # Goblin: board ml_prob is NOT a reviewed model — label clearly
                model = float(ml_board) if pd.notna(ml_board) else 0.5
                model_source = goblin_ml_note
            below_be = want == "goblin" and model < GOBLIN_BREAKEVEN
            rows_out.append(
                {
                    "book": book,
                    "player": player,
                    "team": team,
                    "player_team": f"{player} ({team})",
                    "side": side,
                    "prop": prop,
                    "line": line,
                    "standard_line": std_line,
                    "l10_hits": l10_hits,
                    "l5_hits": l5_hits,
                    "l10": f"{l10_hits}/10",
                    "l5": f"{l5_hits}/5",
                    "model_or_score": round(model, 4),
                    "model_source": model_source,
                    "matchup": matchup_from_def_tier(side, str(def_tier) if def_tier is not None else None),
                    "tip": tip.strftime("%Y-%m-%d %H:%M ET"),
                    "opponent": opp,
                    "game_key": game_key_of(team, opp, tip),
                    "days_since_oldest": days_since,
                    "stale_window_flag": stale,
                    "role_change_flag": role_change,
                    "below_goblin_breakeven": below_be,
                    "phase_l5": ",".join(reversed(w10["phases"][-5:])),
                    "phase_l10": ",".join(reversed(w10["phases"])),
                    "last10_values": ",".join(str(v) for v in reversed(vals)),
                    "minutes_tier": row.get("minutes_tier"),
                    "season_average": None if pd.isna(season_avg) else float(season_avg),
                    "median": statistics.median(vals),
                    "mode": _mode_of(vals),
                    "min_l5_avg": round(avg5, 2),
                    "min_l10_avg": round(avg10, 2),
                }
            )
    return pd.DataFrame(rows_out)


def build_cfb(
    *,
    step5b: pd.DataFrame,
    tip_buffer_min,
    now_et,
    drops,
    book,
    sides,
    std_lines=None,
    mismatch_log: list | None = None,
    drop_reasons_named: dict | None = None,
):
    """CFB L5/L10 from stat_g1..g10 (g1=most recent). Score = consistency formula."""
    rows_out = []
    want = book.lower()
    for row in step5b.to_dict(orient="records"):
        pick = str(row.get("pick_type") or "").strip().lower()
        if pick != want:
            drops["not_target_pick"] += 1
            continue
        prop = str(row.get("prop_type") or "")
        if _is_excluded_prop(prop):
            drops["excluded_prop"] += 1
            continue
        player = str(row.get("player") or "")
        line = pd.to_numeric(row.get("line"), errors="coerce")
        if pd.isna(line):
            drops["bad_line"] += 1
            continue
        line = float(line)
        tip = _parse_tip(row.get("start_time"))
        if tip is None:
            drops["no_tip"] += 1
            continue
        if tip <= now_et + timedelta(minutes=tip_buffer_min):
            drops["tip_buffer"] += 1
            if drop_reasons_named is not None and any(
                x in player for x in ("Atkinson", "Wisner", "Bo Jackson", "Rappleyea")
            ):
                drop_reasons_named.setdefault(player, []).append(f"tip_buffer {tip}")
            continue

        # Legacy board NaN counter (explain only — not used for gates)
        board_hits = [
            row.get("line_hits_over_5"),
            row.get("line_hits_under_5"),
            row.get("line_hits_over_10"),
            row.get("line_hits_under_10"),
        ]
        if any(pd.isna(pd.to_numeric(x, errors="coerce")) for x in board_hits):
            drops["missing_hit_counts_board_nan"] += 1

        vals = cfb_vals_from_row(row)  # newest first
        if len(vals) < 5:
            drops["thin_no_stat_g_lt5"] += 1
            if drop_reasons_named is not None:
                drop_reasons_named.setdefault(player, []).append(
                    f"thin_no_stat_g n={len(vals)} prop={prop} line={line}"
                )
            continue
        l10_n = min(10, len(vals))
        if l10_n < 7:
            drops["thin_l10_lt7"] += 1
            if drop_reasons_named is not None:
                drop_reasons_named.setdefault(player, []).append(
                    f"thin_l10_lt7 n={l10_n} prop={prop} line={line} vals={vals}"
                )
            continue
        v5 = vals[:5]
        v10 = vals[:l10_n]
        l10_mean = float(np.mean(v10))

        # Reconcile vs board counts when present
        if mismatch_log is not None:
            for side_name, board_o_key, board_u_key, window, n in (
                ("L5", "line_hits_over_5", "line_hits_under_5", v5, 5),
                ("L10", "line_hits_over_10", "line_hits_under_10", v10, l10_n),
            ):
                bo = pd.to_numeric(row.get(board_o_key), errors="coerce")
                bu = pd.to_numeric(row.get(board_u_key), errors="coerce")
                if pd.isna(bo) or pd.isna(bu):
                    continue
                oo = sum(1 for v in window if v > line)
                uu = sum(1 for v in window if v < line)
                if int(bo) != oo or int(bu) != uu:
                    mismatch_log.append(
                        {
                            "player": player,
                            "prop": prop,
                            "line": line,
                            "window": side_name,
                            "board_over": int(bo),
                            "board_under": int(bu),
                            "g_over": oo,
                            "g_under": uu,
                            "vals_newest_first": window,
                            "note": "using stat_g1..g10",
                        }
                    )

        team = str(row.get("team_abbr") or row.get("team") or "")
        opp = str(row.get("opp_team_abbr") or row.get("opp_team") or "")
        def_tier = row.get("DEF_TIER") or row.get("def_tier") or row.get("opp_def_tier")
        std_line = None if std_lines is None else std_lines.get((_norm_player(player), _norm_prop(prop)))

        for side in sides:
            l10_hits = side_hits(v10, line, side)
            l5_hits = side_hits(v5, line, side)
            rate = l10_hits / l10_n
            if rate < 0.80:
                drops["l10_gate_fail"] += 1
                if drop_reasons_named is not None and "Wisner" in player:
                    drop_reasons_named.setdefault(player, []).append(
                        f"l10_gate_fail {side} {l10_hits}/{l10_n} prop={prop} line={line}"
                    )
                continue
            if l5_hits < 4:
                drops["l5_lt4"] += 1
                continue
            if l10_mean > 0:
                if side == "OVER" and line < 0.50 * l10_mean:
                    drops["cfb_line_vs_avg_error"] += 1
                    continue
                if side == "UNDER" and line > 2.00 * l10_mean:
                    drops["cfb_line_vs_avg_error"] += 1
                    continue
            matchup = matchup_from_def_tier(side, str(def_tier) if def_tier is not None else None)
            score = cfb_consistency_score(
                l10_hits=l10_hits,
                l10_n=l10_n,
                l5_hits=l5_hits,
                line=line,
                l10_mean=l10_mean,
                side=side,
                matchup=matchup,
            )
            rows_out.append(
                {
                    "book": book,
                    "player": player,
                    "team": team,
                    "player_team": f"{player} ({team})",
                    "side": side,
                    "prop": prop,
                    "line": line,
                    "standard_line": std_line,
                    "l10_hits": l10_hits,
                    "l5_hits": l5_hits,
                    "l10": f"{l10_hits}/{l10_n}",
                    "l5": f"{l5_hits}/5",
                    "model_or_score": score,
                    "model_source": "0.35*L10_hr + 0.30*(L5/5) + 0.20*cushion + 0.15*matchup",
                    "matchup": matchup,
                    "tip": tip.strftime("%Y-%m-%d %H:%M ET"),
                    "opponent": opp,
                    "game_key": game_key_of(team, opp, tip),
                    "days_since_oldest": None,
                    "stale_window_flag": False,
                    "role_change_flag": False,
                    "below_goblin_breakeven": False,
                    "phase_l5": "",
                    "phase_l10": "",
                    "last10_values": ",".join(str(v) for v in v10),
                    "minutes_tier": "",
                    "season_average": pd.to_numeric(row.get("stat_season_avg"), errors="coerce"),
                    "median": statistics.median(v10),
                    "mode": _mode_of(v10),
                    "l10_n": l10_n,
                    "l10_avg": l10_mean,
                    "cfb_note": "L5/L10 from stat_g1..g10 (g1 newest)",
                }
            )
    return pd.DataFrame(rows_out)


def split_5_4(pool: pd.DataFrame):
    kept, alts = dedupe_player_prop(pool)
    five = rank_frame(kept[kept["l5_hits"] == 5].drop(columns=["rank"], errors="ignore"))
    four = rank_frame(kept[kept["l5_hits"] >= 4].drop(columns=["rank"], errors="ignore"))
    return five, four, alts


def bootstrap_goblin_history(templates_dir: Path) -> dict:
    """Night-cluster bootstrap of NBA Goblin OVER L10>=8 from graded_props JSON."""
    by_night: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for f in sorted(templates_dir.glob("graded_props_*.json")):
        m = re.search(r"graded_props_(\d{4}-\d{2}-\d{2})", f.name)
        night = m.group(1) if m else ""
        try:
            d = json.loads(f.read_text(encoding="utf-8"))
        except Exception:
            continue
        for r in d.get("props") or []:
            if str(r.get("sport") or "").upper() != "NBA":
                continue
            if str(r.get("pick_type") or "").lower() != "goblin":
                continue
            direction = str(r.get("direction") or r.get("over_under") or "").upper()
            if direction != "OVER":
                continue
            result = str(r.get("result") or "").upper()
            if result not in {"HIT", "MISS"}:
                continue
            l10 = pd.to_numeric(r.get("l10_over", r.get("last10_over", r.get("line_hits_over_10"))), errors="coerce")
            # also accept hit_rate_L10 style
            if pd.isna(l10):
                hr = pd.to_numeric(r.get("hit_rate_L10"), errors="coerce")
                if pd.notna(hr) and hr >= 0.8:
                    l10 = 8  # treat as clearing
                else:
                    continue
            if float(l10) < 8:
                continue
            st = str(r.get("start_time") or "")[:10]
            key = st if re.match(r"\d{4}-\d{2}-\d{2}", st) else night
            by_night[key][0] += 1 if result == "HIT" else 0
            by_night[key][1] += 1
    pairs = [(h, n) for h, n in by_night.values() if n > 0]
    boot = night_bootstrap_rates(pairs)
    # also pooled
    hits = sum(h for h, _ in pairs)
    n = sum(nn for _, nn in pairs)
    return {
        "gate": "NBA Goblin OVER L10>=8 (graded_props night bootstrap)",
        "pooled_hits": hits,
        "pooled_n": n,
        "pooled_rate": (hits / n) if n else None,
        "nights": boot["nights"],
        "boot_95": boot["boot_95"],
        "note": (
            "Pooled Wilson understates uncertainty; night bootstrap resamples nights. "
            "Even the boot low end is only a few points above ~68% Goblin break-even."
        ),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    ap.add_argument("--tip-buffer-min", type=int, default=30)
    ap.add_argument("--now-et", default="")
    args = ap.parse_args()
    slate = args.date
    now_et = _parse_tip(args.now_et) if args.now_et else datetime.now(ET)
    assert now_et is not None

    out_dir = REPO / "outputs" / slate / "ranked"
    out_dir.mkdir(parents=True, exist_ok=True)
    reports = REPO / "data" / "reports"
    reports.mkdir(parents=True, exist_ok=True)

    nba_board_path = REPO / "outputs" / slate / "nba" / "step7_ranked_props.xlsx"
    cfb_step5b_path = REPO / "outputs" / slate / "cfb" / "step5b_cfb.csv"
    if not nba_board_path.exists():
        raise SystemExit(f"missing {nba_board_path}")
    if not cfb_step5b_path.exists():
        # fall back to main_cp
        alt = REPO.parent / "PropORACLE_main_cp" / "outputs" / slate / "cfb" / "step5b_cfb.csv"
        if alt.exists():
            cfb_step5b_path = alt
        else:
            raise SystemExit(f"missing {cfb_step5b_path}")

    logistic = NbaStandardLogistic()
    log = load_nba_log()
    nba_std = pd.read_excel(nba_board_path, sheet_name="STANDARD")
    nba_gob = pd.read_excel(nba_board_path, sheet_name="GOB_DEM")
    step5b = pd.read_csv(cfb_step5b_path)

    meta_path = REPO / "models" / "nba_standard_logistic_meta.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}
    honest_nba = (
        f"NBA Standard Model = calibrated logistic "
        f"(AUC test ≈ {meta.get('auc_test', 0.536)}; features: base rate by category×side, "
        "k5, k10, line-vs-average gap, z-score, minutes flags). "
        "Realistic Standard hit rate ~52–55%/leg."
    )
    honest_cfb = (
        "CFB Score = 0.35×L10_hr + 0.30×(L5/5) + 0.20×cushion + 0.15×matchup "
        "(consistency, not a probability; untested)."
    )

    goblin_hist = bootstrap_goblin_history(REPO / "ui_runner" / "templates")
    # discover pooled for reference
    discover_pooled = {"hits": 1907, "n": 2611, "rate": 0.7304, "wilson": (0.713, 0.747)}

    espn_diffs: list[dict] = []
    cfb_mismatches: list[dict] = []
    named_drops: dict[str, list[str]] = {}

    std_lines_nba = standard_line_lookup(nba_std)
    std_cfb = step5b[step5b["pick_type"].astype(str).str.lower() == "standard"]
    std_lines_cfb = standard_line_lookup(std_cfb)

    # ===== Standards =====
    nba_sd, cfb_sd = Counter(), Counter()
    nba_std_pool = build_nba(
        slate=slate,
        board=nba_std,
        log=log,
        tip_buffer_min=args.tip_buffer_min,
        now_et=now_et,
        drops=nba_sd,
        espn_diffs=espn_diffs,
        book="Standard",
        sides=("OVER", "UNDER"),
        logistic=logistic,
    )
    cfb_std_pool = build_cfb(
        step5b=step5b,
        tip_buffer_min=args.tip_buffer_min,
        now_et=now_et,
        drops=cfb_sd,
        book="Standard",
        sides=("OVER", "UNDER"),
        mismatch_log=cfb_mismatches,
        drop_reasons_named=named_drops,
    )
    nba_s5, nba_s4, nba_s_alts = split_5_4(nba_std_pool)
    cfb_s5, cfb_s4, cfb_s_alts = split_5_4(cfb_std_pool)

    flags = {}
    flags["nba_ranked_5of5"] = save_list(
        nba_s5, nba_s_alts, out_dir / "nba_ranked_5of5", "NBA", "5/5", slate,
        goblin=False, honest=honest_nba,
        extra_md=[f"**Model source:** {logistic.source}"],
    )
    flags["nba_ranked_4of5"] = save_list(
        nba_s4, nba_s_alts, out_dir / "nba_ranked_4of5", "NBA", "4/5+", slate,
        goblin=False, honest=honest_nba,
        extra_md=[f"**Model source:** {logistic.source}"],
    )
    flags["cfb_ranked_5of5"] = save_list(
        cfb_s5, cfb_s_alts, out_dir / "cfb_ranked_5of5", "CFB", "5/5", slate,
        goblin=False, honest=honest_cfb,
        extra_md=["**Score source:** 0.35×L10_hr + 0.30×(L5/5) + 0.20×cushion + 0.15×matchup"],
    )
    flags["cfb_ranked_4of5"] = save_list(
        cfb_s4, cfb_s_alts, out_dir / "cfb_ranked_4of5", "CFB", "4/5+", slate,
        goblin=False, honest=honest_cfb,
        extra_md=["**Score source:** 0.35×L10_hr + 0.30×(L5/5) + 0.20×cushion + 0.15×matchup"],
    )

    # ===== Goblins =====
    nba_gd, cfb_gd = Counter(), Counter()
    goblin_ml_note = (
        "board step7 ml_prob (PrizePicks/pipeline confidence) — NOT a reviewed calibrated "
        "model; do not treat as a real probability yet"
    )
    nba_g_pool = build_nba(
        slate=slate,
        board=nba_gob,
        log=log,
        tip_buffer_min=args.tip_buffer_min,
        now_et=now_et,
        drops=nba_gd,
        espn_diffs=espn_diffs,
        book="Goblin",
        sides=("OVER",),
        logistic=None,
        std_lines=std_lines_nba,
        goblin_ml_note=goblin_ml_note,
    )
    cfb_g_pool = build_cfb(
        step5b=step5b,
        tip_buffer_min=args.tip_buffer_min,
        now_et=now_et,
        drops=cfb_gd,
        book="Goblin",
        sides=("OVER",),
        std_lines=std_lines_cfb,
        mismatch_log=cfb_mismatches,
        drop_reasons_named=named_drops,
    )
    nba_g5_raw, nba_g4, nba_g_alts = split_5_4(nba_g_pool)
    cfb_g5_raw, cfb_g4, cfb_g_alts = split_5_4(cfb_g_pool)
    nba_g5 = cap_goblin_5of5(nba_g5_raw, max_per_game=2, max_per_player=1)
    cfb_g5 = cap_goblin_5of5(cfb_g5_raw, max_per_game=2, max_per_player=1)

    boot_lo, boot_hi = goblin_hist.get("boot_95") or (None, None)
    goblin_extra = [
        f"**Goblin break-even:** ~{100 * GOBLIN_BREAKEVEN:.0f}%/leg (verify payout on slip).",
        f"**Model column:** {goblin_ml_note}.",
        (
            f"**History (pooled discover):** {discover_pooled['hits']}/{discover_pooled['n']} "
            f"({100 * discover_pooled['rate']:.1f}%), Wilson [{100 * discover_pooled['wilson'][0]:.1f}%, "
            f"{100 * discover_pooled['wilson'][1]:.1f}%] — pooled, not night-clustered."
        ),
        (
            f"**History (night bootstrap):** nights={goblin_hist.get('nights')} "
            f"pooled={goblin_hist.get('pooled_hits')}/{goblin_hist.get('pooled_n')} "
            f"({100 * (goblin_hist.get('pooled_rate') or 0):.1f}%); "
            f"boot 95% [{100 * boot_lo:.1f}%, {100 * boot_hi:.1f}%]"
            if boot_lo is not None
            else f"**History (night bootstrap):** nights={goblin_hist.get('nights')} (insufficient graded L10 tags)"
        ),
        "**5/5 list capped:** max 2 picks/game and 1 pick/player (best Model/Score first).",
    ]
    flags["nba_goblin_5of5"] = save_list(
        nba_g5, nba_g_alts, out_dir / "nba_goblin_5of5", "NBA", "5/5", slate,
        goblin=True, honest=honest_nba + " Goblin BE ~68%.", extra_md=goblin_extra,
    )
    # uncapped raw also saved for audit
    nba_g5_raw.to_csv(out_dir / "nba_goblin_5of5_uncapped.csv", index=False)
    flags["nba_goblin_4of5"] = save_list(
        nba_g4, nba_g_alts, out_dir / "nba_goblin_4of5", "NBA", "4/5+", slate,
        goblin=True, honest=honest_nba + " Goblin BE ~68%.", extra_md=goblin_extra,
    )
    flags["cfb_goblin_5of5"] = save_list(
        cfb_g5, cfb_g_alts, out_dir / "cfb_goblin_5of5", "CFB", "5/5", slate,
        goblin=True, honest=honest_cfb + " Goblin BE ~68%.",
        extra_md=goblin_extra + ["**Score:** same CFB consistency formula (not a probability)."],
    )
    cfb_g5_raw.to_csv(out_dir / "cfb_goblin_5of5_uncapped.csv", index=False)
    flags["cfb_goblin_4of5"] = save_list(
        cfb_g4, cfb_g_alts, out_dir / "cfb_goblin_4of5", "CFB", "4/5+", slate,
        goblin=True, honest=honest_cfb + " Goblin BE ~68%.", extra_md=goblin_extra,
    )

    # Named spot-checks
    def _spot(player_sub, prop_sub, line):
        hits = []
        for df in (cfb_s5, cfb_s4, cfb_std_pool):
            if df.empty:
                continue
            m = df[
                df["player"].str.contains(player_sub, case=False, na=False)
                & df["prop"].str.contains(prop_sub, case=False, na=False)
                & (pd.to_numeric(df["line"], errors="coerce") == line)
            ]
            for r in m.to_dict(orient="records"):
                hits.append({"side": r["side"], "l10": r["l10"], "l5": r["l5"], "score": r["model_or_score"], "list": "pool"})
        return hits

    spot = {
        "bo_jackson_rush_89_5": _spot("Bo Jackson", "Rush Yards", 89.5),
        "rappleyea_rec_38_5": _spot("Rappleyea", "Receiving", 38.5),
        "atkinson_drops": named_drops.get("Braden Atkinson", named_drops.get("Braden Atkinson", [])),
        "wisner_drops": [v for k, vs in named_drops.items() if "Wisner" in k for v in vs],
        "named_drop_keys": {k: vs[:8] for k, vs in named_drops.items() if any(x in k for x in ("Atkinson", "Wisner", "Bo Jackson", "Rappleyea"))},
    }
    # fill Atkinson/Wisner from all named
    for k, vs in named_drops.items():
        if "Atkinson" in k:
            spot["atkinson_drops"] = vs
        if "Wisner" in k:
            spot["wisner_drops"] = vs

    report = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "slate": slate,
        "now_et": now_et.isoformat(),
        "nba_standard_model": {
            "source": logistic.source,
            "auc_test": meta.get("auc_test"),
            "meta": str(meta_path),
        },
        "cfb_score_formula": "0.35*L10_hr + 0.30*(L5/5) + 0.20*cushion + 0.15*matchup",
        "missing_hit_counts_explain": MISSING_HIT_COUNTS_EXPLAIN,
        "cfb_g_vs_board_mismatches": len(cfb_mismatches),
        "espn_vs_board_l5_diffs": len(espn_diffs),
        "counts": {
            "nba_ranked_5of5": int(len(nba_s5)),
            "nba_ranked_4of5": int(len(nba_s4)),
            "cfb_ranked_5of5": int(len(cfb_s5)),
            "cfb_ranked_4of5": int(len(cfb_s4)),
            "nba_goblin_5of5_uncapped": int(len(nba_g5_raw)),
            "nba_goblin_5of5_capped": int(len(nba_g5)),
            "nba_goblin_4of5": int(len(nba_g4)),
            "cfb_goblin_5of5_uncapped": int(len(cfb_g5_raw)),
            "cfb_goblin_5of5_capped": int(len(cfb_g5)),
            "cfb_goblin_4of5": int(len(cfb_g4)),
        },
        "drops": {
            "nba_standard": dict(nba_sd),
            "cfb_standard": dict(cfb_sd),
            "nba_goblin": dict(nba_gd),
            "cfb_goblin": dict(cfb_gd),
        },
        "spot_checks": spot,
        "goblin_history": {"discover_pooled": discover_pooled, "night_bootstrap": goblin_hist},
        "tickets": "NOT STARTED — awaiting Claude review",
    }
    (reports / f"espn_vs_board_l5_diffs_{slate}.json").write_text(
        json.dumps(espn_diffs, indent=2), encoding="utf-8"
    )
    (reports / f"cfb_stat_g_vs_board_mismatches_{slate}.json").write_text(
        json.dumps(cfb_mismatches, indent=2), encoding="utf-8"
    )
    rep_json = reports / f"daily_ranked_lists_report_{slate}.json"
    rep_md = reports / f"daily_ranked_lists_report_{slate}.md"
    rep_json.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    # sample model values for Claude
    nba_sample = []
    if not nba_s5.empty:
        for name in ("Scoot Henderson", "Zach LaVine", "Donovan Clingan"):
            m = nba_s5[nba_s5["player"].str.contains(name, case=False, na=False)]
            for r in m.head(3).to_dict(orient="records"):
                nba_sample.append(f"{r['player']} {r['side']} {r['prop']} {r['line']} Model={r['model_or_score']}")
    cfb_scores = sorted({round(float(x), 3) for x in cfb_s5["model_or_score"].tolist()}) if not cfb_s5.empty else []

    md = [
        f"# Daily ranked lists report — {slate} (REBUILT Standards)",
        "",
        f"- Now ET: `{now_et.isoformat()}`",
        f"- NBA Standard Model: `{logistic.source}` · AUC test **{meta.get('auc_test')}**",
        f"- CFB Score formula: `{report['cfb_score_formula']}` · distinct scores on 5/5: {cfb_scores}",
        "",
        "## missing_hit_counts",
        MISSING_HIT_COUNTS_EXPLAIN,
        f"- CFB Standard board-NaN tally: **{cfb_sd.get('missing_hit_counts_board_nan', 0)}**",
        f"- CFB Goblin board-NaN tally: **{cfb_gd.get('missing_hit_counts_board_nan', 0)}**",
        f"- Actual CFB drops for no g-values: thin_no_stat_g_lt5 = "
        f"{cfb_sd.get('thin_no_stat_g_lt5', 0)} (Standard) / {cfb_gd.get('thin_no_stat_g_lt5', 0)} (Goblin)",
        "",
        "## CFB L5/L10 from stat_g1..g10",
        f"- Mismatches vs board hit counts: **{len(cfb_mismatches)}** "
        f"(see `cfb_stat_g_vs_board_mismatches_{slate}.json`)",
        f"- Bo Jackson Rush Yds 89.5: {spot['bo_jackson_rush_89_5']}",
        f"- Rappleyea Rec Yds 38.5: {spot['rappleyea_rec_38_5']}",
        f"- Atkinson drops: {spot['atkinson_drops'][:6]}",
        f"- Wisner drops: {spot['wisner_drops'][:8]}",
        "",
        "## Counts",
        f"- NBA Standard 5/5 **{len(nba_s5)}** · 4/5+ **{len(nba_s4)}**",
        f"- CFB Standard 5/5 **{len(cfb_s5)}** · 4/5+ **{len(cfb_s4)}**",
        f"- NBA Goblin 5/5 uncapped **{len(nba_g5_raw)}** → capped **{len(nba_g5)}** (2/game, 1/player)",
        f"- CFB Goblin 5/5 uncapped **{len(cfb_g5_raw)}** → capped **{len(cfb_g5)}**",
        "",
        "## NBA Standard Model samples (should differ from old 0.415 board confidence)",
    ]
    md.extend([f"- {s}" for s in nba_sample] if nba_sample else ["- (none)"])
    md += [
        "",
        "## Goblin history",
        f"- Discover pooled: {discover_pooled}",
        f"- Night bootstrap: {goblin_hist}",
        "",
        "## Tickets",
        "Not started — Claude reviews first.",
        "",
    ]
    rep_md.write_text("\n".join(md), encoding="utf-8")
    print(rep_md.read_text(encoding="utf-8"))
    print(f"Wrote {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
