#!/usr/bin/env python3
"""Build player/match/round game logs for WO sports still missing parquet.

Sports: NFL, CBB, WCBB, soccer, MLB, golf (PGA), tennis.
NHL has its own builder (build_nhl_game_log_table.py).

  py -3.14 scripts/build_requested_sport_game_logs.py
  py -3.14 scripts/build_requested_sport_game_logs.py --sports NFL,TENNIS
"""
from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from utils.game_log_windows import (
    add_card_l5_l10,
    add_rest_b2b,
    l5_lookahead_check,
    norm_player,
)

REPO = Path(__file__).resolve().parents[1]
OUT_DIR = REPO / "data" / "game_logs"
REF_DB = REPO / "data" / "cache" / "proporacle_ref.db"
REPORTS = REPO / "data" / "reports"


def _write(sport: str, df: pd.DataFrame, meta: dict, checks: dict) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    REPORTS.mkdir(parents=True, exist_ok=True)
    pq = OUT_DIR / f"{sport.lower()}_player_games.parquet"
    csv = OUT_DIR / f"{sport.lower()}_player_games.csv"
    meta_p = OUT_DIR / f"{sport.lower()}_player_games_meta.json"
    chk_p = OUT_DIR / f"{sport.lower()}_gamelog_checks.json"
    df.to_parquet(pq, index=False)
    df.to_csv(csv, index=False)
    meta["output_parquet"] = str(pq)
    meta["n_rows"] = int(len(df))
    meta_p.write_text(json.dumps(meta, indent=2, default=str) + "\n", encoding="utf-8")
    chk_p.write_text(json.dumps(checks, indent=2, default=str) + "\n", encoding="utf-8")
    print(f"[{sport}] rows={len(df)} checks_ok={checks.get('ok')} -> {pq}")


def _phase_basketball(gd: object) -> str:
    s = str(gd or "")[:10]
    if len(s) < 10:
        return "REGULAR"
    mmdd = s[5:]
    if "11-01" <= mmdd or mmdd <= "03-10":
        return "REGULAR"
    if "03-11" <= mmdd <= "04-10":
        return "PLAYOFF"  # conference / NCAA window heuristic
    return "REGULAR"


def build_nfl() -> None:
    """Prefer proporacle_ref.db espn_boxscore_rows; CSV is stale backfill only."""
    path = REPO / "Sports" / "NFL" / "data" / "cache" / "nfl_boxscore_cache.csv"
    rows: list[dict] = []
    src = "csv"
    try:
        from scripts.espn_boxscore_cache import load_boxscore_cache

        rows, src = load_boxscore_cache("nfl", str(path))
    except Exception as e:
        print(f"  [NFL] DB load failed ({e}); falling back to CSV")
    if rows:
        raw = pd.DataFrame(rows)
    elif path.exists():
        raw = pd.read_csv(path)
        src = "csv"
    else:
        raise SystemExit("no NFL ESPN box rows")
    df = raw.copy()
    gd = df["game_date"].astype(str)
    # normalize YYYYMMDD
    df["game_date"] = gd.map(
        lambda x: f"{x[:4]}-{x[4:6]}-{x[6:8]}"
        if len(str(x)) == 8 and str(x).isdigit()
        else str(x)[:10]
    )
    df["player"] = df.get("player_norm", df.get("player", df.get("last_name", ""))).astype(str)
    df["player_key"] = df["player"].map(norm_player)
    df["team"] = df.get("team_id", df.get("team", "")).astype(str)
    df["opponent"] = df.get("opp_team_abbr", df.get("opponent", "")).astype(str)
    df["event_id"] = df["event_id"].astype(str)
    df["home_team"] = ""
    df["away_team"] = ""
    df["home_away"] = ""
    df["minutes"] = pd.to_numeric(df.get("MIN", df.get("minutes")), errors="coerce")
    stat_map = {
        "pass_yds": "PASS_YDS",
        "pass_td": "PASS_TD",
        "pass_cmp": "PASS_CMP",
        "pass_att": "PASS_ATT",
        "pass_int": "PASS_INT",
        "rush_yds": "RUSH_YDS",
        "rush_td": "RUSH_TD",
        "rush_att": "RUSH_ATT",
        "rec_yds": "REC_YDS",
        "rec": "REC",
        "rec_td": "REC_TD",
        "tack_tot": "TACK_TOT",
        "kick_pts": "KICK_PTS",
    }
    for out_c, src_col in stat_map.items():
        df[out_c] = pd.to_numeric(df.get(src_col, df.get(out_c)), errors="coerce")
    df["phase"] = "REGULAR"
    # NFL: few games — still use card window helper; PT = minutes (snaps proxy)
    stats = tuple(stat_map.keys()) + ("minutes",)
    df = add_rest_b2b(df)
    df = add_card_l5_l10(df, pt_col="minutes", stat_cols=stats)
    meta = {
        "sport": "NFL",
        "source": f"espn_boxscore_rows:{src}",
        "unit": "game (MIN as PT)",
        "note": "Goblins off tickets; freeze board before 1PM ET Sunday",
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date_min": str(df["game_date"].min()),
        "date_max": str(df["game_date"].max()),
    }
    chk = {
        "lookahead": l5_lookahead_check(df, probe_col="rush_yds", pt_col="minutes"),
    }
    chk["ok"] = bool(chk["lookahead"].get("ok"))
    _write("NFL", df, meta, chk)


def _build_cbb_family(sport: str, csv_path: Path) -> None:
    raw = pd.read_csv(csv_path)
    df = raw.copy()
    gd = df["game_date"].astype(str)
    if gd.str.len().median() >= 8 and gd.str.len().median() <= 8:
        df["game_date"] = pd.to_datetime(gd, format="%Y%m%d", errors="coerce").dt.strftime("%Y-%m-%d")
    else:
        df["game_date"] = gd.str[:10]
    df["player"] = df["player_norm"].astype(str)
    df["player_key"] = df["player"].map(norm_player)
    df["team"] = df.get("team_id", "").astype(str)
    df["opponent"] = df.get("opp_team_abbr", df.get("opp_team_id", "")).astype(str)
    df["event_id"] = df["event_id"].astype(str)
    df["home_team"] = ""
    df["away_team"] = ""
    df["home_away"] = ""
    df["minutes"] = pd.to_numeric(df.get("MIN"), errors="coerce")
    for out_c, src in {
        "pts": "PTS",
        "reb": "REB",
        "ast": "AST",
        "stl": "STL",
        "blk": "BLK",
        "tov": "TO",
        "fg3m": "3PM",
    }.items():
        df[out_c] = pd.to_numeric(df.get(src), errors="coerce")
    df["phase"] = df["game_date"].map(_phase_basketball)
    stats = ("pts", "reb", "ast", "stl", "blk", "tov", "fg3m", "minutes")
    df = add_rest_b2b(df)
    df = add_card_l5_l10(df, pt_col="minutes", stat_cols=stats)
    # early-season thin: flag l5_n < 5
    df["thin_sample"] = pd.to_numeric(df["l5_n"], errors="coerce").fillna(0).lt(5)
    meta = {
        "sport": sport,
        "source": str(csv_path),
        "unit": "game (minutes)",
        "note": "Drop n<5 from daily lists; flag starter vs bench later",
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date_min": str(df["game_date"].min()),
        "date_max": str(df["game_date"].max()),
        "n_thin": int(df["thin_sample"].sum()),
    }
    chk = {"lookahead": l5_lookahead_check(df, probe_col="pts", pt_col="minutes")}
    chk["ok"] = bool(chk["lookahead"].get("ok"))
    _write(sport, df, meta, chk)


def build_cbb() -> None:
    _build_cbb_family("CBB", REPO / "Sports" / "CBB" / "data" / "cache" / "cbb_boxscore_cache.csv")


def build_wcbb() -> None:
    _build_cbb_family(
        "WCBB", REPO / "Sports" / "CBB" / "data" / "cache" / "wcbb_boxscore_cache.csv"
    )


def build_soccer() -> None:
    con = sqlite3.connect(str(REF_DB))
    df = pd.read_sql_query("SELECT * FROM soccer", con)
    con.close()
    # discover minutes / shots columns
    cols = {c.lower(): c for c in df.columns}
    min_c = cols.get("minutes_played") or cols.get("minutes") or "minutes_played"
    df["game_date"] = df["game_date"].astype(str).str[:10]
    df["player"] = df["player"].astype(str)
    df["player_key"] = df["player"].map(norm_player)
    df["event_id"] = df["event_id"].astype(str)
    df["minutes"] = pd.to_numeric(df[min_c], errors="coerce")
    # keep only games with minutes > 0 for L5 unit (WO: soccer counts only games with minutes)
    rename_stats = {}
    for want, cands in {
        # ESPN soccer table uses short names (sh/sog/g/a/pa/sv/fc)
        "shots": ("shots", "shots_total", "sh"),
        "shots_on_target": ("shots_on_target", "sot", "shots_on_goal", "sog"),
        "passes": ("passes", "passes_attempted", "pa"),
        "fouls": ("fouls", "fouls_committed", "fc"),
        "goals": ("goals", "g"),
        "assists": ("assists", "a"),
        "saves": ("saves", "goalie_saves", "sv"),
        "clearances": ("clearances",),
        "tackles": ("tackles", "tk"),
    }.items():
        src = next((cols[c] for c in cands if c in cols), None)
        if src:
            df[want] = pd.to_numeric(df[src], errors="coerce")
            rename_stats[want] = True
        else:
            df[want] = pd.NA
    if "home_away" not in df.columns:
        df["home_away"] = [
            "HOME"
            if str(r.team).upper() == str(getattr(r, "home_team", "")).upper()
            else "AWAY"
            for r in df.itertuples(index=False)
        ]
    if "opponent" not in df.columns:
        df["opponent"] = ""
    df["phase"] = "REGULAR"
    df["bench_flag"] = pd.to_numeric(df["minutes"], errors="coerce").fillna(0).lt(45)
    stats = tuple(rename_stats.keys()) + ("minutes",)
    # Drop null-minutes from log for readiness unit (keep as rows flagged is_dnp)
    df = add_rest_b2b(df)
    df = add_card_l5_l10(
        df, pt_col="minutes", stat_cols=stats, null_pt_is_dnp=True
    )
    meta = {
        "sport": "SOCCER",
        "source": str(REF_DB) + "::soccer",
        "unit": "game with minutes>0",
        "minutes_non_null_pct": float(df["minutes"].notna().mean()),
        "note": "Pass% off until fixed; flag minutes<45 as bench",
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date_min": str(df["game_date"].min()),
        "date_max": str(df["game_date"].max()),
    }
    probe = "shots" if "shots" in df.columns and df["shots"].notna().any() else "minutes"
    chk = {"lookahead": l5_lookahead_check(df, probe_col=probe, pt_col="minutes")}
    chk["ok"] = bool(chk["lookahead"].get("ok"))
    _write("SOCCER", df, meta, chk)


def build_mlb() -> None:
    con = sqlite3.connect(str(REF_DB))
    long = pd.read_sql_query("SELECT * FROM mlb_gamelog", con)
    con.close()
    long["game_date"] = long["game_date"].astype(str).str[:10]
    long["stat_value"] = pd.to_numeric(long["stat_value"], errors="coerce")
    # pivot prop_norm → columns
    piv = long.pivot_table(
        index=["mlb_player_id", "game_date", "game_id", "player_type", "team_id", "opp_team_id"],
        columns="prop_norm",
        values="stat_value",
        aggfunc="first",
    ).reset_index()
    piv.columns = [str(c).lower().replace(" ", "_") for c in piv.columns]
    piv = piv.rename(
        columns={
            "game_id": "event_id",
            "team_id": "team",
            "opp_team_id": "opponent",
            "mlb_player_id": "player",
        }
    )
    piv["player"] = piv["player"].astype(str)
    piv["player_key"] = piv["player"].map(norm_player)
    piv["event_id"] = piv["event_id"].astype(str)
    piv["home_team"] = ""
    piv["away_team"] = ""
    piv["home_away"] = ""
    piv["phase"] = "REGULAR"
    # PT proxy: plate_appearances / outs_pitched / innings
    pt = None
    for c in ("plate_appearances", "pa", "innings_pitched", "ip", "outs"):
        if c in piv.columns:
            pt = c
            break
    if pt is None:
        piv["pt"] = 1.0  # every pivoted game row counts as appeared
        pt = "pt"
    else:
        piv["pt"] = pd.to_numeric(piv[pt], errors="coerce").fillna(0)
        pt = "pt"
    # choose numeric stat cols
    skip = {
        "mlb_player_id",
        "game_date",
        "event_id",
        "player_type",
        "team",
        "opponent",
        "player",
        "player_key",
        "home_team",
        "away_team",
        "home_away",
        "phase",
        "pt",
    }
    stats = tuple(
        c
        for c in piv.columns
        if c not in skip and pd.api.types.is_numeric_dtype(piv[c])
    )[:20]
    if not stats:
        stats = ("pt",)
    piv = add_rest_b2b(piv)
    piv = add_card_l5_l10(piv, pt_col=pt, stat_cols=stats + (pt,))
    meta = {
        "sport": "MLB",
        "source": str(REF_DB) + "::mlb_gamelog",
        "unit": "game (hitter/pitcher separate via player_type)",
        "note": "Off-season now; build+test; run when returns. Pitcher props = starts only later.",
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date_min": str(piv["game_date"].min()),
        "date_max": str(piv["game_date"].max()),
        "n_hitter": int((piv.get("player_type", "").astype(str).str.lower() == "hitter").sum())
        if "player_type" in piv.columns
        else None,
    }
    probe = stats[0] if stats else "pt"
    chk = {"lookahead": l5_lookahead_check(piv, probe_col=probe, pt_col=pt)}
    chk["ok"] = bool(chk["lookahead"].get("ok"))
    _write("MLB", piv, meta, chk)


def build_golf() -> None:
    path = REPO / "Sports" / "Golf" / "cache" / "golf_round_cache.csv"
    df = pd.read_csv(path)
    df["game_date"] = (
        pd.to_datetime(df.get("round_date", df.get("tournament_date")), errors="coerce")
        .dt.strftime("%Y-%m-%d")
    )
    df["player"] = df.get("player_name", df.get("player_key", "")).astype(str)
    df["player_key"] = df.get("player_key", df["player"].map(norm_player)).astype(str)
    df["player_key"] = df["player_key"].map(norm_player)
    df["event_id"] = (
        df.get("tournament_name", "").astype(str)
        + "|"
        + df.get("round", "").astype(str)
        + "|"
        + df["game_date"].astype(str)
    )
    df["team"] = ""
    df["opponent"] = ""
    df["home_team"] = ""
    df["away_team"] = ""
    df["home_away"] = ""
    df["phase"] = "REGULAR"
    df["rounds"] = 1.0  # PT unit = round played
    for c in ("strokes", "birdies", "bogeys", "pars", "to_par", "holes_played"):
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    stats = tuple(
        c
        for c in ("strokes", "birdies", "bogeys", "pars", "to_par", "holes_played", "rounds")
        if c in df.columns
    )
    df = add_rest_b2b(df)
    df = add_card_l5_l10(df, pt_col="rounds", stat_cols=stats)
    meta = {
        "sport": "GOLF",
        "alias": "PGA",
        "source": str(path),
        "unit": "ROUND",
        "note": "Missed cut → fewer rounds; show n",
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date_min": str(df["game_date"].min()),
        "date_max": str(df["game_date"].max()),
    }
    chk = {"lookahead": l5_lookahead_check(df, probe_col="strokes", pt_col="rounds")}
    chk["ok"] = bool(chk["lookahead"].get("ok"))
    _write("GOLF", df, meta, chk)
    # alias copy for PGA readiness lookups
    alias = OUT_DIR / "pga_player_games.parquet"
    df.to_parquet(alias, index=False)
    (OUT_DIR / "pga_player_games_meta.json").write_text(
        json.dumps({**meta, "alias_of": "GOLF"}, indent=2) + "\n", encoding="utf-8"
    )


def _parse_tennis_score_games(score: str, *, winner: bool) -> tuple[float | None, float | None]:
    """Return (games_won_for_this_player, match_total_games) from Sackmann score.

    Score is always winner-first per set (e.g. '6-2 6-7(1) 6-2').
    """
    s = str(score or "").strip()
    if not s:
        return None, None
    upper = s.upper()
    if any(x in upper for x in ("RET", "W/O", "WO", "DEF", "WALKOVER")):
        return None, None
    won = 0
    lost = 0
    for tok in s.replace(",", " ").split():
        tok = tok.strip()
        if not tok or tok.upper() in {"RET", "W/O", "WO", "DEF"}:
            continue
        # strip tiebreak paren: 7-6(4) → 7-6
        if "(" in tok:
            tok = tok.split("(", 1)[0]
        if "-" not in tok:
            continue
        a_s, b_s = tok.split("-", 1)
        try:
            a = int(a_s)
            b = int(b_s)
        except ValueError:
            continue
        if winner:
            won += a
            lost += b
        else:
            won += b
            lost += a
    total = won + lost
    if total <= 0:
        return None, None
    return float(won), float(total)


def build_tennis() -> None:
    sack = REPO / "Sports" / "Tennis" / "data" / "sackmann"
    frames = []
    for tour, pattern in (("ATP", "atp_matches_*.csv"), ("WTA", "wta_matches_*.csv")):
        for p in sorted(sack.glob(pattern)):
            if "combined" in p.name:
                continue
            t = pd.read_csv(p, low_memory=False)
            t["tour"] = tour
            t["source_file"] = p.name
            frames.append(t)
    if not frames:
        raise SystemExit("no Sackmann tennis CSVs")
    raw = pd.concat(frames, ignore_index=True, sort=False)
    # expand to one row per player per match
    rows = []
    for r in raw.itertuples(index=False):
        d = r._asdict() if hasattr(r, "_asdict") else dict(zip(raw.columns, r))
        gd = str(d.get("tourney_date") or d.get("match_date") or "")[:10]
        if len(gd) == 8 and gd.isdigit():
            gd = f"{gd[:4]}-{gd[4:6]}-{gd[6:8]}"
        mid = str(d.get("match_num") or d.get("match_id") or "")
        tid = str(d.get("tourney_id") or "")
        event = f"{tid}|{mid}|{gd}"
        surface = d.get("surface")
        best_of = d.get("best_of")
        # retirement / walkover
        score = str(d.get("score") or "")
        voidish = any(x in score.upper() for x in ("RET", "W/O", "WO", "DEF", "WALKOVER"))
        # Sackmann uses w_* / l_* (not winner_*)
        for role, pref, opp_pref in (
            ("winner", "w_", "l_"),
            ("loser", "l_", "w_"),
        ):
            name = d.get(f"{role}_name")
            if not name:
                continue
            aces = d.get(f"{pref}ace")
            dfaults = d.get(f"{pref}df")
            sv_gms = d.get(f"{pref}SvGms") or d.get(f"{pref}svgms")
            opp_name = d.get(
                "loser_name" if role == "winner" else "winner_name"
            ) or ""
            gw, mt = (None, None)
            if not voidish:
                gw, mt = _parse_tennis_score_games(score, winner=(role == "winner"))
            rows.append(
                {
                    "game_date": gd,
                    "event_id": event,
                    "player": name,
                    "player_key": norm_player(name),
                    "opponent": opp_name,
                    "team": "",
                    "home_team": "",
                    "away_team": "",
                    "home_away": "",
                    "tour": d.get("tour"),
                    "surface": surface,
                    "best_of": best_of,
                    "result_role": role,
                    "aces": pd.to_numeric(aces, errors="coerce"),
                    "double_faults": pd.to_numeric(dfaults, errors="coerce"),
                    "service_games": pd.to_numeric(sv_gms, errors="coerce"),
                    "games_won": gw,
                    "match_total_games": mt,
                    "matches": 0.0 if voidish else 1.0,
                    "void_match": int(voidish),
                    "phase": "REGULAR",
                    "score": score,
                }
            )
    df = pd.DataFrame(rows)
    df = df[df["game_date"].astype(str).str.len() >= 8].copy()
    stats = (
        "aces",
        "double_faults",
        "service_games",
        "games_won",
        "match_total_games",
        "matches",
    )
    df = add_rest_b2b(df)
    # unit = MATCHES; void/ret → matches=0 counts as DNP-like for L5
    df = add_card_l5_l10(df, pt_col="matches", stat_cols=stats)
    meta = {
        "sport": "TENNIS",
        "source": str(sack),
        "unit": "MATCH",
        "note": "Retirements/walkovers VOID (matches=0); games_won/match_total from score",
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date_min": str(df["game_date"].min()),
        "date_max": str(df["game_date"].max()),
        "n_void": int(df["void_match"].sum()),
    }
    chk = {"lookahead": l5_lookahead_check(df, probe_col="aces", pt_col="matches")}
    chk["ok"] = bool(chk["lookahead"].get("ok"))
    _write("TENNIS", df, meta, chk)


def build_cfb() -> None:
    """CFB from espn_boxscore_rows / CSV cache (same shape as NFL)."""
    path = REPO / "Sports" / "CFB" / "data" / "cache" / "cfb_boxscore_cache.csv"
    rows: list[dict] = []
    src = "csv"
    try:
        from scripts.espn_boxscore_cache import load_boxscore_cache

        rows, src = load_boxscore_cache("cfb", str(path))
    except Exception as e:
        print(f"  [CFB] DB load failed ({e})")
    if rows:
        raw = pd.DataFrame(rows)
    elif path.exists():
        raw = pd.read_csv(path)
        src = "csv"
    else:
        raise SystemExit("no CFB ESPN box rows")
    df = raw.copy()
    gd = df["game_date"].astype(str)
    df["game_date"] = gd.map(
        lambda x: f"{x[:4]}-{x[4:6]}-{x[6:8]}"
        if len(str(x)) == 8 and str(x).isdigit()
        else str(x)[:10]
    )
    df["player"] = df.get("player_norm", df.get("player", "")).astype(str)
    df["player_key"] = df["player"].map(norm_player)
    df["team"] = df.get("team_id", df.get("team", "")).astype(str)
    df["opponent"] = df.get("opp_team_abbr", df.get("opponent", "")).astype(str)
    df["event_id"] = df["event_id"].astype(str)
    df["home_team"] = ""
    df["away_team"] = ""
    df["home_away"] = ""
    df["minutes"] = pd.to_numeric(df.get("MIN", df.get("minutes")), errors="coerce")
    for out_c, src_col in {
        "pass_yds": "PASS_YDS",
        "rush_yds": "RUSH_YDS",
        "rec_yds": "REC_YDS",
        "rec": "REC",
        "rush_att": "RUSH_ATT",
        "pass_att": "PASS_ATT",
        "pass_td": "PASS_TD",
        "rush_td": "RUSH_TD",
        "rec_td": "REC_TD",
        "kick_pts": "KICK_PTS",
    }.items():
        df[out_c] = pd.to_numeric(df.get(src_col, df.get(out_c)), errors="coerce")
    # Drop raw mixed-type ESPN columns that break parquet
    keep = {
        "game_date",
        "event_id",
        "player",
        "player_key",
        "team",
        "opponent",
        "home_team",
        "away_team",
        "home_away",
        "minutes",
        "phase",
        "pass_yds",
        "rush_yds",
        "rec_yds",
        "rec",
        "rush_att",
        "pass_att",
        "pass_td",
        "rush_td",
        "rec_td",
        "kick_pts",
    }
    df = df[[c for c in df.columns if c in keep]].copy()
    df["phase"] = "REGULAR"
    stats = (
        "pass_yds",
        "rush_yds",
        "rec_yds",
        "rec",
        "rush_att",
        "pass_att",
        "pass_td",
        "rush_td",
        "rec_td",
        "kick_pts",
        "minutes",
    )
    df = add_rest_b2b(df)
    df = add_card_l5_l10(df, pt_col="minutes", stat_cols=stats)
    meta = {
        "sport": "CFB",
        "source": f"espn_boxscore_rows:{src}",
        "unit": "game (MIN as PT)",
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "date_min": str(df["game_date"].min()),
        "date_max": str(df["game_date"].max()),
    }
    chk = {"lookahead": l5_lookahead_check(df, probe_col="pass_yds", pt_col="minutes")}
    chk["ok"] = bool(chk["lookahead"].get("ok"))
    _write("CFB", df, meta, chk)


BUILDERS = {
    "NFL": build_nfl,
    "CFB": build_cfb,
    "CBB": build_cbb,
    "WCBB": build_wcbb,
    "SOCCER": build_soccer,
    "MLB": build_mlb,
    "GOLF": build_golf,
    "PGA": build_golf,
    "TENNIS": build_tennis,
}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--sports",
        default="NFL,CBB,WCBB,SOCCER,MLB,GOLF,TENNIS",
        help="Comma list",
    )
    args = ap.parse_args()
    sports = [s.strip().upper() for s in args.sports.split(",") if s.strip()]
    # dedupe PGA/GOLF
    seen = set()
    ordered = []
    for s in sports:
        key = "GOLF" if s in {"GOLF", "PGA"} else s
        if key in seen:
            continue
        seen.add(key)
        ordered.append(s if s != "PGA" else "GOLF")
    for s in ordered:
        fn = BUILDERS.get(s)
        if not fn:
            print(f"skip unknown {s}")
            continue
        print(f"=== building {s} ===")
        fn()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
