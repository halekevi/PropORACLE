#!/usr/bin/env python3
"""Fill graded NO_DATA / PENDING / blank actuals from ESPN boxes + game logs.

Sources:
  NHL/soccer — data/cache/proporacle_ref.db (ESPN via build_boxscore_ref)
  NFL — Sports/NFL/data/cache/nfl_boxscore_cache.csv (ESPN), else game_logs parquet
  Tennis — outputs/<date>/actuals_tennis_*.csv (ESPN scoreboard) + game_logs
  Golf — data/game_logs/golf_player_games.parquet

Rewrites graded xlsx in place (backup .bak_nodata once).

  py -3.14 scripts/build_boxscore_ref.py --backfill --days 14 --sports nhl soccer
  py -3.14 scripts/refresh_football_box_cache.py --league nfl --days 21
  py -3.14 scripts/fetch_tennis_actuals.py --date YYYY-MM-DD --output outputs/YYYY-MM-DD/actuals_tennis_YYYY-MM-DD.csv --force
  py -3.14 scripts/backfill_graded_nodata_from_espn.py --sports NHL,SOCCER,NFL,TENNIS,GOLF
"""
from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
from utils.game_log_windows import norm_player  # noqa: E402

REF = REPO / "data" / "cache" / "proporacle_ref.db"
OUT = REPO / "outputs"
REPORTS = REPO / "data" / "reports"
LOG_DIR = REPO / "data" / "game_logs"
NFL_CACHE = REPO / "Sports" / "NFL" / "data" / "cache" / "nfl_boxscore_cache.csv"

NHL_PROP = {
    "shots_on_goal": "shots_on_goal",
    "shots on goal": "shots_on_goal",
    "sog": "shots_on_goal",
    "goals": "goals",
    "assists": "assists",
    "points": "points",
    "hits": "hits",
    "blocked_shots": "blocked_shots",
    "blocked shots": "blocked_shots",
    "faceoffs_won": "faceoffs_won",
    "faceoffs won": "faceoffs_won",
    "plus/minus": "plus_minus",
    "saves": "saves",
    "goalie saves": "saves",
    "goalie_saves": "saves",
    "time on ice": "toi",
    "toi": "toi",
}

# ESPN soccer table uses short names
SOCCER_PROP = {
    "shots": "sh",
    "shots on target": "sog",
    "sot": "sog",
    "goals": "g",
    "assists": "a",
    "fouls": "fc",
    "passes": "pa",
    "passes attempted": "pa",
    "tackles": "tk",
    "goalie saves": "sv",
    "saves": "sv",
}

NFL_PROP = {
    "receptions": "REC",
    "receiving yards": "REC_YDS",
    "receiving_yards": "REC_YDS",
    "rushing yards": "RUSH_YDS",
    "rushing_yards": "RUSH_YDS",
    "passing yards": "PASS_YDS",
    "passing_yards": "PASS_YDS",
    "rush attempts": "RUSH_ATT",
    "rushing attempts": "RUSH_ATT",
    "pass attempts": "PASS_ATT",
    "passing attempts": "PASS_ATT",
    "kicking points": "KICK_PTS",
    "kicking_points": "KICK_PTS",
}

TENNIS_PROP = {
    "aces": "aces",
    "double faults": "double_faults",
    "double_faults": "double_faults",
    "total games": "match_total_games",
    "total games won": "games_won",
    "games won": "games_won",
    "total sets": "sets_won",
    "sets won": "sets_won",
}

GOLF_PROP = {
    "strokes": "strokes",
    "birdies": "birdies",
    "bogeys": "bogeys",
    "birdies or better": "birdies",
}


def _grade(side: str, line: float, actual: float) -> str:
    s = str(side or "OVER").upper()
    if s.startswith("U"):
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


def _ymd(v) -> str:
    s = str(v or "").strip()
    return s[:10] if len(s) >= 10 and s[4] == "-" else ""


def _load_multi_index(df: pd.DataFrame, player_col: str = "player") -> dict[str, list[dict]]:
    """player_key -> list of game dicts (sorted by date)."""
    out: dict[str, list[dict]] = {}
    if df.empty:
        return out
    for r in df.itertuples(index=False):
        pk = norm_player(getattr(r, player_col, ""))
        gd = _ymd(getattr(r, "game_date", ""))
        if not pk or not gd:
            continue
        rec = {c: getattr(r, c, None) for c in df.columns}
        rec["game_date"] = gd
        out.setdefault(pk, []).append(rec)
    for pk in out:
        out[pk].sort(key=lambda x: x["game_date"])
    return out


def _pick_game(
    games: list[dict],
    anchor: str,
    *,
    window: int = 3,
    opponent: str | None = None,
) -> dict | None:
    if not games or not anchor:
        return None
    a = date.fromisoformat(anchor)
    cands = []
    for g in games:
        try:
            gd = date.fromisoformat(g["game_date"])
        except ValueError:
            continue
        delta = abs((gd - a).days)
        if delta > window:
            continue
        cands.append((delta, g))
    if not cands:
        return None
    if opponent:
        opp = norm_player(opponent)
        for delta, g in sorted(cands, key=lambda x: x[0]):
            blob = " ".join(
                str(g.get(k) or "")
                for k in ("opponent", "opp_team", "home_team", "away_team", "team")
            )
            if opp and opp in norm_player(blob):
                return g
    return sorted(cands, key=lambda x: x[0])[0][1]


def _load_nhl_index() -> dict[str, list[dict]]:
    if not REF.exists():
        return {}
    con = sqlite3.connect(str(REF))
    df = pd.read_sql_query("SELECT * FROM nhl", con)
    con.close()
    return _load_multi_index(df)


def _load_soccer_index() -> dict[str, list[dict]]:
    if not REF.exists():
        return {}
    con = sqlite3.connect(str(REF))
    df = pd.read_sql_query("SELECT * FROM soccer", con)
    con.close()
    return _load_multi_index(df)


def _norm_game_date(v) -> str:
    s = str(v or "").strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s[:10] if len(s) >= 10 else ""


def _load_nfl_index() -> dict[str, list[dict]]:
    """Prefer proporacle_ref.db espn_boxscore_rows (CSV is stale backfill only)."""
    rows: list[dict] = []
    try:
        from scripts.espn_boxscore_cache import load_boxscore_cache

        rows, src = load_boxscore_cache("nfl", str(NFL_CACHE))
        print(f"  NFL cache source={src} rows={len(rows)}", flush=True)
    except Exception as e:
        print(f"  NFL DB load failed: {e}", flush=True)
    if not rows and NFL_CACHE.exists():
        df = pd.read_csv(NFL_CACHE, low_memory=False)
        rows = df.to_dict("records")
    if not rows:
        p = LOG_DIR / "nfl_player_games.parquet"
        if p.exists():
            return _load_multi_index(pd.read_parquet(p))
        return {}
    # flatten payloads → multi index
    by: dict[str, list[dict]] = {}
    for rec in rows:
        gd = _norm_game_date(rec.get("game_date"))
        name = rec.get("player") or rec.get("player_norm") or ""
        pk = norm_player(name)
        if not pk or not gd:
            continue
        item = dict(rec)
        item["game_date"] = gd
        item["player"] = name
        # lowercase aliases for prop map fallback
        for k, v in list(item.items()):
            if isinstance(k, str) and k.isupper():
                item[k.lower()] = v
        by.setdefault(pk, []).append(item)
    for pk in by:
        by[pk].sort(key=lambda x: x["game_date"])
    return by


def _load_tennis_index() -> dict[str, list[dict]]:
    """Prefer ESPN actuals CSVs (per slate); fall back to game_logs."""
    by_player: dict[str, list[dict]] = {}
    for f in sorted(OUT.glob("*/actuals_tennis_*.csv")):
        try:
            df = pd.read_csv(f)
        except Exception:
            continue
        gd = f.parent.name
        if "player" not in df.columns or "prop_type" not in df.columns:
            continue
        for r in df.itertuples(index=False):
            pk = norm_player(getattr(r, "player", ""))
            if not pk:
                continue
            prop = str(getattr(r, "prop_type", "")).lower().strip().replace(" ", "_")
            act = getattr(r, "actual", None)
            try:
                act_f = float(act)
            except (TypeError, ValueError):
                continue
            # store as one row per player-date with prop columns
            bucket = None
            for existing in by_player.get(pk, []):
                if existing.get("game_date") == gd:
                    bucket = existing
                    break
            if bucket is None:
                bucket = {"game_date": gd, "player": getattr(r, "player", "")}
                by_player.setdefault(pk, []).append(bucket)
            bucket[prop] = act_f
            # aliases
            if prop == "games_won":
                bucket["games_won"] = act_f
            if prop in {"match_total_games", "total_games"}:
                bucket["match_total_games"] = act_f
            if prop in {"double_faults", "double faults"}:
                bucket["double_faults"] = act_f
            if prop in {"sets_won", "sets won"}:
                bucket["sets_won"] = act_f
    # game log fallback for aces/DF only
    p = LOG_DIR / "tennis_player_games.parquet"
    if p.exists():
        df = pd.read_parquet(p)
        for r in df.itertuples(index=False):
            pk = getattr(r, "player_key", "") or norm_player(getattr(r, "player", ""))
            gd = _ymd(getattr(r, "game_date", ""))
            if not pk or not gd:
                continue
            # skip if ESPN actuals already cover this date
            have = any(x.get("game_date") == gd for x in by_player.get(pk, []))
            if have:
                continue
            rec = {c: getattr(r, c, None) for c in df.columns}
            rec["game_date"] = gd
            by_player.setdefault(pk, []).append(rec)
    for pk in by_player:
        by_player[pk].sort(key=lambda x: x["game_date"])
    return by_player


def _load_golf_index() -> dict[str, list[dict]]:
    p = LOG_DIR / "golf_player_games.parquet"
    if not p.exists():
        p = LOG_DIR / "pga_player_games.parquet"
    if not p.exists():
        return {}
    return _load_multi_index(pd.read_parquet(p))


def _participation_ok(
    rec: dict,
    pt_col: str | None,
    *,
    sport: str,
) -> tuple[bool, float | None, str]:
    """Return (played, pt_value, reason).

    played=True only with positive participation evidence.
    reason: ok | dnp_zero | no_pt_evidence
    """
    sp = sport.upper()
    # Tennis: require a finished match row — never treat a lone 0 ace/DF as played.
    if sp == "TENNIS":
        m = pd.to_numeric(rec.get("matches"), errors="coerce")
        if pd.notna(m) and float(m) > 0:
            return True, float(m), "ok"
        if pd.notna(m) and float(m) <= 0:
            return False, float(m), "dnp_zero"
        score = str(rec.get("score") or "").strip()
        if score and score.lower() not in {"nan", "none", ""}:
            return True, 1.0, "ok"
        # ESPN actuals CSV emits one row per completed match prop — presence of
        # games_won / match_total_games (including 0) with a source date counts.
        for k in ("games_won", "match_total_games", "sets_won"):
            if k in rec and rec.get(k) is not None and not (
                isinstance(rec.get(k), float) and pd.isna(rec.get(k))
            ):
                return True, 1.0, "ok"
        return False, None, "no_pt_evidence"

    # Golf: rounds played
    if sp == "GOLF":
        for k in (pt_col, "rounds", "strokes"):
            if not k:
                continue
            v = pd.to_numeric(rec.get(k), errors="coerce")
            if pd.notna(v) and float(v) > 0:
                return True, float(v), "ok"
            if pd.notna(v) and float(v) <= 0:
                return False, float(v), "dnp_zero"
        return False, None, "no_pt_evidence"

    # Team sports: require PT column > 0. Explicit 0 = DNP. Null = no evidence.
    cols = []
    if pt_col:
        cols.append(pt_col)
    # common aliases
    cols.extend(["toi", "minutes", "minutes_played", "MIN", "min"])
    seen = set()
    found_zero = False
    for c in cols:
        if not c or c in seen or c not in rec:
            continue
        seen.add(c)
        v = pd.to_numeric(rec.get(c), errors="coerce")
        if pd.isna(v):
            continue
        if float(v) > 0:
            return True, float(v), "ok"
        found_zero = True
    if found_zero:
        return False, 0.0, "dnp_zero"
    return False, None, "no_pt_evidence"


def _needs_fill(row: pd.Series) -> bool:
    res = str(row.get("result") or row.get("leg_result") or row.get("grade") or "").upper()
    reason = str(row.get("reason") or row.get("void_reason_grade") or "").upper()
    act = row.get("actual") if "actual" in row.index else row.get("actual_value")
    act_nan = act is None or (isinstance(act, float) and pd.isna(act)) or str(act).lower() in {
        "",
        "nan",
        "none",
    }
    if res in {"PENDING"}:
        return True
    if res == "VOID" and (
        "NO_DATA" in reason or "NO_ACTUAL" in reason or act_nan or reason in {"", "NAN", "NONE"}
    ):
        return True
    if act_nan and res in {"", "NAN", "NONE"}:
        return True
    return False


def _read_graded(path: Path) -> tuple[pd.DataFrame, str | None]:
    """Return (df, sheet_name_or_None). NFL uses Box Raw."""
    try:
        xl = pd.ExcelFile(path)
    except Exception as e:
        raise RuntimeError(str(e)) from e
    if "Box Raw" in xl.sheet_names:
        df = pd.read_excel(path, sheet_name="Box Raw")
        # header may be first data row if unnamed
        if "player" not in df.columns and len(df.columns) and str(df.iloc[0, 0]).lower() == "player":
            df.columns = [str(c).strip() for c in df.iloc[0].tolist()]
            df = df.iloc[1:].reset_index(drop=True)
        return df, "Box Raw"
    return pd.read_excel(path), None


def _write_graded(path: Path, df: pd.DataFrame, sheet: str | None) -> None:
    bak = path.with_suffix(path.suffix + ".bak_nodata")
    if not bak.exists():
        shutil.copy2(path, bak)
    if sheet is None:
        df.to_excel(path, index=False)
        return
    # preserve other sheets
    xl = pd.ExcelFile(path if not bak.exists() else bak)
    frames = {}
    for s in xl.sheet_names:
        if s == sheet:
            frames[s] = df
        else:
            frames[s] = pd.read_excel(bak if bak.exists() else path, sheet_name=s)
    with pd.ExcelWriter(path, engine="openpyxl") as w:
        for s, f in frames.items():
            f.to_excel(w, sheet_name=s, index=False)


def backfill_file(
    path: Path,
    sport: str,
    index: dict[str, list[dict]],
    prop_map: dict,
    pt_col: str | None,
    *,
    window: int = 3,
) -> dict:
    try:
        df, sheet = _read_graded(path)
    except Exception as e:
        return {"file": str(path), "error": str(e)}
    if df.empty:
        return {"file": str(path), "rows": 0, "filled": 0, "still_nodata": 0}

    # normalize prop col
    if "prop_type" not in df.columns and "prop_type_norm" in df.columns:
        df = df.copy()
        df["prop_type"] = df["prop_type_norm"]

    result_col = next((c for c in ("result", "leg_result", "grade") if c in df.columns), None)
    if not result_col:
        return {"file": str(path), "error": "no result col", "sheet": sheet}
    actual_col = "actual" if "actual" in df.columns else (
        "actual_value" if "actual_value" in df.columns else None
    )
    if actual_col is None:
        df["actual"] = pd.NA
        actual_col = "actual"
    if "reason" not in df.columns:
        df["reason"] = ""
    else:
        df["reason"] = df["reason"].astype(object)
    if "void_reason_grade" in df.columns:
        df["void_reason_grade"] = df["void_reason_grade"].astype(object)
    if "actual_source" not in df.columns:
        df["actual_source"] = ""
    else:
        df["actual_source"] = df["actual_source"].astype(object)
    if result_col:
        df[result_col] = df[result_col].astype(object)
    if actual_col:
        df[actual_col] = pd.to_numeric(df[actual_col], errors="coerce")
    if "pt_evidence" not in df.columns:
        df["pt_evidence"] = pd.NA
    df["pt_evidence"] = df["pt_evidence"].astype(object)

    filled = 0
    dnp_void = 0
    still = 0
    before_void = int((df[result_col].astype(str).str.upper() == "VOID").sum())
    folder_date = path.parent.name

    for i, r in df.iterrows():
        if not _needs_fill(r):
            continue
        player = r.get("player") or r.get("player_name")
        if player is None or (isinstance(player, float) and pd.isna(player)) or not str(player).strip():
            still += 1
            continue
        prop = str(r.get("prop_type") or r.get("prop") or "").lower().strip()
        gd = _ymd(r.get("game_date")) or folder_date
        line = pd.to_numeric(r.get("line"), errors="coerce")
        side = str(r.get("direction") or r.get("bet_direction") or "OVER")
        stat = prop_map.get(prop) or prop_map.get(prop.replace(" ", "_"))
        if not stat or pd.isna(line):
            still += 1
            continue
        pk = norm_player(player)
        games = index.get(pk) or []
        opp = r.get("opponent") or r.get("opp_team")
        rec = _pick_game(games, gd, window=window, opponent=str(opp) if opp is not None else None)
        if rec is None:
            still += 1
            continue
        # Participation required (Matthews fake-zero rule): fill only when ESPN
        # shows the player played. Null PT / no match row → stay VOID/PENDING, never write 0.
        played, pt_val, play_reason = _participation_ok(rec, pt_col, sport=sport)
        if not played:
            if play_reason == "dnp_zero":
                df.at[i, result_col] = "VOID"
                df.at[i, "reason"] = "DNP_ZERO_ESPN"
                if "void_reason_grade" in df.columns:
                    df.at[i, "void_reason_grade"] = "DNP_ZERO_ESPN"
                df.at[i, "actual_source"] = "espn_box_dnp"
                dnp_void += 1
            else:
                # no positive PT evidence — do not invent a grade
                still += 1
            continue
        if stat not in rec or rec.get(stat) is None or (
            isinstance(rec.get(stat), float) and pd.isna(rec.get(stat))
        ):
            still += 1
            continue
        try:
            actual = float(rec[stat])
        except (TypeError, ValueError):
            still += 1
            continue
        grade = _grade(side, float(line), actual)
        df.at[i, actual_col] = actual
        df.at[i, result_col] = grade
        df.at[i, "reason"] = ""
        if "void_reason_grade" in df.columns:
            df.at[i, "void_reason_grade"] = ""
        df.at[i, "actual_source"] = "espn_box_backfill"
        df.at[i, "pt_evidence"] = pt_val
        if "game_date" in df.columns and (not _ymd(r.get("game_date"))):
            df.at[i, "game_date"] = rec.get("game_date")
        filled += 1

    after_void = int((df[result_col].astype(str).str.upper() == "VOID").sum())
    _write_graded(path, df, sheet)
    return {
        "file": str(path),
        "sheet": sheet,
        "rows": int(len(df)),
        "filled": filled,
        "dnp_void_marked": dnp_void,
        "still_nodata": still,
        "void_before": before_void,
        "void_after": after_void,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sports", default="NHL,SOCCER,NFL,TENNIS,GOLF")
    ap.add_argument("--limit-files", type=int, default=12)
    ap.add_argument("--window", type=int, default=3, help="±days around folder/game_date")
    args = ap.parse_args()
    sports = [s.strip().upper() for s in args.sports.split(",") if s.strip()]
    REPORTS.mkdir(parents=True, exist_ok=True)

    print("loading indexes…", flush=True)
    loaders = {
        "NHL": (_load_nhl_index, NHL_PROP, "toi"),
        "SOCCER": (_load_soccer_index, SOCCER_PROP, "minutes_played"),
        "NFL": (_load_nfl_index, NFL_PROP, "MIN"),
        "TENNIS": (_load_tennis_index, TENNIS_PROP, None),
        "GOLF": (_load_golf_index, GOLF_PROP, None),
    }
    report = {
        "pulled_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window_days": args.window,
        "sports": {},
    }
    for sp in sports:
        loader, pmap, pt = loaders[sp]
        idx = loader()
        print(f"=== {sp} players={len(idx)} ===", flush=True)
        files = sorted(
            OUT.glob(f"*/graded_{sp.lower()}_*.xlsx"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )[: args.limit_files]
        results = []
        for f in files:
            r = backfill_file(f, sp, idx, pmap, pt, window=args.window)
            results.append(r)
            print(
                f"  {f.parent.name}: filled={r.get('filled')} "
                f"void {r.get('void_before')}→{r.get('void_after')} "
                f"still={r.get('still_nodata')} err={r.get('error')}",
                flush=True,
            )
        report["sports"][sp] = {
            "index_players": len(idx),
            "files": results,
            "filled_total": sum(int(x.get("filled") or 0) for x in results),
            "void_before": sum(int(x.get("void_before") or 0) for x in results),
            "void_after": sum(int(x.get("void_after") or 0) for x in results),
        }

    out = REPORTS / "backfill_graded_nodata_from_espn.json"
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    lines = ["# Graded NO_DATA backfill from ESPN / game logs", ""]
    for sp, d in report["sports"].items():
        lines.append(f"## {sp}")
        lines.append(
            f"- Filled **{d['filled_total']}** legs · VOID {d['void_before']} → {d['void_after']}"
        )
        lines.append(f"- Index players: {d['index_players']}")
        lines.append("")
    md = REPORTS / "backfill_graded_nodata_from_espn.md"
    md.write_text("\n".join(lines), encoding="utf-8")
    print(f"Wrote {md}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
