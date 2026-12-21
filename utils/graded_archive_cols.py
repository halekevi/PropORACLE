"""Pregame Step 8 context carried into graded workbooks and graded_props JSON.

Every value here is known before tip. Graded ``edge`` / ``margin`` are outcome
fields and are not part of this set.

Sources, in order:
  1. Step 8 columns already on the slate row (per-sport aliases below).
  2. G1..G10 game tape on the row (l10_std / l10_median when no column exists).
  3. ``data/cache/game_lines.db`` for game total / spread / implied team total / home-away.
  4. ``data/line_history.db`` for the first and last PrizePicks line before start.
  5. ``data/cache/proporacle_ref.db`` box scores for minutes (NHL: TOI) over the last
     3 / 10 games before the slate date -> min_l3, min_l10, min_trend (L3 - L10), min_cv.

Lookups are read-only and soft: a missing DB or schema leaves the column blank.
"""
from __future__ import annotations

import re
import sqlite3
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd

_REPO_ROOT = Path(__file__).resolve().parents[1]

ARCHIVE_COLS: tuple[str, ...] = (
    "standard_line",
    "season_hit_rate",
    "season_avg",
    "season_games",
    "cv_pct",
    "l10_std",
    "l10_median",
    "l5_avg",
    "l10_avg",
    "open_line",
    "last_pregame_line",
    "projection",
    "game_total",
    "spread",
    "implied_team_total",
    "home_away",
    "proj_minutes",
    "min_l3",
    "min_l10",
    "min_trend",
    "min_cv",
    "star_out",
    "facilitator_out",
    "h2h_n",
    "h2h_avg",
    "h2h_hr",
)

# First non-blank alias wins. Canonical name is always tried first.
ALIASES: dict[str, tuple[str, ...]] = {
    "standard_line": ("Standard Line", "standard_line_pp"),
    "season_hit_rate": ("Season Hit%", "hr_season", "season_hit_pct_over"),
    "season_avg": ("Intel Season Avg", "Season Avg", "avg_season", "stat_season_avg"),
    "season_games": ("Season GP", "sample_season", "Current Season RS N", "Games Played", "games_played"),
    "cv_pct": ("CV%", "cv"),
    "l10_std": ("distribution_std", "Distribution Std"),
    "l10_median": (),
    "l5_avg": ("Intel L5 Avg", "Last 5 Avg", "L5 Avg", "last5_avg", "avg_L5", "stat_last5_avg"),
    "l10_avg": ("Intel L10 Avg", "Last 10 Avg", "avg_L10", "stat_last10_avg"),
    "open_line": ("Open Line",),
    "last_pregame_line": (),
    "projection": ("Projection", "proj_mu"),
    "game_total": ("Game Total", "Game O/U"),
    "spread": ("Spread",),
    "implied_team_total": (),
    "home_away": ("Home/Away",),
    "proj_minutes": ("Expected Snaps",),
    "min_l3": ("min_last3_avg",),
    "min_l10": ("min_last10_avg", "minutes_mean_L10", "toi_avg_L10"),
    "min_trend": (),
    "min_cv": (),
    "star_out": ("team_star_out",),
    "facilitator_out": ("key_facilitator_out",),
    "h2h_n": ("H2H Games", "h2h_games"),
    "h2h_avg": ("H2H Avg",),
    "h2h_hr": ("H2H Over%", "h2h_over_rate"),
}

_TEXT_COLS = frozenset({"home_away"})

GAME_LINE_SPORTS = frozenset({"NBA", "WNBA", "NHL", "CBB", "WCBB", "MLB", "SOCCER", "NFL", "CFB"})

_TEAM_ALIAS = {
    "BRK": "BKN",
    "GS": "GSW",
    "NY": "NYK",
    "NO": "NOP",
    "PHO": "PHX",
    "SA": "SAS",
    "WSH": "WAS",
    "UTAH": "UTA",
}


def _blank(v) -> bool:
    if v is None:
        return True
    if isinstance(v, float) and np.isnan(v):
        return True
    s = str(v).strip()
    return s in ("", "nan", "NaN", "None", "—", "-")


def _first_col(df: pd.DataFrame, names: Iterable[str]) -> str | None:
    lower = {str(c).strip().lower(): c for c in df.columns}
    for n in names:
        if n in df.columns:
            return n
        hit = lower.get(str(n).strip().lower())
        if hit is not None:
            return hit
    return None


def _canon_team(v) -> str:
    s = str(v or "").strip().upper()
    if "/" in s:
        s = s.split("/")[0]
    return _TEAM_ALIAS.get(s, s)


def _norm_player(v) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(v or "").lower())


def _norm_prop(sport: str, v) -> str:
    try:
        from utils.prop_norm import canon_prop

        c = canon_prop(sport, v)
        if c:
            return str(c)
    except Exception:
        pass
    return re.sub(r"[^a-z0-9]+", "", str(v or "").lower())


def _norm_pick(v) -> str:
    s = str(v or "").strip().lower()
    if s.startswith("gob"):
        return "goblin"
    if s.startswith("dem"):
        return "demon"
    return "standard"


def _sport_variants(sport: str) -> tuple[str, str, str]:
    # Exact-case IN (...) keeps sqlite on the (sport, ...) index; UPPER() scans the table.
    return (sport, sport.upper(), sport.title())


def _fill_from_aliases(out: pd.DataFrame) -> None:
    for key in ARCHIVE_COLS:
        names = (key,) + ALIASES.get(key, ())
        vals = pd.Series([np.nan] * len(out), index=out.index, dtype=object)
        for n in names:
            c = _first_col(out, (n,))
            if c is None:
                continue
            src = out[c]
            take = vals.map(_blank) & ~src.map(_blank)
            if take.any():
                vals.loc[take] = src.loc[take]
        if key in _TEXT_COLS:
            out[key] = vals.map(lambda v: "" if _blank(v) else str(v).strip().upper())
        else:
            out[key] = pd.to_numeric(vals, errors="coerce")


def _fill_from_tape(out: pd.DataFrame) -> None:
    gcols = [c for c in (f"G{i}" for i in range(1, 11)) if c in out.columns]
    if len(gcols) < 5:
        return
    tape = out[gcols].apply(pd.to_numeric, errors="coerce")
    enough = tape.notna().sum(axis=1) >= 5
    std = tape.std(axis=1, skipna=True).where(enough)
    med = tape.median(axis=1, skipna=True).where(enough)
    out["l10_std"] = out["l10_std"].where(out["l10_std"].notna(), std)
    out["l10_median"] = out["l10_median"].where(out["l10_median"].notna(), med)


def _home_away_from_flag(out: pd.DataFrame) -> None:
    c = _first_col(out, ("is_home",))
    if c is None:
        return
    flag = pd.to_numeric(out[c], errors="coerce")
    derived = flag.map(lambda v: "HOME" if v == 1 else ("AWAY" if v == 0 else ""))
    need = out["home_away"].eq("")
    out.loc[need, "home_away"] = derived.loc[need]


def _fill_game_lines(out: pd.DataFrame, sport: str, date_str: str, repo_root: Path) -> None:
    if sport not in GAME_LINE_SPORTS or not date_str:
        return
    db = repo_root / "data" / "cache" / "game_lines.db"
    if not db.exists():
        return
    team_c = _first_col(out, ("team", "Team"))
    if team_c is None:
        return
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            gl = pd.read_sql_query(
                "SELECT home_team, away_team, spread, total FROM game_lines "
                "WHERE sport IN (?, ?, ?) AND game_date = ?",
                con,
                params=(*_sport_variants(sport), date_str),
            )
        finally:
            con.close()
    except Exception:
        return
    if gl.empty:
        return
    lut: dict[str, tuple[float, float, str]] = {}
    for r in gl.itertuples(index=False):
        total = pd.to_numeric(r.total, errors="coerce")
        home_spread = pd.to_numeric(r.spread, errors="coerce")
        # game_lines.spread is the home team's line (negative = home favored).
        lut[_canon_team(r.home_team)] = (total, home_spread, "HOME")
        lut[_canon_team(r.away_team)] = (total, -home_spread if pd.notna(home_spread) else np.nan, "AWAY")
    teams = out[team_c].map(_canon_team)
    hit = teams.map(lambda t: lut.get(t))
    tot = hit.map(lambda h: h[0] if h else np.nan)
    spr = hit.map(lambda h: h[1] if h else np.nan)
    ha = hit.map(lambda h: h[2] if h else "")
    out["game_total"] = out["game_total"].where(out["game_total"].notna(), pd.to_numeric(tot, errors="coerce"))
    out["spread"] = out["spread"].where(out["spread"].notna(), pd.to_numeric(spr, errors="coerce"))
    out.loc[out["home_away"].eq(""), "home_away"] = ha.loc[out["home_away"].eq("")]
    itt = out["game_total"] / 2.0 - out["spread"] / 2.0
    out["implied_team_total"] = out["implied_team_total"].where(out["implied_team_total"].notna(), itt)


def _fill_line_history(out: pd.DataFrame, sport: str, date_str: str, repo_root: Path) -> None:
    if not date_str:
        return
    db = repo_root / "data" / "line_history.db"
    if not db.exists():
        return
    player_c = _first_col(out, ("player", "Player"))
    prop_c = _first_col(out, ("prop_type_norm", "prop_type", "Prop", "prop"))
    pick_c = _first_col(out, ("pick_type", "Pick Type"))
    if player_c is None or prop_c is None:
        return
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            cols = {r[1] for r in con.execute("PRAGMA table_info(line_history)")}
            std_sel = "standard_line" if "standard_line" in cols else "NULL AS standard_line"
            hist = pd.read_sql_query(
                f"SELECT player, prop_type, pick_type, line, {std_sel}, fetched_at, start_time "
                "FROM line_history WHERE sport IN (?, ?, ?) AND game_date = ?",
                con,
                params=(*_sport_variants(sport), date_str),
            )
        finally:
            con.close()
    except Exception:
        return
    if hist.empty:
        return
    hist["line"] = pd.to_numeric(hist["line"], errors="coerce")
    hist = hist.dropna(subset=["line"])
    fetched = pd.to_datetime(hist["fetched_at"], utc=True, errors="coerce")
    start = pd.to_datetime(hist["start_time"], utc=True, errors="coerce")
    pregame = start.isna() | fetched.isna() | (fetched < start)
    hist = hist.loc[pregame].assign(_ts=fetched.loc[pregame]).sort_values("_ts", kind="stable")
    if hist.empty:
        return
    hist["_k"] = list(
        zip(
            hist["player"].map(_norm_player),
            hist["prop_type"].map(lambda p: _norm_prop(sport, p)),
            hist["pick_type"].map(_norm_pick),
        )
    )
    grp = hist.groupby("_k", sort=False)["line"]
    first = grp.first().to_dict()
    last = grp.last().to_dict()
    picks = out[pick_c].map(_norm_pick) if pick_c else pd.Series("standard", index=out.index)
    keys = list(
        zip(
            out[player_c].map(_norm_player),
            out[prop_c].map(lambda p: _norm_prop(sport, p)),
            picks,
        )
    )
    open_h = pd.Series([first.get(k, np.nan) for k in keys], index=out.index, dtype=float)
    last_h = pd.Series([last.get(k, np.nan) for k in keys], index=out.index, dtype=float)
    out["open_line"] = out["open_line"].where(out["open_line"].notna(), open_h)
    out["last_pregame_line"] = out["last_pregame_line"].where(out["last_pregame_line"].notna(), last_h)
    hist["standard_line"] = pd.to_numeric(hist["standard_line"], errors="coerce")
    std = hist.dropna(subset=["standard_line"]).groupby("_k", sort=False)["standard_line"].last().to_dict()
    if std:
        std_h = pd.Series([std.get(k, np.nan) for k in keys], index=out.index, dtype=float)
        out["standard_line"] = out["standard_line"].where(out["standard_line"].notna(), std_h)
    # Goblin/Demon history rows leave standard_line blank; the last pregame
    # Standard line for the same player-prop (even if pulled before step8) fills it.
    std_rows = hist[hist["_k"].map(lambda k: k[2] == "standard")]
    if not std_rows.empty:
        by_pp = std_rows.assign(_pp=std_rows["_k"].map(lambda k: k[:2])).groupby("_pp", sort=False)["line"].last().to_dict()
        pp_fill = pd.Series([by_pp.get(k[:2], np.nan) for k in keys], index=out.index, dtype=float)
        out["standard_line"] = out["standard_line"].where(out["standard_line"].notna(), pp_fill)


_MINUTES_TABLE = {
    "NBA": ("nba", "minutes"),
    "NBA1Q": ("nba", "minutes"),
    "NBA1H": ("nba", "minutes"),
    "WNBA": ("wnba", "minutes"),
    "WNBA1Q": ("wnba", "minutes"),
    "WNBA1H": ("wnba", "minutes"),
    "CBB": ("cbb", "minutes"),
    "CBB1H": ("cbb", "minutes"),
    "NHL": ("nhl", "toi"),
}


def minutes_window_stats(vals: list[float]) -> tuple[float, float, float]:
    """(L3 mean, L10 mean, L10 CV) from most-recent-first minutes. NaN when the window is short."""
    v = [float(x) for x in vals[:10] if x is not None and np.isfinite(x) and x > 0]
    l3 = float(np.mean(v[:3])) if len(v) >= 3 else np.nan
    l10 = float(np.mean(v)) if len(v) >= 5 else np.nan
    cv = float(np.std(v, ddof=1) / l10) if len(v) >= 5 and l10 > 0 else np.nan
    return l3, l10, cv


def _fill_minutes_from_ref(out: pd.DataFrame, sport: str, date_str: str, repo_root: Path) -> None:
    spec = _MINUTES_TABLE.get(sport)
    if not spec or not date_str:
        return
    table, col = spec
    db = repo_root / "data" / "cache" / "proporacle_ref.db"
    player_c = _first_col(out, ("player", "Player"))
    if not db.exists() or player_c is None:
        return
    has_id = table != "nhl"
    id_sel = "espn_athlete_id" if has_id else "NULL"
    floor = (pd.Timestamp(date_str) - pd.Timedelta(days=150)).strftime("%Y-%m-%d")
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        box = pd.read_sql_query(
            f"SELECT game_date, player, {id_sel} AS pid, {col} AS mins FROM {table} "
            f"WHERE game_date >= ? AND game_date < ? AND {col} > 0",
            con,
            params=(floor, date_str),
        )
    finally:
        con.close()
    if box.empty:
        return
    box = box.sort_values("game_date", ascending=False, kind="stable")
    by_name = box.groupby(box["player"].map(_norm_player), sort=False)["mins"].apply(list).to_dict()
    by_id: dict = {}
    if has_id:
        ids = box["pid"].astype(str).str.replace(r"\.0$", "", regex=True)
        by_id = box.groupby(ids, sort=False)["mins"].apply(list).to_dict()
    id_c = _first_col(out, ("ESPN_ATHLETE_ID", "espn_athlete_id", "espn_id")) if has_id else None
    row_ids = (
        out[id_c].astype(str).str.replace(r"\.0$", "", regex=True) if id_c else pd.Series("", index=out.index)
    )
    names = out[player_c].map(_norm_player)
    stats = [
        minutes_window_stats(by_id.get(i) or by_name.get(n) or [])
        for i, n in zip(row_ids, names)
    ]
    l3 = pd.Series([s[0] for s in stats], index=out.index, dtype=float)
    l10 = pd.Series([s[1] for s in stats], index=out.index, dtype=float)
    cv = pd.Series([s[2] for s in stats], index=out.index, dtype=float)
    out["min_l3"] = out["min_l3"].where(out["min_l3"].notna(), l3)
    out["min_l10"] = out["min_l10"].where(out["min_l10"].notna(), l10)
    out["min_cv"] = out["min_cv"].where(out["min_cv"].notna(), cv)


def _fill_min_trend(out: pd.DataFrame) -> None:
    trend = out["min_l3"] - out["min_l10"]
    out["min_trend"] = out["min_trend"].where(out["min_trend"].notna(), trend)


def _fill_standard_from_board(out: pd.DataFrame, sport: str) -> None:
    """Standard rows carry their own line; Goblin/Demon rows take the board's Standard line."""
    player_c = _first_col(out, ("player", "Player"))
    prop_c = _first_col(out, ("prop_type_norm", "prop_type", "Prop", "prop"))
    pick_c = _first_col(out, ("pick_type", "Pick Type"))
    line_c = _first_col(out, ("line", "Line"))
    if None in (player_c, prop_c, pick_c, line_c):
        return
    pick = out[pick_c].map(_norm_pick)
    line = pd.to_numeric(out[line_c], errors="coerce")
    is_std = pick.eq("standard")
    out.loc[is_std & out["standard_line"].isna(), "standard_line"] = line
    keys = pd.Series(
        list(zip(out[player_c].map(_norm_player), out[prop_c].map(lambda p: _norm_prop(sport, p)))),
        index=out.index,
    )
    lut = (
        pd.DataFrame({"k": keys[is_std], "line": line[is_std]})
        .dropna(subset=["line"])
        .drop_duplicates("k", keep="first")
        .set_index("k")["line"]
        .to_dict()
    )
    if not lut:
        return
    need = out["standard_line"].isna()
    out.loc[need, "standard_line"] = keys[need].map(lambda k: lut.get(k, np.nan)).astype(float)


def add_archive_columns(
    df: pd.DataFrame,
    *,
    sport: str,
    date_str: str,
    repo_root: Path | None = None,
    use_db: bool = True,
) -> pd.DataFrame:
    """Return a copy of ``df`` with every ``ARCHIVE_COLS`` column present."""
    if df is None:
        return df
    out = df.copy()
    if out.empty:
        for c in ARCHIVE_COLS:
            if c not in out.columns:
                out[c] = pd.Series(dtype=object if c in _TEXT_COLS else float)
        return out
    sport_u = str(sport or "").strip().upper()
    root = Path(repo_root) if repo_root else _REPO_ROOT
    _fill_from_aliases(out)
    _fill_from_tape(out)
    _home_away_from_flag(out)
    if use_db:
        try:
            _fill_game_lines(out, sport_u, str(date_str or "")[:10], root)
        except Exception as exc:
            print(f"  [archive-cols] game lines skipped: {exc}")
        try:
            _fill_line_history(out, sport_u, str(date_str or "")[:10], root)
        except Exception as exc:
            print(f"  [archive-cols] line history skipped: {exc}")
        try:
            _fill_minutes_from_ref(out, sport_u, str(date_str or "")[:10], root)
        except Exception as exc:
            print(f"  [archive-cols] minutes skipped: {exc}")
    _fill_min_trend(out)
    try:
        _fill_standard_from_board(out, sport_u)
    except Exception as exc:
        print(f"  [archive-cols] board standard line skipped: {exc}")
    return out


def archive_fill_report(df: pd.DataFrame) -> dict[str, float]:
    """Share of rows with a usable value per archive column (0-100)."""
    if df is None or df.empty:
        return {c: 0.0 for c in ARCHIVE_COLS}
    rep = {}
    for c in ARCHIVE_COLS:
        if c not in df.columns:
            rep[c] = 0.0
        else:
            rep[c] = round(100.0 * float((~df[c].map(_blank)).mean()), 1)
    return rep


def archive_values_for_api(row: dict) -> dict:
    """Archive fields for graded_props JSON. Blank stays ''; numbers stay numbers."""
    out = {}
    for c in ARCHIVE_COLS:
        v = row.get(c)
        if _blank(v):
            out[c] = ""
        elif c in _TEXT_COLS:
            out[c] = str(v).strip()
        else:
            try:
                f = float(v)
                out[c] = round(f, 4) if not np.isnan(f) else ""
            except (TypeError, ValueError):
                out[c] = str(v).strip()
    return out
