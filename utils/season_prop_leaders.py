"""Season league-leaders + vs-line consistency stamps for board rows.

Observe-only. Does not change ticket gates.

Per (sport family × prop_canon):
  - rank players by season average of the box stat (min games)
  - consistency = prior games this season clearing *today's* line

Flags stamped on each row:
  season_prop_rank, season_prop_n, season_prop_avg,
  season_line_hits, season_line_n, season_line_hit_rate,
  season_leader_flag  (LEADER | TOP5 | TOP10 | \"\"),
  season_consistent   (bool),
  season_leader_tag   (print string, e.g. \"LEAD#2 CONSIST 11/13\")
"""
from __future__ import annotations

import math
import re
import sqlite3
import unicodedata
from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable

import pandas as pd

from utils.pp_board_prop_map import box_cols_for
from utils.prop_norm import canon_prop
from utils.proporacle_ref_db import resolve_ref_db

_REPO = Path(__file__).resolve().parents[1]
_MAIN = Path(r"H:\PropORACLE_main_cp")

MIN_GAMES_RANK = 5
MIN_GAMES_CONSIST = 8
CONSIST_RATE = 0.70
LEADER_TOP = 3
TOP5 = 5
TOP10 = 10

_FOLD_RE = re.compile(r"[^a-z0-9]+")


_NAME_SUFFIXES = frozenset({"jr", "sr", "ii", "iii", "iv", "v"})


def _fold(s: object) -> str:
    """ASCII fold for name join (Dončić→doncic, Şengün→sengun, Lafrenière→lafreniere).

    Plain ``[^a-z0-9]`` stripping without NFKD drops the base letters too
    (čić→∅ → lukadoni), so board diacritics never hit ASCII box names.
    Generational suffixes are dropped so ``Joe Milton III`` matches box
    rows stored as ``joe milton``.
    """
    text = unicodedata.normalize("NFKD", str(s or ""))
    text = "".join(c for c in text if not unicodedata.combining(c)).lower()
    parts = [p for p in re.split(r"[^a-z0-9]+", text) if p]
    if len(parts) > 1 and parts[-1] in _NAME_SUFFIXES:
        parts = parts[:-1]
    return "".join(parts)


def _f(raw: object) -> float | None:
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


# Period boards must not borrow full-game season Sea (wrong sample vs the line).
_PERIOD_SPORTS = frozenset(
    {
        "NBA1Q",
        "NBA1H",
        "NBA2H",
        "NFL1Q",
        "NFL1H",
        "NFL2H",
        "NFL4Q",
        "CFB1H",
        "WNBA1Q",
        "WNBA1H",
        "NHL1P",
    }
)

# NBA period boards have a real segment history DB (proporacle_ref_nba1q.db).
# Stamp Sea/GP from that tape — never from the full-game nba box table.
_NBA_PERIOD_HISTORY_SPORTS = frozenset({"NBA1Q", "NBA1H"})

# These period boards still run the full-game box L5 engine against 1H/1Q lines
# (no period-history DB yet). Strip that proxy so Props Board does not show
# fake 10/10 / full-game averages. NBA1Q/1H keep real period tape.
_FULL_GAME_PROXY_PERIOD_SPORTS = frozenset(
    {
        "NFL1Q",
        "NFL1H",
        "NFL2H",
        "NFL4Q",
        "CFB1H",
        "WNBA1Q",
        "WNBA1H",
    }
)

# Slate prop labels → nba1q.prop_type (keep in sync with step4_db_reader._norm_nba1q_prop).
_PERIOD_PROP_MAP: dict[str, str] = {
    "points": "points",
    "pts": "points",
    "rebounds": "rebounds",
    "reb": "rebounds",
    "assists": "assists",
    "ast": "assists",
    "steals": "steals",
    "stl": "steals",
    "blocks": "blocked shots",
    "blk": "blocked shots",
    "turnovers": "turnovers",
    "tov": "turnovers",
    "to": "turnovers",
    "fgm": "fg made",
    "fg made": "fg made",
    "fga": "fg attempted",
    "fg attempted": "fg attempted",
    "fg3m": "3-pt made",
    "3pm": "3-pt made",
    "3-pt made": "3-pt made",
    "3pt made": "3-pt made",
    "fg3a": "3-pt attempted",
    "3pa": "3-pt attempted",
    "3-pt attempted": "3-pt attempted",
    "3pt attempted": "3-pt attempted",
    "fg2m": "two pointers made",
    "two pointers made": "two pointers made",
    "fg2a": "two pointers attempted",
    "two pointers attempted": "two pointers attempted",
    "ftm": "free throws made",
    "free throws made": "free throws made",
    "fta": "free throws attempted",
    "free throws attempted": "free throws attempted",
    "pra": "pts+rebs+asts",
    "pts+reb+ast": "pts+rebs+asts",
    "pts+rebs+asts": "pts+rebs+asts",
    "pr": "pts+rebs",
    "pts+reb": "pts+rebs",
    "pts+rebs": "pts+rebs",
    "pa": "pts+asts",
    "pts+ast": "pts+asts",
    "pts+asts": "pts+asts",
    "ra": "rebs+asts",
    "reb+ast": "rebs+asts",
    "rebs+asts": "rebs+asts",
    "blks+stls": "blks+stls",
    "bs": "blks+stls",
    "fantasy": "fantasy score",
    "fantasy score": "fantasy score",
}

# History / hit fields that are full-game when attached via the NFL/CFB/WNBA box path.
_FULL_GAME_PROXY_HISTORY_KEYS: tuple[str, ...] = (
    "l5_avg",
    "l5_over",
    "l5_under",
    "last5_over",
    "last5_under",
    "l5_side_hit_rate",
    "l5_sample_n",
    "games_used",
    "l10_over",
    "l10_under",
    "last10_over",
    "last10_under",
    "l10_avg",
    "l20_over",
    "l20_under",
    "l20_games_played",
    "projection",
    "standard_projection",
    "pp_projection",
    "proj",
    "season_avg",
    "hit_rate",
    "over_hit_rate",
    "under_hit_rate",
    "hit_prob_over",
    "hit_prob_under",
    "hit_prob_over_at_line",
    "hit_prob_selected",
    "hit_prob_actionable",
    "edge",
    "abs_edge",
    "standard_edge",
    "cover",
    "gap",
    "consistency_score",
    "l5_side_hit_rate",
    "l10_side_hit_rate",
    "edge_signed",
    "leg_prob_used",
    "leg_prob_source",
    "rank_score",
    "tier",
    "stat_g1",
    "stat_g2",
    "stat_g3",
    "stat_g4",
    "stat_g5",
    "stat_g6",
    "stat_g7",
    "stat_g8",
    "stat_g9",
    "stat_g10",
)


def _sport_family(sport: str) -> str:
    s = str(sport or "").strip().upper()
    if s in {"NFLP"}:
        return "NFL"
    if s in {"CFB1H"}:
        return "CFB"
    if s in {"NBA1Q", "NBA1H", "NBA2H"}:
        return "NBA"
    if s in {"WNBA1Q", "WNBA1H"}:
        return "WNBA"
    if s in {"WCBB"}:
        return "WCBB"
    return s


def _is_period_sport(sport: str) -> bool:
    return str(sport or "").strip().upper() in _PERIOD_SPORTS


def _has_nba_period_history(sport: str) -> bool:
    return str(sport or "").strip().upper() in _NBA_PERIOD_HISTORY_SPORTS


def _period_segment(sport: str) -> str | None:
    s = str(sport or "").strip().upper()
    if s == "NBA1Q":
        return "1Q"
    if s == "NBA1H":
        return "1H"
    return None


def _norm_period_prop(prop: object) -> str:
    """Map board prop label → nba1q.prop_type."""
    raw = str(prop or "").strip()
    if not raw:
        return ""
    canon = str(canon_prop("NBA", raw) or "").strip().lower()
    p = canon or raw.lower().strip().replace("(combo)", "").strip()
    return _PERIOD_PROP_MAP.get(p, p)


def _nba1q_db_path() -> Path | None:
    """Prefer the nightly period sibling DB over the frozen main-ref copy."""
    for root in (_MAIN, _REPO):
        p = root / "Sports" / "NBA" / "data" / "cache" / "proporacle_ref_nba1q.db"
        if p.is_file():
            return p
    try:
        db = resolve_ref_db()
    except Exception:
        db = None
    if db is not None and Path(db).is_file():
        return Path(db)
    return None


def is_full_game_proxy_period_sport(sport: str) -> bool:
    """True when period board L5/proj is still full-game tape vs a period line."""
    return str(sport or "").strip().upper() in _FULL_GAME_PROXY_PERIOD_SPORTS


def strip_full_game_proxy_period_stats(
    rows: Iterable[dict[str, Any]],
    *,
    sport_key: str = "",
) -> int:
    """Blank full-game L5/L10/proj on period boards that lack period history.

    Lines stay; history cells become empty so the board shows n/a instead of
    lying 10/10 vs a 1H/1Q line. Returns number of rows cleared.
    """
    cleared = 0
    default_sport = str(sport_key or "").strip().upper()
    for r in rows:
        if not isinstance(r, dict):
            continue
        sport = str(r.get("sport") or default_sport).strip().upper()
        if not is_full_game_proxy_period_sport(sport):
            continue
        if not r.get("sport") and default_sport:
            r["sport"] = default_sport
        touched = False
        for k in _FULL_GAME_PROXY_HISTORY_KEYS:
            if k in r and r.get(k) not in (None, ""):
                r[k] = None
                touched = True
        # Drop numbered game tape keys if present under other spellings.
        for k in list(r.keys()):
            kl = str(k).lower()
            if kl.startswith("stat_g") or kl.startswith("g") and kl[1:].isdigit():
                if r.get(k) not in (None, ""):
                    r[k] = None
                    touched = True
        r["history_scope"] = "period_pending"
        r["l5_note"] = "full_game_proxy_cleared"
        if touched:
            cleared += 1
    return cleared


def _season_start(family: str, as_of: str) -> str:
    try:
        y = int(str(as_of)[:4])
        m = int(str(as_of)[5:7])
    except (TypeError, ValueError):
        return f"{datetime.now().year}-01-01"
    if family == "NFL":
        # Regular season only. Preseason boxes are not the PrizePicks card window.
        return f"{y}-09-01" if m >= 9 else f"{y - 1}-09-01"
    if family == "CFB":
        return f"{y}-08-01" if m >= 8 else f"{y - 1}-08-01"
    if family in {"NBA", "WNBA", "CBB", "WCBB", "NHL"}:
        return f"{y}-10-01" if m >= 10 else f"{y - 1}-10-01"
    if family == "MLB":
        return f"{y}-03-01"
    if family == "SOCCER":
        # Rolling calendar year window.
        return f"{y}-01-01"
    return f"{y}-01-01"


# Football CSV caches use UPPER box names; prop map uses lower keys.
_FOOTBALL_BOX: dict[str, tuple[str, ...]] = {
    "pass_yds": ("PASS_YDS",),
    "passing_yards": ("PASS_YDS",),
    "rush_yds": ("RUSH_YDS",),
    "rushing_yards": ("RUSH_YDS",),
    "rec_yds": ("REC_YDS",),
    "receiving_yards": ("REC_YDS",),
    "receptions": ("REC",),
    "rec": ("REC",),
    "pass_td": ("PASS_TD",),
    "pass_tds": ("PASS_TD",),
    "passing_tds": ("PASS_TD",),
    "rush_td": ("RUSH_TD",),
    "rush_tds": ("RUSH_TD",),
    "rushing_tds": ("RUSH_TD",),
    "rec_td": ("REC_TD",),
    "rec_tds": ("REC_TD",),
    "receiving_tds": ("REC_TD",),
    "pass_att": ("PASS_ATT",),
    "pass_attempts": ("PASS_ATT",),
    "rush_att": ("RUSH_ATT",),
    "rush_attempts": ("RUSH_ATT",),
    "pass_comp": ("PASS_CMP",),
    "pass_completions": ("PASS_CMP",),
    "pass_int": ("PASS_INT",),
    "pass_ints": ("PASS_INT",),
    "pass_rush_yds": ("PASS_YDS", "RUSH_YDS"),
    "rush_rec_yds": ("RUSH_YDS", "REC_YDS"),
    "kick_pts": ("KICK_PTS",),
    "kicking_points": ("KICK_PTS",),
    "fg_made": ("KICK_FG",),
    "tackles": ("TACK_TOT",),
    "sacks": ("SACK",),
    # Long / volume props — only map when the football cache has a real column.
    # Do NOT map longest_completion→PASS_LONG or sacks_taken→PASS_SACKS until
    # those cache fields are non-zero (currently empty / all-zero).
    "longest_reception": ("REC_LONG",),
    "longest_rush": ("RUSH_LONG",),
    "rec_tgt": ("REC_TGT",),
    "rec_targets": ("REC_TGT",),
    "player_tds": ("RUSH_TD", "REC_TD"),
    "anytime_tds": ("RUSH_TD", "REC_TD"),
    "interceptions": ("PASS_INT",),
}

_SOCCER_BOX: dict[str, tuple[str, ...]] = {
    "shots": ("sh",),
    "shots_on_target": ("sog",),
    "sot": ("sog",),
    "goals": ("g",),
    "assists": ("a",),
    "saves": ("sv",),
    "goalie_saves": ("sv",),
    "goal_assists": ("g", "a"),
    "goal_assist": ("g", "a"),
    "g_a": ("g", "a"),
}

_NHL_BOX: dict[str, tuple[str, ...]] = {
    "goals": ("goals",),
    "assists": ("assists",),
    "points": ("points",),
    "shots": ("shots_on_goal",),
    "sog": ("shots_on_goal",),
    "shots_on_goal": ("shots_on_goal",),
    "hits": ("hits",),
    "blocked_shots": ("blocked_shots",),
    "blocks": ("blocked_shots",),
    "saves": ("saves",),
    "goalie_saves": ("saves",),
    "pp_points": ("pp_points",),
    "ppp": ("pp_points",),
    "power_play_points": ("pp_points",),
    "plus_minus": ("plus_minus",),
    "toi": ("toi",),
    "time_on_ice": ("toi",),
    "faceoffs_won": ("faceoffs_won",),
}

# Identity / date cols must stay lower — uppercasing them breaks filters.
_FOOTBALL_KEEP_LOWER = frozenset(
    {
        "game_date",
        "player",
        "player_norm",
        "player_key",
        "team",
        "opponent",
        "opp",
        "opp_team_abbr",
        "event_id",
        "team_id",
        "espn_athlete_id",
        "athlete_id",
    }
)


def _box_cols(family: str, prop_canon: str) -> tuple[str, ...]:
    if family in {"NFL", "CFB"}:
        if prop_canon in _FOOTBALL_BOX:
            return _FOOTBALL_BOX[prop_canon]
        # Fall back: uppercase map keys from pp_board_prop_map.
        raw = box_cols_for(family if family != "CFB" else "NFL", prop_canon)
        if raw:
            return tuple(c.upper() for c in raw)
        return (prop_canon.upper(),)
    if family == "SOCCER":
        return _SOCCER_BOX.get(prop_canon) or box_cols_for("Soccer", prop_canon) or ()
    if family == "NHL":
        return _NHL_BOX.get(prop_canon) or box_cols_for("NHL", prop_canon) or ()
    # Hoops / default — lower cols from map.
    sport = {"WNBA": "WNBA", "CBB": "CBB", "WCBB": "CBB", "NBA": "NBA"}.get(family, family)
    return box_cols_for(sport, prop_canon) or (prop_canon,)


def _football_cache(family: str) -> Path | None:
    name = "nfl_boxscore_cache.csv" if family == "NFL" else "cfb_boxscore_cache.csv"
    sport = "NFL" if family == "NFL" else "CFB"
    for root in (_MAIN, _REPO):
        p = root / "Sports" / sport / "data" / "cache" / name
        if p.is_file():
            return p
    return None


def _row_stat(row: dict[str, Any], cols: tuple[str, ...]) -> float | None:
    if not cols:
        return None
    total = 0.0
    any_ok = False
    for c in cols:
        v = _f(row.get(c))
        if v is None:
            continue
        total += v
        any_ok = True
    return total if any_ok else None


@dataclass(frozen=True)
class PlayerSeasonStat:
    player_fold: str
    player: str
    n: int
    avg: float
    values: tuple[float, ...]  # oldest→newest, prior games only
    dates: tuple[str, ...]


def _normalize_football_dates(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or "game_date" not in df.columns:
        return df
    df = df.copy()
    g = df["game_date"].astype(str).str.replace("-", "", regex=False)
    if g.str.len().median() == 8:
        df["game_date"] = (
            g.str.slice(0, 4) + "-" + g.str.slice(4, 6) + "-" + g.str.slice(6, 8)
        )
    else:
        df["game_date"] = df["game_date"].astype(str).str.slice(0, 10)
    return df


def _football_parquet(family: str) -> pd.DataFrame:
    pq_name = (
        "nfl_player_games.parquet"
        if family == "NFL"
        else "cfb_player_games_v2.parquet"
    )
    for root in (_MAIN, _REPO):
        pq = root / "data" / "game_logs" / pq_name
        if pq.is_file():
            try:
                return pd.read_parquet(pq)
            except Exception:
                continue
    return pd.DataFrame()


def _load_football_logs(
    family: str, *, start: str, as_of: str
) -> pd.DataFrame:
    """Box games from the CSV cache and the parquet tape.

    A game counts even when that stat was not posted on PrizePicks that night.
    Either source alone can miss a name variant or a later week.
    """
    frames: list[pd.DataFrame] = []
    path = _football_cache(family)
    if path is not None and path.is_file():
        try:
            csv_df = pd.read_csv(path, low_memory=False)
        except Exception:
            csv_df = pd.DataFrame()
        if not csv_df.empty:
            frames.append(csv_df)
    pq_df = _football_parquet(family)
    if not pq_df.empty:
        frames.append(pq_df)
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames, ignore_index=True, sort=False)
    if "game_date" not in df.columns and "GAME_DATE" in df.columns:
        df["game_date"] = df["GAME_DATE"]
    df = _normalize_football_dates(df)
    if df.empty or "game_date" not in df.columns:
        return pd.DataFrame()
    df = df.copy()
    # Normalize lower-case parquet cols to UPPER box names used by _FOOTBALL_BOX.
    # Never upper-case identity/date columns (game_date → GAME_DATE breaks filters).
    rename = {}
    for c in list(df.columns):
        cl = str(c).lower()
        if cl in _FOOTBALL_KEEP_LOWER:
            if c != cl and cl not in df.columns:
                rename[c] = cl
            continue
        cu = str(c).upper()
        if cu != c and cu not in df.columns:
            rename[c] = cu
    if rename:
        df = df.rename(columns=rename)
    if "PLAYER_NORM" in df.columns and "player_norm" not in df.columns:
        df["player_norm"] = df["PLAYER_NORM"]
    if "PLAYER" in df.columns and "player" not in df.columns:
        df["player"] = df["PLAYER"]
    if "GAME_DATE" in df.columns and "game_date" not in df.columns:
        df["game_date"] = df["GAME_DATE"]
    df = _normalize_football_dates(df)
    # One player-date after suffix fold. CSV and parquet can spell the same
    # player two ways (Milton / Milton III) and still describe one game.
    name_src = "player_norm" if "player_norm" in df.columns else "player"
    if name_src in df.columns:
        df["_fold"] = df[name_src].map(_fold)
        df = df.drop_duplicates(["_fold", "game_date"], keep="last")
        df = df.drop(columns=["_fold"])
    df = df[
        (df["game_date"].astype(str) >= start)
        & (df["game_date"].astype(str) < as_of)
    ]
    return df


def _mlb_id_cache() -> dict[str, str]:
    """player_fold → mlb_player_id (and id → id for direct lookups)."""
    out: dict[str, str] = {}
    for root in (_MAIN, _REPO):
        for rel in (
            Path("Sports") / "MLB" / "mlb_id_cache.csv",
            Path("Sports") / "MLB" / "scripts" / "mlb_id_cache.csv",
        ):
            p = root / rel
            if not p.is_file():
                continue
            try:
                raw = pd.read_csv(p, dtype=str).fillna("")
            except Exception:
                continue
            for rec in raw.to_dict("records"):
                pid = str(rec.get("mlb_player_id") or "").strip()
                if not pid:
                    continue
                out[pid] = pid
                pn = str(rec.get("player_norm") or "").strip()
                if pn:
                    out[_fold(pn)] = pid
            if out:
                return out
    return out


def _load_mlb_prop_series(
    *, start: str, as_of: str
) -> dict[str, dict[str, PlayerSeasonStat]]:
    """prop_canon → player_fold → PlayerSeasonStat from mlb_gamelog."""
    db = resolve_ref_db()
    if db is None or not Path(db).is_file():
        return {}
    id_map = _mlb_id_cache()
    if not id_map:
        return {}
    # Invert: mlb_player_id → preferred fold key (first name seen).
    id_to_fold: dict[str, str] = {}
    for k, pid in id_map.items():
        if k == pid:
            continue
        id_to_fold.setdefault(pid, k)

    con = sqlite3.connect(str(db))
    try:
        tables = {
            r[0] for r in con.execute("select name from sqlite_master where type='table'")
        }
        if "mlb_gamelog" not in tables:
            return {}
        df = pd.read_sql_query(
            "select mlb_player_id, game_date, prop_norm, stat_value "
            "from mlb_gamelog where game_date >= ? and game_date < ?",
            con,
            params=(start, as_of),
        )
    finally:
        con.close()
    if df.empty:
        return {}
    df["game_date"] = df["game_date"].astype(str).str.slice(0, 10)
    df["stat_value"] = pd.to_numeric(df["stat_value"], errors="coerce")
    df = df.dropna(subset=["stat_value"])
    by_prop: dict[str, dict[str, PlayerSeasonStat]] = {}
    for prop, gprop in df.groupby(df["prop_norm"].astype(str), sort=False):
        prop_s = str(prop).strip().lower()
        if not prop_s:
            continue
        series: dict[str, PlayerSeasonStat] = {}
        for pid, g in gprop.groupby(gprop["mlb_player_id"].astype(str), sort=False):
            pid_s = str(pid).strip()
            fold_key = id_to_fold.get(pid_s) or _fold(pid_s)
            gg = g.sort_values("game_date")
            # One value per game_date (dedupe if re-scraped).
            gg = gg.drop_duplicates(subset=["game_date"], keep="last")
            vals = [float(v) for v in gg["stat_value"].tolist() if v == v]
            if not vals:
                continue
            dates = [str(d)[:10] for d in gg["game_date"].tolist()][: len(vals)]
            series[fold_key] = PlayerSeasonStat(
                player_fold=fold_key,
                player=fold_key,
                n=len(vals),
                avg=sum(vals) / len(vals),
                values=tuple(vals),
                dates=tuple(dates),
            )
            # Also key by raw id so board rows with mlb_player_id match.
            series[pid_s] = series[fold_key]
        if series:
            by_prop[prop_s] = series
    return by_prop


_WCBB_COLMAP = {
    "PTS": "pts",
    "REB": "reb",
    "AST": "ast",
    "STL": "stl",
    "BLK": "blk",
    "TO": "tov",
    "3PM": "fg3m",
    "MIN": "minutes",
}


def _load_wcbb_logs(*, start: str, as_of: str) -> pd.DataFrame:
    """Women's college boxes. The men's CBB ref table does not contain these names."""
    path = None
    for root in (_MAIN, _REPO):
        cand = root / "Sports" / "CBB" / "data" / "cache" / "wcbb_boxscore_cache.csv"
        if cand.is_file():
            path = cand
            break
    if path is None:
        return pd.DataFrame()
    df = pd.read_csv(path, low_memory=False)
    if df.empty or "game_date" not in df.columns:
        return pd.DataFrame()
    df = df.rename(columns={k: v for k, v in _WCBB_COLMAP.items() if k in df.columns})
    raw = df["game_date"].astype(str).str.replace("-", "", regex=False).str.slice(0, 8)
    df["game_date"] = raw.str.slice(0, 4) + "-" + raw.str.slice(4, 6) + "-" + raw.str.slice(6, 8)
    if "player" not in df.columns and "player_norm" in df.columns:
        df["player"] = df["player_norm"]
    df = df[(df["game_date"] >= start) & (df["game_date"] < as_of)]
    return df


def _load_ref_logs(table: str, *, start: str, as_of: str) -> pd.DataFrame:
    db = resolve_ref_db()
    if db is None or not Path(db).is_file():
        return pd.DataFrame()
    con = sqlite3.connect(str(db))
    try:
        tables = {
            r[0] for r in con.execute("select name from sqlite_master where type='table'")
        }
        if table not in tables:
            return pd.DataFrame()
        df = pd.read_sql_query(
            f"select * from {table} where game_date >= ? and game_date < ?",
            con,
            params=(start, as_of),
        )
    finally:
        con.close()
    return df


def _volume_mask(df: pd.DataFrame, family: str, prop_canon: str) -> pd.Series:
    """Keep games where the player actually played that role (no zero-volume pads)."""
    p = prop_canon
    if family in {"NFL", "CFB"}:
        # ESPN-omitted 0s we backfilled (gamelog / PBP-confirmed team gaps) are real
        # appearances on the PP/FOX card — count them in Sea even at 0 volume.
        confirmed_zero = (
            df["SOURCE"].astype(str).str.strip().str.lower().isin(
                {"espn_gamelog", "team_game_zero"}
            )
            if "SOURCE" in df.columns
            else pd.Series(False, index=df.index)
        )
        if p in {
            "pass_yds",
            "passing_yards",
            "pass_td",
            "pass_tds",
            "passing_tds",
            "pass_att",
            "pass_attempts",
            "pass_comp",
            "pass_completions",
            "pass_int",
            "pass_ints",
            "interceptions",
            "pass_rush_yds",
        }:
            # PASS_ATT notna (incl. 0) = recorded pass line on the card/box.
            # Do not use PASS_YDS==0 alone — many non-QB rows are zero-filled.
            att = (
                pd.to_numeric(df["PASS_ATT"], errors="coerce")
                if "PASS_ATT" in df.columns
                else None
            )
            yds = (
                pd.to_numeric(df["PASS_YDS"], errors="coerce")
                if "PASS_YDS" in df.columns
                else None
            )
            cmp_ = (
                pd.to_numeric(df["PASS_CMP"], errors="coerce")
                if "PASS_CMP" in df.columns
                else None
            )
            m = pd.Series(False, index=df.index)
            if att is not None:
                m = m | att.notna()
            if yds is not None:
                m = m | yds.fillna(0).gt(0)
            if cmp_ is not None:
                m = m | cmp_.fillna(0).gt(0)
            return m | confirmed_zero
        if p in {
            "rush_yds",
            "rushing_yards",
            "rush_td",
            "rush_tds",
            "rushing_tds",
            "rush_att",
            "rush_attempts",
            "rush_rec_yds",
            "longest_rush",
        }:
            # RUSH_ATT notna (incl. 0) keeps PP-facing 0-yard games (e.g. White
            # vs CIN). RUSH_YDS==0 with ATT NaN is a WR-style pad — skip those.
            att = (
                pd.to_numeric(df["RUSH_ATT"], errors="coerce")
                if "RUSH_ATT" in df.columns
                else None
            )
            yds = (
                pd.to_numeric(df["RUSH_YDS"], errors="coerce")
                if "RUSH_YDS" in df.columns
                else None
            )
            m = pd.Series(False, index=df.index)
            if att is not None:
                m = m | att.notna()
            if yds is not None:
                m = m | yds.fillna(0).abs().gt(0)
            return m | confirmed_zero
        if p in {
            "rec_yds",
            "receiving_yards",
            "receptions",
            "rec",
            "rec_td",
            "rec_tds",
            "receiving_tds",
            "rec_tgt",
            "rec_targets",
            "longest_reception",
        }:
            # REC_TGT/REC notna (incl. 0) = recorded target/catch line.
            tgt = (
                pd.to_numeric(df["REC_TGT"], errors="coerce")
                if "REC_TGT" in df.columns
                else None
            )
            rec = (
                pd.to_numeric(df["REC"], errors="coerce")
                if "REC" in df.columns
                else None
            )
            yds = (
                pd.to_numeric(df["REC_YDS"], errors="coerce")
                if "REC_YDS" in df.columns
                else None
            )
            m = pd.Series(False, index=df.index)
            if tgt is not None:
                m = m | tgt.notna()
            if rec is not None:
                m = m | rec.notna()
            if yds is not None:
                m = m | yds.fillna(0).gt(0)
            return m | confirmed_zero
        if p in {"fg_made", "kick_pts", "kicking_points"}:
            pts = (
                pd.to_numeric(df["KICK_PTS"], errors="coerce")
                if "KICK_PTS" in df.columns
                else None
            )
            fg = (
                pd.to_numeric(df["KICK_FG"], errors="coerce")
                if "KICK_FG" in df.columns
                else None
            )
            xp = (
                pd.to_numeric(df["KICK_XP"], errors="coerce")
                if "KICK_XP" in df.columns
                else None
            )
            m = pd.Series(False, index=df.index)
            if pts is not None:
                m = m | pts.fillna(0).gt(0)
            if fg is not None:
                m = m | fg.notna()
            if xp is not None:
                m = m | xp.fillna(0).gt(0)
            return m | confirmed_zero
        if p in {"player_tds", "anytime_tds"}:
            # Offensive skill snap: recorded rush att or target/catch (incl. 0s).
            rush = (
                pd.to_numeric(df["RUSH_ATT"], errors="coerce")
                if "RUSH_ATT" in df.columns
                else None
            )
            tgt = (
                pd.to_numeric(df["REC_TGT"], errors="coerce")
                if "REC_TGT" in df.columns
                else None
            )
            rec = (
                pd.to_numeric(df["REC"], errors="coerce")
                if "REC" in df.columns
                else None
            )
            m = pd.Series(False, index=df.index)
            if rush is not None:
                m = m | rush.notna()
            if tgt is not None:
                m = m | tgt.notna()
            if rec is not None:
                m = m | rec.notna()
            return m | confirmed_zero
    if family in {"NBA", "WNBA", "CBB", "WCBB"}:
        mins = "minutes" if "minutes" in df.columns else "MIN" if "MIN" in df.columns else ""
        if mins:
            return pd.to_numeric(df[mins], errors="coerce").fillna(0) > 0
    if family == "NHL" and "toi" in df.columns:
        # toi often "12:34"
        return df["toi"].astype(str).str.len() > 0
    if family == "SOCCER" and "minutes_played" in df.columns:
        return pd.to_numeric(df["minutes_played"], errors="coerce").fillna(0) > 0
    return pd.Series(True, index=df.index)


def _player_series(
    df: pd.DataFrame,
    *,
    family: str,
    prop_canon: str,
    player_col: str,
) -> dict[str, PlayerSeasonStat]:
    cols = _box_cols(family, prop_canon)
    if not cols or df.empty:
        return {}
    missing = [c for c in cols if c not in df.columns]
    if missing:
        return {}
    out: dict[str, PlayerSeasonStat] = {}
    work = df.copy()
    work = work[_volume_mask(work, family, prop_canon)]
    if work.empty:
        return {}
    work["_stat"] = 0.0
    for c in cols:
        work["_stat"] = work["_stat"] + pd.to_numeric(work[c], errors="coerce").fillna(0.0)
    # Drop rows where every component was NaN originally
    present = pd.Series(False, index=work.index)
    for c in cols:
        present = present | pd.to_numeric(work[c], errors="coerce").notna()
    work = work[present]
    work = work.sort_values("game_date")
    work["_fold"] = work[player_col].map(_fold)
    work = work[work["_fold"].astype(str).str.len() > 0]
    # One row per player-game. Suffix variants (Milton / Milton III) share a fold.
    if "event_id" in work.columns:
        work = work.drop_duplicates(["_fold", "event_id"], keep="last")
    else:
        work = work.drop_duplicates(["_fold", "game_date"], keep="last")
    for key, g in work.groupby("_fold", sort=False):
        vals = [float(v) for v in g["_stat"].tolist() if v == v]
        if not vals:
            continue
        dates = [str(d)[:10] for d in g["game_date"].tolist()][: len(vals)]
        out[str(key)] = PlayerSeasonStat(
            player_fold=str(key),
            player=str(g[player_col].iloc[-1]),
            n=len(vals),
            avg=sum(vals) / len(vals),
            values=tuple(vals),
            dates=tuple(dates[: len(vals)]),
        )
    return out


def _canon_for_family(family: str, prop: object) -> str:
    sport = {
        "NBA": "NBA",
        "WNBA": "WNBA",
        "CBB": "NBA",  # CBB aliases NBA prop map
        "WCBB": "NBA",
        "NHL": "NHL",
        "SOCCER": "Soccer",
        "NFL": "NFL",
        "CFB": "CFB",
        "MLB": "MLB",
    }.get(family, family)
    return str(canon_prop(sport, prop) or "").strip().lower()


@lru_cache(maxsize=16)
def _period_season_index(
    segment: str, as_of: str
) -> dict[str, dict[str, PlayerSeasonStat]]:
    """nba1q prop_type → player_fold → PlayerSeasonStat (current season, before as_of)."""
    path = _nba1q_db_path()
    if path is None:
        return {}
    start = _season_start("NBA", as_of)
    seg = str(segment or "").strip().upper()
    if not seg:
        return {}
    con = sqlite3.connect(str(path))
    try:
        tables = {
            r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        if "nba1q" not in tables:
            return {}
        df = pd.read_sql_query(
            """
            SELECT player, prop_type, game_date, actual
            FROM nba1q
            WHERE upper(segment) = ?
              AND game_date >= ?
              AND game_date < ?
              AND actual IS NOT NULL
            """,
            con,
            params=(seg, start, as_of),
        )
    finally:
        con.close()
    if df.empty:
        return {}
    df["game_date"] = df["game_date"].astype(str).str.slice(0, 10)
    df["actual"] = pd.to_numeric(df["actual"], errors="coerce")
    df = df.dropna(subset=["actual"])
    df["prop_key"] = df["prop_type"].astype(str).str.lower().str.strip()
    df["player_fold"] = df["player"].map(_fold)
    by_prop: dict[str, dict[str, PlayerSeasonStat]] = {}
    for prop_key, gprop in df.groupby("prop_key", sort=False):
        series: dict[str, PlayerSeasonStat] = {}
        for pf, g in gprop.groupby("player_fold", sort=False):
            g2 = g.sort_values("game_date")
            vals = [float(v) for v in g2["actual"].tolist()]
            if not vals:
                continue
            dates = [str(d)[:10] for d in g2["game_date"].tolist()]
            name = str(g2["player"].iloc[-1])
            series[str(pf)] = PlayerSeasonStat(
                player_fold=str(pf),
                player=name,
                n=len(vals),
                avg=sum(vals) / len(vals),
                values=tuple(vals),
                dates=tuple(dates),
            )
        if series:
            by_prop[str(prop_key)] = series
    return by_prop


@lru_cache(maxsize=32)
def _season_index(family: str, as_of: str) -> dict[str, dict[str, PlayerSeasonStat]]:
    """prop_canon → player_fold → PlayerSeasonStat."""
    start = _season_start(family, as_of)
    by_prop: dict[str, dict[str, PlayerSeasonStat]] = {}

    if family == "MLB":
        return _load_mlb_prop_series(start=start, as_of=as_of)

    if family == "WCBB":
        df = _load_wcbb_logs(start=start, as_of=as_of)
        if df.empty:
            return {}
        from utils.pp_board_prop_map import categories_for_sport

        props = [c.key for c in categories_for_sport("NBA")]
        player_col = "player_norm" if "player_norm" in df.columns else "player"
        for prop in props:
            series = _player_series(
                df, family="WCBB", prop_canon=prop, player_col=player_col
            )
            if not series:
                continue
            key = _canon_for_family("WCBB", prop) or str(prop).strip().lower()
            by_prop[key] = series
            raw = str(prop).strip().lower()
            if raw and raw != key:
                by_prop[raw] = series
        return by_prop

    if family in {"NFL", "CFB"}:
        df = _load_football_logs(family, start=start, as_of=as_of)
        if df.empty:
            return {}
        player_col = "player_norm" if "player_norm" in df.columns else "player"
        props = set(_FOOTBALL_BOX.keys())
        for prop in props:
            series = _player_series(
                df, family=family, prop_canon=prop, player_col=player_col
            )
            if not series:
                continue
            key = _canon_for_family(family, prop) or prop
            by_prop[key] = series
            if prop != key:
                by_prop[prop] = series
        return by_prop

    table = {
        "NBA": "nba",
        "WNBA": "wnba",
        "CBB": "cbb",
        "NHL": "nhl",
        "SOCCER": "soccer",
    }.get(family)
    if not table:
        return {}
    df = _load_ref_logs(table, start=start, as_of=as_of)
    if df.empty or "player" not in df.columns:
        return {}
    # Discover props from map + soccer/nhl helpers.
    # CBB/WCBB have no own SPORT_CATEGORIES entry — use NBA/WNBA parents.
    from utils.pp_board_prop_map import categories_for_sport

    sport_label = {
        "NBA": "NBA",
        "WNBA": "WNBA",
        "CBB": "NBA",
        "NHL": "NHL",
        "SOCCER": "Soccer",
    }[family]
    props = [c.key for c in categories_for_sport(sport_label)]
    if family == "SOCCER":
        props = list(dict.fromkeys([*props, *_SOCCER_BOX.keys()]))
    if family == "NHL":
        props = list(dict.fromkeys([*props, *_NHL_BOX.keys()]))
    for prop in props:
        series = _player_series(df, family=family, prop_canon=prop, player_col="player")
        if not series:
            continue
        key = _canon_for_family(family, prop) or str(prop).strip().lower()
        by_prop[key] = series
        raw = str(prop).strip().lower()
        if raw and raw != key:
            by_prop[raw] = series
    return by_prop


_EXCLUDE_NAMES = frozenset({"team", "total", "offense", "defense", "totals", ""})


def _ranks_for_prop(
    series: dict[str, PlayerSeasonStat],
) -> dict[str, tuple[int, int]]:
    """player_fold → (rank, pool_n) among players with n >= MIN_GAMES_RANK."""
    eligible = [
        (k, s)
        for k, s in series.items()
        if s.n >= MIN_GAMES_RANK
        and s.avg > 0
        and k not in _EXCLUDE_NAMES
        and _fold(s.player) not in _EXCLUDE_NAMES
    ]
    eligible.sort(key=lambda kv: (-kv[1].avg, -kv[1].n, kv[0]))
    pool = len(eligible)
    out: dict[str, tuple[int, int]] = {}
    for i, (k, _s) in enumerate(eligible, start=1):
        out[k] = (i, pool)
    return out


def _consistency(
    stat: PlayerSeasonStat, *, line: float, side: str
) -> tuple[int, int, float | None]:
    if not stat.values:
        return 0, 0, None
    hits = 0
    n = 0
    side_u = str(side or "OVER").upper()
    for v in stat.values:
        n += 1
        if side_u == "UNDER":
            if v < line:
                hits += 1
        else:
            if v > line:
                hits += 1
    rate = hits / n if n else None
    return hits, n, rate


def leader_flag(rank: int | None) -> str:
    if rank is None:
        return ""
    if rank <= LEADER_TOP:
        return "LEADER"
    if rank <= TOP5:
        return "TOP5"
    if rank <= TOP10:
        return "TOP10"
    return ""


def _row_side(r: dict[str, Any]) -> str:
    side = str(
        r.get("side") or r.get("dir") or r.get("direction") or r.get("over_under") or "OVER"
    ).strip().upper()
    if side == "LOWER":
        side = "UNDER"
    return side if side in {"OVER", "UNDER"} else "OVER"


def _blank(v: object) -> bool:
    return v in (None, "")


def _stamp_window_hits(
    r: dict[str, Any],
    vals: list[float],
    *,
    line: float,
    prefix: str,
    also_last: bool = False,
) -> None:
    """Fill L5/L10/L20 hit windows when blank (period accent backfill)."""
    if not vals:
        return
    over = int(sum(1 for v in vals if v > line))
    under = int(sum(1 for v in vals if v < line))
    gp = len(vals)
    # Hits cannot exceed the games in this window.
    over = min(over, gp)
    under = min(under, gp)
    avg = round(sum(vals) / gp, 2)
    # Current-season tape wins over a pipeline window that padded prior years
    # or counted hits against a shorter GP.
    r[f"{prefix}_over"] = over
    r[f"{prefix}_under"] = under
    r[f"{prefix}_games_played"] = gp
    if prefix == "l5":
        r["l5_avg"] = avg
        side = _row_side(r)
        gap = (line - avg) if side == "UNDER" else (avg - line)
        r["avg_vs_line"] = round(gap, 2)
        r["edge"] = round(gap, 2)
    if prefix == "l10":
        r["l10_avg"] = avg
    if also_last:
        last = "last5" if prefix == "l5" else "last10" if prefix == "l10" else ""
        if last:
            r[f"{last}_over"] = over
            r[f"{last}_under"] = under


def _stamp_sea_from_stat(r: dict[str, Any], stat: PlayerSeasonStat, *, line: float) -> None:
    """Props Board Sea/GP/L20 from current-season values vs tonight's line."""
    over_hits = min(int(sum(1 for v in stat.values if v > line)), int(stat.n))
    under_hits = min(int(sum(1 for v in stat.values if v < line)), int(stat.n))
    n = int(stat.n)
    if n <= 0:
        return
    over_pct = 100.0 * over_hits / n
    under_pct = 100.0 * under_hits / n
    avg = round(stat.avg, 2)
    r["intel_season_games"] = n
    r["intel_season_hit_rate"] = round(over_pct, 1)  # OVER% (same as NBA step6e)
    r["intel_season_avg"] = avg
    # Current-season tape is the board average. A pipeline avg can include
    # last season when the current sample is short.
    r["season_avg"] = avg
    r["season_n"] = n
    r["season_over_hits"] = int(over_hits)
    r["season_under_hits"] = int(under_hits)
    r["season_hit_pct_over"] = round(over_pct, 1)
    r["season_hit_pct_under"] = round(under_pct, 1)
    r["games_played"] = float(n)
    r["history_thin"] = int(n < 5)
    r["l5_current_season_n"] = int(min(5, n))
    r["l10_current_season_n"] = int(min(10, n))
    # values are oldest→newest; L5/L10/L20 = most recent current-season windows.
    # Do not pad from a prior season when n < 5.
    recent = list(stat.values)
    _stamp_window_hits(r, recent[-5:], line=line, prefix="l5", also_last=True)
    _stamp_window_hits(r, recent[-10:], line=line, prefix="l10", also_last=True)
    window = recent[-20:]
    w_n = len(window)
    if w_n:
        r["l20_over"] = min(int(sum(1 for v in window if v > line)), w_n)
        r["l20_under"] = min(int(sum(1 for v in window if v < line)), w_n)
        r["l20_games_played"] = int(w_n)


_SEA_CLEAR_KEYS = (
    "season_n",
    "season_over_hits",
    "season_under_hits",
    "season_hit_pct_over",
    "season_hit_pct_under",
    "intel_season_games",
    "intel_season_hit_rate",
    "intel_season_avg",
    "l20_over",
    "l20_under",
    "l20_games_played",
    "games_played",
)


def _apply_season_tags(
    r: dict[str, Any],
    *,
    stat: PlayerSeasonStat,
    ranks: dict[str, tuple[int, int]],
    pf: str,
    line: float | None,
    side: str,
) -> bool:
    """Stamp Sea + leader fields. Returns True when the row was tagged."""
    rank_t = ranks.get(pf)
    rank = rank_t[0] if rank_t else None
    pool = rank_t[1] if rank_t else 0
    hits, n_c, rate = (0, 0, None)
    if line is not None:
        hits, n_c, rate = _consistency(stat, line=line, side=side)
        _stamp_sea_from_stat(r, stat, line=line)
    flag = leader_flag(rank)
    consistent = bool(
        rate is not None and n_c >= MIN_GAMES_CONSIST and rate >= CONSIST_RATE
    )
    r["season_prop_rank"] = rank
    r["season_prop_pool"] = pool or None
    r["season_prop_n"] = stat.n
    r["season_prop_avg"] = round(stat.avg, 2)
    r["season_line_hits"] = hits
    r["season_line_n"] = n_c
    r["season_line_hit_rate"] = None if rate is None else round(rate, 4)
    r["season_leader_flag"] = flag or None
    r["season_consistent"] = consistent
    bits: list[str] = []
    if flag and rank is not None:
        bits.append(f"{flag}#{rank}/{pool}" if pool else f"{flag}#{rank}")
    if consistent and rate is not None:
        bits.append(f"CONSIST {hits}/{n_c}")
    elif n_c >= MIN_GAMES_CONSIST and rate is not None:
        bits.append(f"sznLine {hits}/{n_c}")
    r["season_leader_tag"] = " ".join(bits) if bits else None
    return bool(bits or r.get("season_n"))


def _trim_stat_before(
    stat: PlayerSeasonStat, row_as_of: str
) -> PlayerSeasonStat | None:
    if not (stat.dates and any(d >= row_as_of for d in stat.dates)):
        return stat
    keep_vals: list[float] = []
    keep_dates: list[str] = []
    for v, d in zip(stat.values, stat.dates):
        if d < row_as_of:
            keep_vals.append(v)
            keep_dates.append(d)
    if not keep_vals:
        return None
    return PlayerSeasonStat(
        player_fold=stat.player_fold,
        player=stat.player,
        n=len(keep_vals),
        avg=sum(keep_vals) / len(keep_vals),
        values=tuple(keep_vals),
        dates=tuple(keep_dates),
    )


def annotate_rows(rows: Iterable[dict[str, Any]], *, as_of: str) -> int:
    """Stamp season leader / consistency fields onto board rows. Returns # tagged."""
    tagged = 0
    default_as_of = str(as_of)[:10]
    cache_ranks: dict[tuple[str, str, str], dict[str, tuple[int, int]]] = {}
    for r in rows:
        sport = str(r.get("sport") or "")
        sport_u = sport.strip().upper()
        if _is_period_sport(sport):
            # Never keep full-game Sea on a period line. Rows already stamped from
            # period history keep it when this host has no period DB (Railway).
            period_stamped = str(r.get("season_scope") or "").startswith("period:")
            if not period_stamped:
                for k in _SEA_CLEAR_KEYS:
                    r.pop(k, None)
            segment = _period_segment(sport_u) if _has_nba_period_history(sport_u) else None
            if not segment:
                # Other period boards still lack a period-history Sea path.
                continue
            prop = _norm_period_prop(r.get("prop") or r.get("prop_type"))
            if not prop:
                continue
            row_as_of = str(r.get("game_date") or "")[:10]
            if len(row_as_of) != 10:
                row_as_of = default_as_of
            if len(row_as_of) != 10:
                continue
            idx = _period_season_index(segment, row_as_of)
            series = idx.get(prop) or {}
            pf = _fold(r.get("player"))
            stat = series.get(pf)
            used_segment = segment
            if stat is None and segment == "1H":
                # Same fallback as step4 get_vals_nba1h: 2Q often stores cumulative 1H.
                series2 = (_period_season_index("2Q", row_as_of).get(prop) or {})
                stat = series2.get(pf)
                if stat is not None:
                    series = series2
                    used_segment = "2Q"
            if stat is None or not series:
                continue
            rank_key = (f"PERIOD:{used_segment}", prop, row_as_of)
            if rank_key not in cache_ranks:
                cache_ranks[rank_key] = _ranks_for_prop(series)
            ranks = cache_ranks[rank_key]
            trimmed = _trim_stat_before(stat, row_as_of)
            if trimmed is None:
                continue
            if period_stamped:
                for k in _SEA_CLEAR_KEYS:
                    r.pop(k, None)
            r["season_scope"] = f"period:{used_segment}"
            if _apply_season_tags(
                r,
                stat=trimmed,
                ranks=ranks,
                pf=pf,
                line=_f(r.get("line")),
                side=_row_side(r),
            ):
                tagged += 1
            continue
        family = _sport_family(sport)
        if family in {"GOLF", "TENNIS"}:
            # No reliable season box path yet (tour-level tape, not game boxes).
            continue
        prop = _canon_for_family(
            family, r.get("prop") or r.get("prop_type")
        )
        if not prop:
            continue
        row_as_of = str(r.get("game_date") or "")[:10]
        if len(row_as_of) != 10:
            row_as_of = default_as_of
        if len(row_as_of) != 10:
            continue
        idx = _season_index(family, row_as_of)
        series = idx.get(prop) or {}
        if not series:
            continue
        rank_key = (family, prop, row_as_of)
        if rank_key not in cache_ranks:
            cache_ranks[rank_key] = _ranks_for_prop(series)
        ranks = cache_ranks[rank_key]
        pf = _fold(r.get("player"))
        stat = series.get(pf)
        if stat is None and family == "MLB":
            mid = str(r.get("mlb_player_id") or "").strip()
            if mid:
                stat = series.get(mid)
        if stat is None:
            continue
        trimmed = _trim_stat_before(stat, row_as_of)
        if trimmed is None:
            continue
        if _apply_season_tags(
            r,
            stat=trimmed,
            ranks=ranks,
            pf=pf,
            line=_f(r.get("line")),
            side=_row_side(r),
        ):
            tagged += 1
    return tagged


def clamp_hit_counts(rows: Iterable[dict[str, Any]]) -> int:
    """Hits cannot exceed the games in the same window. Returns rows touched."""
    touched = 0
    pairs = (
        ("l5_over", "l5_games_played"),
        ("l5_under", "l5_games_played"),
        ("l10_over", "l10_games_played"),
        ("l10_under", "l10_games_played"),
        ("l20_over", "l20_games_played"),
        ("l20_under", "l20_games_played"),
        ("last5_over", "l5_games_played"),
        ("last5_under", "l5_games_played"),
        ("last10_over", "l10_games_played"),
        ("last10_under", "l10_games_played"),
        ("season_over_hits", "season_n"),
        ("season_under_hits", "season_n"),
    )
    for r in rows:
        changed = False
        for hit_k, n_k in pairs:
            hits = _f(r.get(hit_k))
            n = _f(r.get(n_k))
            if hits is None or n is None or n < 0:
                continue
            if hits > n:
                r[hit_k] = int(n)
                changed = True
        gp = _f(r.get("season_n"))
        if gp is None:
            gp = _f(r.get("games_played"))
        if gp is not None:
            r["history_thin"] = int(gp < 5)
        if changed:
            touched += 1
    return touched


def stamp_board_sea(rows: Iterable[dict[str, Any]], *, as_of: str) -> int:
    """Alias for Props Board: season Sea/GP/L20 (+ leader tags)."""
    n = annotate_rows(rows, as_of=as_of)
    clamp_hit_counts(rows)
    return n


def always_over_line(season_low: float) -> float | None:
    """Highest half-point line strictly below the season low.

    A season low of 0 means the player has a zero game, so no over line
    was cleared every game.
    """
    low = _f(season_low)
    if low is None or low <= 0:
        return None
    line = math.ceil(low - 1e-9) - 0.5
    if line >= low:
        line -= 1.0
    if line < 0:
        return None
    return round(line, 1)


def always_under_line(season_high: float) -> float | None:
    """Lowest half-point line strictly above the season high."""
    high = _f(season_high)
    if high is None:
        return None
    line = math.floor(high + 1e-9) + 0.5
    if line <= high:
        line += 1.0
    return round(line, 1)


def _nba_regular_season_start(as_of: str) -> str:
    try:
        from utils.nba_board_team import first_regular_season_date

        opener = first_regular_season_date(as_of=as_of)
        if opener is not None:
            return opener.isoformat()
    except Exception:
        pass
    return _season_start("NBA", as_of)


@lru_cache(maxsize=8)
def _nba_always_index(as_of: str) -> dict[str, dict[str, PlayerSeasonStat]]:
    """NBA regular-season boxes only. Preseason lows are not the season floor."""
    start = _nba_regular_season_start(as_of)
    df = _load_ref_logs("nba", start=start, as_of=as_of)
    if df.empty or "player" not in df.columns:
        return {}
    if "season_window" in df.columns:
        window = df["season_window"].astype(str).str.strip().str.lower()
        df = df[window.ne("preseason")]
    if df.empty:
        return {}
    from utils.pp_board_prop_map import categories_for_sport

    by_prop: dict[str, dict[str, PlayerSeasonStat]] = {}
    props = [c.key for c in categories_for_sport("NBA")]
    for prop in props:
        series = _player_series(df, family="NBA", prop_canon=prop, player_col="player")
        if not series:
            continue
        key = _canon_for_family("NBA", prop) or str(prop).strip().lower()
        by_prop[key] = series
        raw = str(prop).strip().lower()
        if raw and raw != key:
            by_prop[raw] = series
    return by_prop


def _always_stat_for_row(
    r: dict[str, Any], *, default_as_of: str
) -> tuple[PlayerSeasonStat | None, str]:
    sport = str(r.get("sport") or "")
    if _is_period_sport(sport):
        return None, ""
    family = _sport_family(sport)
    if family in {"GOLF", "TENNIS", ""}:
        return None, ""
    prop = _canon_for_family(family, r.get("prop") or r.get("prop_type"))
    if not prop:
        return None, ""
    row_as_of = str(r.get("game_date") or "")[:10]
    if len(row_as_of) != 10:
        row_as_of = str(default_as_of)[:10]
    if len(row_as_of) != 10:
        return None, ""
    if family == "NBA":
        idx = _nba_always_index(row_as_of)
    else:
        idx = _season_index(family, row_as_of)
    series = idx.get(prop) or {}
    stat = series.get(_fold(r.get("player")))
    if stat is None:
        return None, row_as_of
    return _trim_stat_before(stat, row_as_of), row_as_of


def stamp_season_always_lines(rows: Iterable[dict[str, Any]], *, as_of: str) -> int:
    """Stamp season low/high and the always-over / always-under lines.

    always_over_line is the line cleared in every counted season game.
    always_under_line is the line the player has not reached this season.
    Period boards are skipped: a full-game floor is the wrong sample for a
    quarter or half line.
    """
    stamped = 0
    default_as_of = str(as_of)[:10]
    for r in rows:
        if not isinstance(r, dict):
            continue
        stat, _row_as_of = _always_stat_for_row(r, default_as_of=default_as_of)
        if stat is None or not stat.values:
            continue
        low = min(stat.values)
        high = max(stat.values)
        r["season_low"] = int(low) if float(low).is_integer() else round(float(low), 2)
        r["season_high"] = int(high) if float(high).is_integer() else round(float(high), 2)
        r["season_always_n"] = int(stat.n)
        over = always_over_line(low)
        under = always_under_line(high)
        if over is None:
            r.pop("always_over_line", None)
        else:
            r["always_over_line"] = over
        if under is None:
            r.pop("always_under_line", None)
        else:
            r["always_under_line"] = under
        stamped += 1
    return stamped


def clear_caches() -> None:
    _season_index.cache_clear()
    _period_season_index.cache_clear()
    _nba_always_index.cache_clear()
