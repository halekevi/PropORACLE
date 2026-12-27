"""Player headshot URLs for the props board, built from local pipeline files.

PrizePicks images saved in step1 win. Otherwise the URL comes from the league or
ESPN athlete id already stored by the pipeline. No network calls are made here.
"""
from __future__ import annotations

import re
import unicodedata
from functools import lru_cache
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]

_SUFFIX = re.compile(r"\s(jr|sr|ii|iii|iv|v)$")
_FAMILIES = ("WNBA", "NBA", "WCBB", "CBB", "CFB", "NFL", "NHL", "MLB", "SOCCER", "TENNIS", "GOLF")

_ESPN = {
    "NFL": "nfl",
    "CFB": "college-football",
    "CBB": "mens-college-basketball",
    "WCBB": "womens-college-basketball",
    "WNBA": "wnba",
    "NBA": "nba",
}


def family_of(sport: object) -> str:
    s = str(sport or "").strip().upper()
    if s == "EUROGOLF":
        return "GOLF"
    return next((f for f in _FAMILIES if s.startswith(f)), "")


def name_key(name: object) -> str:
    t = unicodedata.normalize("NFKD", str(name or "")).encode("ascii", "ignore").decode().lower()
    t = t.replace(".", "").replace("'", "")
    t = " ".join(re.sub(r"[^a-z0-9]+", " ", t).split())
    return _SUFFIX.sub("", t)


def _team(v: object) -> str:
    t = str(v or "").strip().upper()
    return "" if t in {"NAN", "NONE"} else t


def _id(v: object) -> str:
    s = str(v if v is not None else "").strip()
    if s.endswith(".0"):
        s = s[:-2]
    return s if s.isdigit() and s != "0" else ""


def espn_url(family: str, aid: object) -> str:
    league, i = _ESPN.get(family), _id(aid)
    if not league or not i:
        return ""
    return f"https://a.espncdn.com/combiner/i?img=/i/headshots/{league}/players/full/{i}.png&w=96&h=70"


def league_url(family: str, pid: object) -> str:
    i = _id(pid)
    if not i:
        return ""
    if family == "NHL":
        return f"https://assets.nhle.com/mugs/nhl/latest/{i}.png"
    if family == "NBA":
        return f"https://cdn.nba.com/headshots/nba/latest/260x190/{i}.png"
    if family == "MLB":
        return f"https://img.mlbstatic.com/mlb-photos/image/upload/w_120,q_auto:best/v1/people/{i}/headshot/67/current"
    return ""


class HeadshotIndex:
    def __init__(self) -> None:
        self.by_team: dict[tuple[str, str], str] = {}
        self.by_name: dict[str, set[str]] = {}

    def add(self, name: object, team: object, url: str) -> None:
        k = name_key(name)
        if not k or not url or "+" in str(name):
            return
        t = _team(team)
        if t:
            self.by_team.setdefault((k, t), url)
        self.by_name.setdefault(k, set()).add(url)

    def get(self, name: object, team: object) -> str:
        k = name_key(name)
        hit = self.by_team.get((k, _team(team)))
        if hit:
            return hit
        urls = self.by_name.get(k)
        return next(iter(urls)) if urls and len(urls) == 1 else ""


_NAME_COLS = ("player", "player_name", "athlete_name", "player_norm", "display_name")
_TEAM_COLS = ("team", "team_abbr", "latest_team")
_LEAGUE_ID = {"NHL": "nhl_player_id", "NBA": "nba_player_id", "MLB": "mlb_player_id"}
_ESPN_ID = ("espn_athlete_id", "ESPN_ATHLETE_ID", "athlete_id", "espn_id")
_WANTED = {*_NAME_COLS, *_TEAM_COLS, *_LEAGUE_ID.values(), *_ESPN_ID, "image_url"}


def _read(path: Path) -> pd.DataFrame:
    try:
        if path.suffix == ".parquet":
            import pyarrow.parquet as pq

            cols = [c for c in pq.read_schema(path).names if c in _WANTED]
            return pd.read_parquet(path, columns=cols)
        return pd.read_csv(path, usecols=lambda c: c in _WANTED, dtype=str, low_memory=False)
    except Exception:
        return pd.DataFrame()


def _add_frame(idx: HeadshotIndex, df: pd.DataFrame, family: str, kind: str) -> None:
    if df.empty:
        return
    ncol = next((c for c in _NAME_COLS if c in df.columns), None)
    tcol = next((c for c in _TEAM_COLS if c in df.columns), None)
    if kind == "pp":
        vcol, make = "image_url", lambda v: str(v).strip() if str(v).startswith("http") else ""
    elif kind == "league":
        vcol, make = _LEAGUE_ID.get(family), lambda v: league_url(family, v)
    else:
        vcol, make = next((c for c in _ESPN_ID if c in df.columns), None), lambda v: espn_url(family, v)
    if not ncol or not vcol or vcol not in df.columns:
        return
    cols = [ncol, vcol] + ([tcol] if tcol else [])
    sub = df[cols].dropna(subset=[ncol, vcol]).drop_duplicates()
    teams = sub[tcol] if tcol else [""] * len(sub)
    for n, v, t in zip(sub[ncol], sub[vcol], teams):
        idx.add(n, t, make(v))


def _dated_files(root: Path, family: str, date: str) -> list[Path]:
    day = root / "outputs" / date
    if not day.is_dir():
        return []
    fam = family.lower()
    out: list[Path] = []
    for d in sorted(day.iterdir(), key=lambda p: (p.name != fam, p.name)):
        if not d.is_dir() or not (d.name.startswith(fam) or (fam == "golf" and d.name == "eurogolf")):
            continue
        for p in sorted(d.glob("step[1-5]*.csv")):
            if ".pre_" in p.name:
                continue
            out.append(p)
    return out


def _reference_files(root: Path, family: str) -> list[Path]:
    refs = {
        "NFL": ["data/game_logs/nfl_player_games.parquet"],
        "CFB": [
            "Sports/CFB/data/reference/pp_to_espn_id_map.csv",
            "Sports/CFB/data/reference/ncaa_football_athletes_master.csv",
            "data/game_logs/cfb_player_games_v2.parquet",
        ],
        "CBB": ["Sports/CBB/data/reference/ncaa_mbb_athletes_master.csv"],
        "WCBB": ["Sports/CBB/data/reference/ncaa_wbb_athletes_master.csv"],
        "NHL": ["Sports/NHL/nhl_id_cache.csv"],
    }.get(family, [])
    return [root / r for r in refs if (root / r).is_file()]


def _nflverse(root: Path) -> pd.DataFrame:
    p = root / "Sports/NFL/data/cache/nflverse/players_players.parquet"
    if not p.is_file():
        return pd.DataFrame()
    try:
        df = pd.read_parquet(p, columns=["display_name", "espn_id", "latest_team", "last_season"])
    except Exception:
        return pd.DataFrame()
    season = pd.to_numeric(df["last_season"], errors="coerce")
    df = df[season >= season.max() - 1].copy()
    df["latest_team"] = df["latest_team"].replace({"JAX": "JAC", "LA": "LAR"})
    return df


@lru_cache(maxsize=32)
def headshot_indexes(family: str, date: str, root: Path = ROOT) -> tuple[HeadshotIndex, ...]:
    """PrizePicks images, league ids, then ESPN ids, each searched in that order."""
    frames = [_read(p) for p in _dated_files(root, family, date)]
    refs = [_read(p) for p in _reference_files(root, family)]
    if family == "NFL":
        refs.append(_nflverse(root))
    out = []
    for kind in ("pp", "league", "espn"):
        idx = HeadshotIndex()
        for df in frames + refs:
            _add_frame(idx, df, family, kind)
        out.append(idx)
    return tuple(out)


def fill_headshots(rows: list[dict], date: str, root: Path = ROOT) -> int:
    """Set image_url on rows that lack one. Returns the number filled."""
    filled = 0
    for r in rows:
        if r.get("image_url"):
            continue
        player = str(r.get("player") or "")
        fam = family_of(r.get("sport"))
        if not fam or not player or "+" in player:
            continue
        for idx in headshot_indexes(fam, date, root):
            url = idx.get(player, r.get("team"))
            if url:
                r["image_url"] = url
                filled += 1
                break
    return filled
