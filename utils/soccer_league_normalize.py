"""Canonical ESPN soccer league slugs for proporacle_ref.soccer.league.

Older ingest paths wrote display names (MLS, LaLiga, Serie A, …) while
build_boxscore_ref / fetch_actuals write ESPN slugs (usa.1, esp.1, …).
Hit-rate attach is by espn_player_id (not league), but competition gates,
defense joins, and league-sliced studies split history when both forms coexist.

Canonical form is the ESPN slug. Names map onto the matching slug.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Optional

# Display / alternate labels → ESPN slug. Keys are uppercased, spaces collapsed.
NAME_TO_SLUG: dict[str, str] = {
    # Big five + Americas
    "MLS": "usa.1",
    "MAJORLEAGUESOCCER": "usa.1",
    "NWSL": "usa.nwsl",
    "LALIGA": "esp.1",
    "LALIGA1": "esp.1",
    "LALIGAEA": "esp.1",
    "LALIGA2": "esp.2",
    "LALIGAHYPERMOTION": "esp.2",
    "SERIEA": "ita.1",
    "SERIEB": "ita.2",
    # Liga MX / MLS already mapped below; display names fold via _fold_label.
    "BUNDESLIGA": "ger.1",
    "2.BUNDESLIGA": "ger.2",
    "2BUNDESLIGA": "ger.2",
    "LIGUE1": "fra.1",
    "LIGUE2": "fra.2",
    "PREMIERLEAGUE": "eng.1",
    "EPL": "eng.1",
    "CHAMPIONSHIP": "eng.2",
    "EFLCHAMPIONSHIP": "eng.2",
    "EFLCUP": "eng.league_cup",
    "CARABAOCUP": "eng.league_cup",
    "LEAGUECUP": "eng.league_cup",
    "LEAGUEONE": "eng.3",
    "LEAGUETWO": "eng.4",
    "FACUP": "eng.fa",
    # LatAm
    "LIGAMX": "mex.1",
    "LIGAMX,APERTURA": "mex.1",
    "LIGAMX,CLAUSURA": "mex.1",
    "LIGAMXAPERTURA": "mex.1",
    "LIGAMXCLAUSURA": "mex.1",
    "ARGENTINA": "arg.1",
    "LIGAPROFESIONAL": "arg.1",
    "LIGAPROFESIONALDEFUTBOL": "arg.1",
    "BRAZIL": "bra.1",
    "BRAZILSERIEA": "bra.1",
    "BRASILEIRAO": "bra.1",
    "BRASILEIRAOBETANO": "bra.1",
    "COPADOBRASIL": "bra.copa_do_brazil",
    "COPABETANODOBRASIL": "bra.copa_do_brazil",
    "PRIMERAA": "col.1",
    "LIGAPROSERIEA": "ecu.1",
    # UEFA / FIFA
    "UCL": "uefa.champions",
    "UEFACHAMPIONSLEAGUE": "uefa.champions",
    "UEL": "uefa.europa",
    "UEFAEUROPALEAGUE": "uefa.europa",
    "UEFACONFERENCELEAGUE": "uefa.europa.conf",
    "UEFANATIONSLEAGUE": "uefa.nations",
    "UEFANATIONS": "uefa.nations",
    "FIFAWORLDCUP": "fifa.world",
    "WORLDCUP": "fifa.world",
    "CLUBFRIENDLYGAMES": "fifa.friendly",
    "INTERNATIONALFRIENDLYGAMES": "fifa.friendly",
    "FIFAFRIENDLIES": "fifa.friendly",
    "WORLDCUPQUAL.UEFA": "fifa.worldq.uefa",
    "WORLDCUPQUALUEFA": "fifa.worldq.uefa",
    # Cups / other tracked
    "LEAGUESCUP": "concacaf.leagues.cup",
    "CONCACAFCHAMPIONSCUP": "concacaf.champions",
    "CONMEBOLLIBERTADORES": "conmebol.libertadores",
    "CONMEBOLSUDAMERICANA": "conmebol.sudamericana",
    "SAUDIPROLEAGUE": "ksa.1",
    "COPPAITALIA": "ita.coppa_italia",
    "DFBPOKAL": "ger.dfb_pokal",
    "COPADELREY": "esp.copa_del_rey",
    "KINGSCUP": "ksa.kings_cup",
    "SCOTTISHPREMIERSHIP": "sco.1",
    "LIGAPORTUGALBETCLIC": "por.1",
    "LIGAPORTUGAL": "por.1",
    "EREDIVISIE": "ned.1",
    "VRIENDENLOTERIJEREDIVISIE": "ned.1",
    "MLSNEXTPRO": "usa.mls.np",
}

# Slug → short display (optional helpers / defense joins).
SLUG_TO_NAME: dict[str, str] = {
    "usa.1": "MLS",
    "usa.nwsl": "NWSL",
    "esp.1": "La Liga",
    "ita.1": "Serie A",
    "ita.2": "Serie B",
    "ger.1": "Bundesliga",
    "fra.1": "Ligue 1",
    "eng.1": "EPL",
    "eng.2": "Championship",
    "eng.league_cup": "EFL Cup",
    "mex.1": "Liga MX",
    "arg.1": "Argentina",
    "bra.1": "Brasileirao",
    "ger.2": "2. Bundesliga",
    "por.1": "Liga Portugal",
    "ned.1": "Eredivisie",
    "aus.1": "A-League",
    "uefa.champions": "UCL",
    "uefa.europa": "UEL",
    "uefa.nations": "UEFA Nations League",
    "fifa.world": "FIFA World Cup",
    "fifa.friendly": "FIFA Friendlies",
    "ksa.1": "Saudi Pro League",
    "col.1": "Primera A",
    "ecu.1": "LigaPro Serie A",
}


def _fold_label(raw: object) -> str:
    s = str(raw or "").strip()
    if not s:
        return ""
    # Unicode fold for Brasileirão etc.
    s = (
        s.replace("ã", "a")
        .replace("Ã", "A")
        .replace("á", "a")
        .replace("é", "e")
        .replace("í", "i")
        .replace("ó", "o")
        .replace("ú", "u")
        .replace("ñ", "n")
    )
    s = s.upper()
    s = re.sub(r"\s+", "", s)
    s = s.replace("_", "")
    return s


def is_espn_slug(raw: object) -> bool:
    s = str(raw or "").strip().lower()
    if not s or " " in s:
        return False
    # usa.1, uefa.champions, fifa.worldq.uefa, eng.league_cup
    return bool(re.match(r"^[a-z0-9]+(?:\.[a-z0-9_]+)+$", s))


def normalize_soccer_league(raw: object) -> str:
    """Return ESPN slug when known; otherwise original stripped string."""
    s = str(raw or "").strip()
    if not s or s.upper() in {"NAN", "NONE", "NULL", "SOCCER", "—", "-"}:
        return ""
    if is_espn_slug(s):
        return s.lower()
    folded = _fold_label(s)
    if folded in NAME_TO_SLUG:
        return NAME_TO_SLUG[folded]
    # Soft prefixes for compound labels (e.g. "Liga MX, Apertura").
    # Longest key first; require next char to be non-alnum so "LaLiga 2"
    # does not collapse into "LaLiga".
    for key, slug in sorted(NAME_TO_SLUG.items(), key=lambda kv: -len(kv[0])):
        if len(key) < 6:
            continue
        if folded.startswith(key):
            rest = folded[len(key) :]
            if not rest or not rest[0].isalnum():
                return slug
    return s

def competition_key_league(raw: object) -> str:
    """Upper slug (or folded name) for competition_history keys."""
    norm = normalize_soccer_league(raw)
    if not norm:
        return ""
    if is_espn_slug(norm):
        return norm.upper()
    return _fold_label(norm)


def display_name(raw: object) -> Optional[str]:
    slug = normalize_soccer_league(raw)
    if not slug:
        return None
    return SLUG_TO_NAME.get(slug.lower(), slug)


def is_board_only_league(raw: object) -> bool:
    """True for PrizePicks board tags (SOCCER / SOCCER1H), not a competition."""
    s = str(raw or "").strip().upper().replace(" ", "")
    if not s or s in {"NAN", "NONE", "NULL", "—", "-"}:
        return True
    if s.startswith("WORLDCUP"):
        return False
    return s in {
        "SOCCER",
        "SOCCER1H",
        "SOCCER2H",
        "SOCCERSZN",
        "FOOTBALL",
    }


def is_established_club_league(raw: object) -> bool:
    """Club competitions with durable history — never thin-gated."""
    slug = normalize_soccer_league(raw)
    if not slug:
        return False
    # Friendlies / one-off cups stay outside this set even if named.
    if slug.lower() in {
        "fifa.friendly",
        "fifa.world",
        "fifa.worldq.uefa",
        "uefa.nations",
    }:
        return False
    return slug.lower() in SLUG_TO_NAME or slug.lower() in {
        s.lower() for s in NAME_TO_SLUG.values()
    }


def _fold_token(raw: object) -> str:
    s = str(raw or "").casefold()
    # Match PP codes like KÖLN against cache KOLN / Köln.
    for a, b in (
        ("ä", "a"),
        ("ö", "o"),
        ("ü", "u"),
        ("ß", "ss"),
        ("á", "a"),
        ("é", "e"),
        ("í", "i"),
        ("ó", "o"),
        ("ú", "u"),
        ("ñ", "n"),
        ("ã", "a"),
        ("ç", "c"),
    ):
        s = s.replace(a, b)
    return re.sub(r"[^a-z0-9]+", "", s)


# Cup / national competitions — prefer domestic club league when both appear.
_CUP_DISPLAY = frozenset(
    {
        "UCL",
        "UEL",
        "UEFA Nations League",
        "FIFA Friendlies",
        "FIFA World Cup",
        "EFL Cup",
        "Leagues Cup",
    }
)

# PrizePicks board codes → team_pp / TEAM keys in the defense slate.
_PP_TEAM_ALIASES: dict[str, str] = {
    "INTER": "INTERNAZIONALE",
    "FCBAYERN": "BAYERNMUNICH",
    "BAYERN": "BAYERNMUNICH",
    "MGLADBACH": "GLADBACH",
    "BORUSSIAMONCHENGLADBACH": "GLADBACH",
    "HOLSTEIN": "HOLSTEINKIEL",
    "PSG": "PARISSAINTGERMAIN",
    "MANUTD": "MANCHESTERUNITED",
    "MANCITY": "MANCHESTERCITY",
    "SPURS": "TOTTENHAM",
    "ATHLETICOMG": "ATLETICOMG",
}


def _pick_display_league(raw_values) -> str:
    """Majority domestic display name; cups only if no domestic signal."""
    counts: dict[str, int] = {}
    for raw in raw_values:
        disp = display_name(raw) or ""
        if not disp:
            continue
        counts[disp] = counts.get(disp, 0) + 1
    if not counts:
        return ""
    domestic = {k: v for k, v in counts.items() if k not in _CUP_DISPLAY}
    pool = domestic or counts
    return max(pool.items(), key=lambda kv: kv[1])[0]


def _set_team_display(team_map: dict[str, str], raw_team: object, disp: str) -> None:
    key = _fold_token(raw_team)
    if not key or not disp:
        return
    # First write wins; do not let a later minority league overwrite a club.
    team_map.setdefault(key, disp)


def _resolve_team_key(team: object, team_map: dict[str, str]) -> str:
    key = _fold_token(team)
    if not key:
        return ""
    if key in team_map:
        return team_map[key]
    alias = _PP_TEAM_ALIASES.get(key.upper()) or _PP_TEAM_ALIASES.get(key)
    if alias:
        # alias values are already folded-ish; also try raw alias string fold
        for cand in (alias, _fold_token(alias)):
            if cand in team_map:
                return team_map[cand]
    return ""


_LOOKUPS_CACHE: tuple[dict[str, str], dict[str, str], dict[str, str]] | None = None


def load_competition_lookups(
    repo_root: Optional[Path] = None,
) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """Return (team_fold→display, player_fold→display, espn_id→display).

    Priority for ids: boxscore ``soccer.league`` (domestic majority), then roster
    cache. Team keys prefer PrizePicks codes (`team_pp` / `team_slate`) — never
    the noisy slate ``team`` column. Player map only keeps single-competition names.
    """
    global _LOOKUPS_CACHE
    if repo_root is None and _LOOKUPS_CACHE is not None:
        return _LOOKUPS_CACHE

    root = Path(repo_root) if repo_root else Path(__file__).resolve().parent.parent
    team_map: dict[str, str] = {}
    player_map: dict[str, str] = {}
    id_map: dict[str, str] = {}

    try:
        import sqlite3

        from utils.proporacle_ref_db import resolve_ref_db

        ref_db = resolve_ref_db(root=root, allow_missing=True)
        if ref_db.is_file():
            con = sqlite3.connect(str(ref_db))
            try:
                rows = con.execute(
                    """
                    SELECT espn_player_id, league, COUNT(*) AS c
                    FROM soccer
                    WHERE espn_player_id IS NOT NULL AND TRIM(espn_player_id) != ''
                      AND league IS NOT NULL AND TRIM(league) != ''
                    GROUP BY espn_player_id, league
                    """
                ).fetchall()
            finally:
                con.close()
            by_id: dict[str, list[tuple[str, int]]] = {}
            for aid, lg, c in rows:
                by_id.setdefault(str(aid).strip(), []).append((str(lg), int(c)))
            for aid, pairs in by_id.items():
                flat = []
                for lg, c in pairs:
                    flat.extend([lg] * max(c, 1))
                disp = _pick_display_league(flat)
                if disp:
                    id_map[aid] = disp
    except Exception:
        pass

    top3 = root / "Sports" / "Soccer" / "data" / "soccer_top3_vs_defense_slate.csv"
    if top3.is_file():
        try:
            import pandas as pd

            usecols = ["TEAM", "league", "PLAYER_NAME", "team_pp", "team_slate"]
            header = pd.read_csv(top3, nrows=0).columns.tolist()
            cols = [c for c in usecols if c in header]
            df = pd.read_csv(top3, usecols=cols, dtype=str).fillna("")
            # PP short codes only — do not use the noisy free-text ``team`` column.
            for col in ("team_pp", "team_slate", "TEAM"):
                if col not in df.columns:
                    continue
                for team, g in df.groupby(col):
                    if not str(team).strip():
                        continue
                    # TEAM often duplicates team_pp; skip long stadium-style names
                    # unless they are the PP code itself (e.g. SWANSEA).
                    if col == "TEAM" and "team_pp" in df.columns:
                        pp = str(g["team_pp"].value_counts().index[0] or "")
                        if pp and _fold_token(team) != _fold_token(pp) and len(str(team)) > 18:
                            continue
                    disp = _pick_display_league(g["league"].tolist())
                    if disp:
                        _set_team_display(team_map, team, disp)
            if "PLAYER_NAME" in df.columns:
                for player, g in df.groupby("PLAYER_NAME"):
                    if not str(player).strip():
                        continue
                    disp = _pick_display_league(g["league"].tolist())
                    leagues = sorted(
                        {
                            display_name(x) or str(x)
                            for x in g["league"].tolist()
                            if str(x).strip()
                        }
                    )
                    leagues = [x for x in leagues if x and x not in _CUP_DISPLAY]
                    if len(set(leagues)) == 1:
                        player_map[_fold_token(player)] = leagues[0]
                    elif disp and disp not in _CUP_DISPLAY:
                        # only if cups were the only alternate noise
                        alts = {
                            display_name(x) or str(x)
                            for x in g["league"].tolist()
                            if str(x).strip()
                        }
                        alts = {a for a in alts if a and a not in _CUP_DISPLAY}
                        if len(alts) == 1:
                            player_map[_fold_token(player)] = next(iter(alts))
        except Exception:
            pass

    roster = root / "Sports" / "Soccer" / "soccer_roster_cache.csv"
    if roster.is_file():
        try:
            import pandas as pd

            cdf = pd.read_csv(roster, dtype=str).fillna("")
            if "league" in cdf.columns:
                for _, rr in cdf.iterrows():
                    disp = display_name(rr.get("league"))
                    if not disp:
                        continue
                    aid = str(rr.get("espn_athlete_id") or "").strip()
                    tnorm = str(rr.get("team_norm") or "").strip()
                    if aid:
                        id_map.setdefault(aid, disp)
                    if tnorm:
                        _set_team_display(team_map, tnorm, disp)
        except Exception:
            pass
    if repo_root is None:
        _LOOKUPS_CACHE = (team_map, player_map, id_map)
    return team_map, player_map, id_map


def resolve_competition_display(
    *,
    league: object = "",
    team: object = "",
    player: object = "",
    espn_player_id: object = "",
    team_map: dict[str, str] | None = None,
    player_map: dict[str, str] | None = None,
    id_map: dict[str, str] | None = None,
) -> str:
    """Competition label for graded_props / analysis (MLS, EPL, La Liga, …)."""
    raw = str(league or "").strip()
    if raw.upper().startswith("WORLDCUP"):
        return raw
    if raw and not is_board_only_league(raw):
        return display_name(raw) or raw

    if team_map is None or player_map is None or id_map is None:
        team_map, player_map, id_map = load_competition_lookups()

    # Order: ESPN id → PP team → unique player name.
    aid = str(espn_player_id or "").strip()
    if aid and "||" not in aid and aid in id_map:
        return id_map[aid]
    if "||" in aid:
        for part in aid.split("||"):
            part = part.strip()
            if part in id_map:
                return id_map[part]

    t = _resolve_team_key(team, team_map)
    if t:
        return t
    p = player_map.get(_fold_token(player), "")
    if p:
        return p
    return ""


def enrich_soccer_competition_league(
    df,
    *,
    league_col: str = "league",
    team_col: str = "team",
    player_col: str = "player",
    espn_id_col: str = "espn_player_id",
    overwrite_board_tag: bool = True,
):
    """Fill/replace board-only Soccer ``league`` with competition display names."""
    import pandas as pd

    if df is None or getattr(df, "empty", True):
        return df
    out = df.copy()
    if league_col not in out.columns:
        out[league_col] = ""
    # Resolve column aliases
    if team_col not in out.columns:
        for alt in ("Team", "team_abbr", "pp_team"):
            if alt in out.columns:
                team_col = alt
                break
    if player_col not in out.columns:
        for alt in ("Player", "player_name"):
            if alt in out.columns:
                player_col = alt
                break
    if espn_id_col not in out.columns:
        for alt in ("espn_athlete_id", "ESPN ID"):
            if alt in out.columns:
                espn_id_col = alt
                break

    team_map, player_map, id_map = load_competition_lookups()
    leagues = out[league_col].astype(str)
    need = leagues.map(is_board_only_league) if overwrite_board_tag else leagues.str.strip().eq("")
    # Always keep WORLDCUP*
    need = need & ~leagues.str.upper().str.startswith("WORLDCUP")
    if not need.any():
        # Still normalize non-board known labels to display form
        out[league_col] = leagues.map(
            lambda v: display_name(v) or v if not is_board_only_league(v) else v
        )
        return out

    teams = out[team_col].astype(str) if team_col in out.columns else pd.Series("", index=out.index)
    players = (
        out[player_col].astype(str) if player_col in out.columns else pd.Series("", index=out.index)
    )
    eids = (
        out[espn_id_col].astype(str)
        if espn_id_col in out.columns
        else pd.Series("", index=out.index)
    )
    resolved = []
    for i in out.index:
        if not bool(need.loc[i]):
            cur = str(out.at[i, league_col] or "")
            resolved.append(display_name(cur) or cur)
            continue
        resolved.append(
            resolve_competition_display(
                league=out.at[i, league_col],
                team=teams.loc[i] if i in teams.index else "",
                player=players.loc[i] if i in players.index else "",
                espn_player_id=eids.loc[i] if i in eids.index else "",
                team_map=team_map,
                player_map=player_map,
                id_map=id_map,
            )
            or ""
        )
    out[league_col] = resolved
    return out
