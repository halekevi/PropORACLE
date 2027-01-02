"""Props Board payload: board columns only, filtered and paged on the server."""

from __future__ import annotations

import math
from typing import Any

BOARD_KEYS = (
    "player",
    "team",
    "opp",
    "prop",
    "prop_type",
    "pick_type",
    "line",
    "dir",
    "direction",
    "side",
    "edge",
    "projection",
    "proj",
    "proj_mu",
    "projection_with_matchup",
    "standard_projection",
    "l5_avg",
    "l5_over",
    "l5_under",
    "last5_over",
    "last5_under",
    "l5_games_played",
    "l10_over",
    "l10_under",
    "last10_over",
    "last10_under",
    "l10_games_played",
    "l20_over",
    "l20_under",
    "last20_over",
    "last20_under",
    "l20_games_played",
    "gap",
    "sd",
    "games_played",
    "GP",
    "gp",
    "distribution_n",
    "history_thin",
    "history_scope",
    "l5_note",
    "l5_current_season_n",
    "season_avg",
    "season_n",
    "season_over_hits",
    "season_under_hits",
    "season_hit_pct_over",
    "season_hit_pct_under",
    "intel_season_games",
    "intel_season_hit_rate",
    "avg_vs_line",
    "max_gate",
    "line_move",
    "score_pending",
    "sport",
    "projection_id",
    "pp_projection_id",
    "pick_platform",
    "game_date",
    "game_time",
    "pos",
    "snap_pct_L3",
    "target_share_L3",
    "actual_series",
    "image_url",
    "def_tier",
    "stat_def_tier",
)


def _num(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        n = float(v)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(n):
        return None
    return n


def _side(r: dict) -> str:
    return str(r.get("dir") or r.get("direction") or r.get("side") or "").strip().upper()


def _pick(r: dict) -> str:
    return str(r.get("pick_type") or "").strip().lower()


def _prop(r: dict) -> str:
    return str(r.get("prop") or r.get("prop_type") or "")


def trim_board_row(r: dict) -> dict:
    out: dict[str, Any] = {}
    for key in BOARD_KEYS:
        if key not in r:
            continue
        val = r[key]
        if val is None or val == "":
            continue
        if key == "actual_series" and isinstance(val, list):
            val = val[:10]
        out[key] = val
    return out


BAR_CUSHION = 4.0


def l5_games(r: dict) -> list[float] | None:
    """Last 5 actuals, newest first. Prefer the board series, then stat_g1..g5."""
    series = r.get("actual_series")
    vals: list[float] = []
    if isinstance(series, list):
        for raw in series:
            n = _num(raw)
            if n is None:
                break
            vals.append(n)
            if len(vals) == 5:
                return vals
    vals = []
    for i in range(1, 6):
        n = _num(r.get(f"stat_g{i}"))
        if n is None:
            n = _num(r.get(f"g{i}"))
        if n is None:
            return None
        vals.append(n)
    return vals


def l5_bars_clear(r: dict, cushion: float = BAR_CUSHION) -> bool:
    """True when every one of the last 5 games clears tonight's line by ``cushion``."""
    line = _num(r.get("line"))
    games = l5_games(r)
    if line is None or games is None or len(games) < 5:
        return False
    side = _side(r)
    if side == "UNDER":
        return all(line - game >= cushion for game in games)
    if side == "OVER":
        return all(game - line >= cushion for game in games)
    return False


def l5_hits(r: dict) -> float | None:
    side = _side(r)
    over = _num(r["l5_over"] if r.get("l5_over") is not None else r.get("last5_over"))
    under = _num(r["l5_under"] if r.get("l5_under") is not None else r.get("last5_under"))
    if side == "UNDER":
        return under
    return over


def hits_frac(r: dict, window: str, sport: str, never_l20: set[str]) -> dict | None:
    if window == "l20" and str(sport or "").lower() in never_l20:
        return None
    side = _side(r)
    over_key = window + "_over"
    under_key = window + "_under"
    last_over = "last" + window[1:] + "_over"
    last_under = "last" + window[1:] + "_under"
    over = _num(r[over_key] if r.get(over_key) is not None else r.get(last_over))
    under = _num(r[under_key] if r.get(under_key) is not None else r.get(last_under))
    gp = _num(r.get(window + "_games_played"))
    if gp is None and over is not None and under is not None:
        gp = over + under
    if side == "UNDER":
        hits = under
    else:
        hits = over
    if hits is None or gp is None:
        return None
    if hits > gp:
        hits = gp
    return {"hits": hits, "gp": gp, "rate": (hits / gp) if gp > 0 else None}


def games_played(r: dict) -> float | None:
    for key in (
        "season_n",
        "intel_season_games",
        "GP",
        "gp",
        "games_played",
        "l10_games_played",
        "distribution_n",
        "l5_games_played",
    ):
        n = _num(r.get(key))
        if n:
            return n
    return None


def gap_of(r: dict) -> float | None:
    line = _num(r.get("line"))
    l5 = _num(r.get("l5_avg"))
    if line is None or l5 is None:
        return _num(r.get("avg_vs_line"))
    if _side(r) == "UNDER":
        return line - l5
    return l5 - line


def proj_of(r: dict) -> float | None:
    line = _num(r.get("line"))

    def try_proj(raw: Any) -> float | None:
        pj = _num(raw)
        if pj is None:
            return None
        if pj == 0 and line is not None and line >= 2:
            return None
        return pj

    for raw in (
        r.get("projection_with_matchup"),
        r.get("proj_mu"),
        r.get("projection"),
        r.get("proj"),
        r.get("standard_projection"),
    ):
        pj = try_proj(raw)
        if pj is not None:
            return pj
    edge = _num(r.get("edge"))
    if line is not None and edge is not None:
        return line + edge
    return None


def season_pct(r: dict) -> float | None:
    side = _side(r)
    n = _num(r.get("season_n"))
    over_h = _num(r.get("season_over_hits"))
    under_h = _num(r.get("season_under_hits"))
    pct_over = _num(r.get("season_hit_pct_over"))
    pct_under = _num(r.get("season_hit_pct_under"))
    intel_n = _num(r.get("intel_season_games"))
    intel_pct = _num(r.get("intel_season_hit_rate"))
    if intel_pct is not None and intel_pct <= 1:
        intel_pct *= 100
    if (n is None or n <= 0) and intel_n is not None and intel_n > 0 and intel_pct is not None:
        n = intel_n
        over_h = round((intel_pct / 100) * n)
        under_h = max(0, round(n) - round(over_h))
        pct_over = intel_pct
        pct_under = (100 * under_h) / n if n else None
    elif pct_over is None and intel_pct is not None:
        pct_over = intel_pct
    if n is None or n <= 0 or (over_h is None and pct_over is None):
        return None
    if side == "UNDER":
        if pct_under is not None:
            return pct_under
        hits = under_h if under_h is not None else (
            (pct_under / 100) * n if pct_under is not None else n - (over_h if over_h is not None else (pct_over or 0) / 100 * n)
        )
        return (100 * hits) / n
    if pct_over is not None:
        return pct_over
    hits = over_h if over_h is not None else ((pct_over or 0) / 100) * n
    return (100 * hits) / n


def _thin(r: dict) -> bool:
    if int(_num(r.get("history_thin")) or 0) == 1:
        return True
    gp = games_played(r)
    return gp is not None and gp < 5


def _sort_value(r: dict, key: str, sport: str, never_l20: set[str]):
    if key == "side":
        return _side(r)
    if key == "player":
        return str(r.get("player") or "").lower()
    if key == "team":
        return str(r.get("team") or "").lower()
    if key == "prop":
        return _prop(r).lower()
    if key == "line":
        return _num(r.get("line"))
    if key == "proj":
        return proj_of(r)
    if key == "l5_avg":
        return _num(r.get("l5_avg"))
    if key == "gap":
        return gap_of(r)
    if key == "sd":
        return _num(r.get("sd"))
    if key == "season":
        return season_pct(r)
    if key == "l10":
        h = hits_frac(r, "l10", sport, never_l20)
        return None if not h else h["rate"]
    if key == "l20":
        h = hits_frac(r, "l20", sport, never_l20)
        return None if not h else h["rate"]
    if key == "games_played":
        return games_played(r)
    return None


def _cmp(a: dict, b: dict, key: str, direction: str, sport: str, never_l20: set[str]) -> int:
    a_thin = _thin(a)
    b_thin = _thin(b)
    if a_thin != b_thin:
        return 1 if a_thin else -1
    va = _sort_value(a, key, sport, never_l20)
    vb = _sort_value(b, key, sport, never_l20)
    a_miss = va is None or va == ""
    b_miss = vb is None or vb == ""
    if a_miss != b_miss:
        return 1 if a_miss else -1
    primary = 0
    if isinstance(va, (int, float)) and isinstance(vb, (int, float)):
        primary = -1 if va < vb else (1 if va > vb else 0)
    else:
        sa = str(va)
        sb = str(vb)
        primary = -1 if sa < sb else (1 if sa > sb else 0)
    if primary:
        return primary if direction == "asc" else -primary
    if key != "gap":
        ga = gap_of(a)
        gb = gap_of(b)
        if ga is not None and gb is not None and ga != gb:
            return -1 if gb < ga else 1
    if key != "sd":
        sa = _num(a.get("sd"))
        sb = _num(b.get("sd"))
        if sa is not None and sb is not None and sa != sb:
            return -1 if sa < sb else 1
    pa = str(a.get("player") or "")
    pb = str(b.get("player") or "")
    return -1 if pa < pb else (1 if pa > pb else 0)


def _truthy(raw: Any) -> bool:
    return str(raw or "").strip().lower() in {"1", "true", "yes", "on"}


def _groups(cfg: dict, sport: str) -> list[dict]:
    sports = cfg.get("sports") if isinstance(cfg, dict) else {}
    sport_cfg = sports.get(sport) if isinstance(sports, dict) else {}
    if not isinstance(sport_cfg, dict):
        sport_cfg = {}
    groups = sport_cfg.get("groups")
    if isinstance(groups, list) and groups:
        return [g for g in groups if isinstance(g, dict)]
    return [{"name": "All props", "props": sport_cfg.get("props_catalog") or []}]


def _keep_lowest_lines(rows: list[dict]) -> list[dict]:
    """Keep one Goblin row per player, prop, and side: the lowest line.

    A tie keeps the row with the larger gap.
    """
    best: dict[tuple[str, str, str], dict] = {}
    order: list[tuple[str, str, str]] = []
    extras: list[dict] = []
    for row in rows:
        line = _num(row.get("line"))
        if line is None:
            extras.append(row)
            continue
        key = (str(row.get("player") or ""), _prop(row).strip().lower(), _side(row))
        prev = best.get(key)
        if prev is None:
            best[key] = row
            order.append(key)
            continue
        prev_line = _num(prev.get("line"))
        if prev_line is None or line < prev_line:
            best[key] = row
            continue
        if line == prev_line:
            gap = gap_of(row)
            prev_gap = gap_of(prev)
            if (gap if gap is not None else float("-inf")) > (
                prev_gap if prev_gap is not None else float("-inf")
            ):
                best[key] = row
    return [best[key] for key in order] + extras


def _prop_allowed(prop: str, group: dict | None) -> bool:
    if not group or not isinstance(group.get("props"), list) or not group.get("props"):
        return True
    want = {str(p).lower() for p in group["props"]}
    return str(prop or "").lower() in want


def query_board(rows: list, sport: str, cfg: dict, args: dict) -> dict:
    """Filter, sort, and page slim slate rows for the Props Board."""
    sport = str(sport or "").strip().lower()
    never_l20 = {str(x).lower() for x in (cfg.get("l20_never") or ["cfb", "cfb1h"])}
    groups = _groups(cfg if isinstance(cfg, dict) else {}, sport)
    try:
        group_idx = int(args.get("group") or 0)
    except (TypeError, ValueError):
        group_idx = 0
    if group_idx < 0 or group_idx >= len(groups):
        group_idx = 0
    tab = str(args.get("tab") or "Goblin").strip().lower()
    side = str(args.get("side") or "").strip().upper()
    want5 = _truthy(args.get("l5_5"))
    want4 = _truthy(args.get("l5_4"))
    want_l10_8 = _truthy(args.get("l10_8"))
    want_l10_10 = _truthy(args.get("l10_10"))
    want_lowest_goblin = _truthy(args.get("lowest_goblin"))
    want_moved = _truthy(args.get("line_moved"))
    want_bar_clear = _truthy(args.get("bar_clear"))
    sort_key = str(args.get("sort") or "gap").strip() or "gap"
    sort_dir = str(args.get("sort_dir") or "desc").strip().lower()
    if sort_dir not in {"asc", "desc"}:
        sort_dir = "desc"
    raw_size = str(args.get("page_size") or "75").strip().lower()
    export_all = raw_size in {"0", "all"}
    try:
        page_size = 75 if export_all else int(raw_size)
    except (TypeError, ValueError):
        page_size = 75
    page_size = max(1, min(page_size, 200))
    try:
        page = int(args.get("page") or 1)
    except (TypeError, ValueError):
        page = 1
    page = max(1, page)

    clean = [r for r in rows if isinstance(r, dict)]
    facets_tabs = {"goblin": 0, "demon": 0, "standard": 0}
    facets_groups = {name: [0] * len(groups) for name in facets_tabs}
    for r in clean:
        pt = _pick(r)
        if pt not in facets_tabs:
            continue
        facets_tabs[pt] += 1
        for i, group in enumerate(groups):
            if _prop_allowed(_prop(r), group):
                facets_groups[pt][i] += 1

    group = groups[group_idx] if groups else None
    matched: list[dict] = []
    for r in clean:
        if _pick(r) != tab:
            continue
        if not _prop_allowed(_prop(r), group):
            continue
        if side and _side(r) != side:
            continue
        if want_moved and not r.get("line_move"):
            continue
        l5 = l5_hits(r)
        if want5 or want4:
            ok = False
            if want5 and l5 is not None and round(l5) == 5:
                ok = True
            if want4 and l5 is not None and round(l5) == 4:
                ok = True
            if not ok:
                continue
        if want_l10_8 or want_l10_10:
            l10 = hits_frac(r, "l10", sport, never_l20)
            ok_l10 = False
            if want_l10_8 and l10 and l10["hits"] is not None and round(l10["hits"]) >= 8:
                ok_l10 = True
            if want_l10_10 and l10 and l10["hits"] is not None and round(l10["hits"]) == 10:
                ok_l10 = True
            if not ok_l10:
                continue
        if want_bar_clear and not l5_bars_clear(r):
            continue
        matched.append(r)

    if want_lowest_goblin and tab == "goblin":
        matched = _keep_lowest_lines(matched)

    counts: dict[str, int] = {}
    for r in matched:
        player = str(r.get("player") or "")
        counts[player] = counts.get(player, 0) + 1

    matched.sort(key=lambda r: _SortKey(r, sort_key, sort_dir, sport, never_l20))
    total = len(matched)
    if export_all:
        page_rows = matched
        page = 1
        page_size = total
    else:
        start = (page - 1) * page_size
        if start >= total and total:
            page = max(1, math.ceil(total / page_size))
            start = (page - 1) * page_size
        page_rows = matched[start : start + page_size]

    out_rows = []
    for r in page_rows:
        slim = trim_board_row(r)
        slim["pb_multi"] = counts.get(str(r.get("player") or ""), 0) > 1
        out_rows.append(slim)

    period_pending = any(
        str(r.get("history_scope") or "") == "period_pending"
        or str(r.get("l5_note") or "") == "full_game_proxy_cleared"
        for r in clean
    )
    return {
        "rows": out_rows,
        "total": total,
        "page": page,
        "page_size": page_size if not export_all else total,
        "pages": 1 if export_all or page_size <= 0 else max(1, math.ceil(total / page_size) if page_size else 1),
        "facets": {"tabs": facets_tabs, "groups": facets_groups},
        "period_pending": period_pending,
        "view": "board",
    }


class _SortKey:
    def __init__(self, row: dict, key: str, direction: str, sport: str, never_l20: set[str]):
        self.row = row
        self.key = key
        self.direction = direction
        self.sport = sport
        self.never_l20 = never_l20

    def __lt__(self, other: "_SortKey") -> bool:
        return _cmp(self.row, other.row, self.key, self.direction, self.sport, self.never_l20) < 0
