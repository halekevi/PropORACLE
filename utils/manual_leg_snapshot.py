"""Attach pre-game board features to manual /account slip legs (0 PrizePicks calls).

Anti-lookahead: use the latest local board whose ``fetched_at`` is strictly before
both the slip ``placed_at`` and the leg's game start. Never read a post-game board.
"""
from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")

REPO = Path(__file__).resolve().parents[1]


def _fold(raw: object) -> str:
    return " ".join(str(raw or "").strip().lower().replace(".", "").split())


def _num(raw: object) -> float | None:
    try:
        if raw is None or str(raw).strip() == "":
            return None
        v = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(v):
        return None
    return v


def parse_dt(raw: object) -> datetime | None:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=ET)
    return dt.astimezone(timezone.utc)


def _pick_norm(raw: object) -> str:
    s = str(raw or "").strip().lower()
    if "gob" in s:
        return "Goblin"
    if "demon" in s:
        return "Demon"
    return "Standard"


def _dir_norm(raw: object) -> str:
    s = str(raw or "").strip().upper()
    if s in ("U", "UNDER", "LOWER"):
        return "UNDER"
    if s in ("O", "OVER", "HIGHER"):
        return "OVER"
    return s


@dataclass(frozen=True)
class BoardCandidate:
    path: Path
    sport: str
    slate_date: str
    fetched_at: datetime
    loader: Callable[[], list[dict[str, Any]]]


def _file_mtime_utc(path: Path) -> datetime:
    return datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)


def _rows_from_frame(frame) -> list[dict[str, Any]]:
    if frame is None or getattr(frame, "empty", True):
        return []
    return frame.where(frame.notna(), None).to_dict(orient="records")


def _load_table(path: Path) -> list[dict[str, Any]]:
    import pandas as pd

    if path.suffix.lower() in {".xlsx", ".xlsm"}:
        return _rows_from_frame(pd.read_excel(path))
    if path.suffix.lower() == ".csv":
        return _rows_from_frame(pd.read_csv(path))
    if path.suffix.lower() == ".json":
        payload = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(payload, list):
            return [r for r in payload if isinstance(r, dict)]
        if isinstance(payload, dict):
            for key in ("rows", "props", "data"):
                if isinstance(payload.get(key), list):
                    return [r for r in payload[key] if isinstance(r, dict)]
            sports = payload.get("sports")
            if isinstance(sports, dict):
                out: list[dict[str, Any]] = []
                for sport, rows in sports.items():
                    if not isinstance(rows, list):
                        continue
                    for row in rows:
                        if isinstance(row, dict):
                            item = dict(row)
                            item.setdefault("sport", str(sport).upper())
                            out.append(item)
                return out
        return []
    return []


def _board_fetched_at(path: Path, rows: list[dict[str, Any]] | None = None) -> datetime:
    rows = rows if rows is not None else []
    stamps: list[datetime] = []
    for row in rows[:50]:
        for key in ("fetched_at", "board_fetched_at", "line_asof", "generated_at"):
            dt = parse_dt(row.get(key))
            if dt is not None:
                stamps.append(dt)
                break
    if stamps:
        return max(stamps)
    # JSON wrappers sometimes stamp at top level — caller may pass empty rows.
    return _file_mtime_utc(path)


def discover_board_candidates(
    sport: str,
    slate_date: str,
    *,
    root: Path | None = None,
) -> list[BoardCandidate]:
    """Local step8 / step1 / slate JSON boards for sport+slate (no network)."""
    root = Path(root or REPO)
    sport_u = str(sport or "").strip().upper()
    sport_l = sport_u.lower()
    day = str(slate_date or "").strip()[:10]
    if not sport_u or len(day) != 10:
        return []

    paths: list[Path] = []
    out_day = root / "outputs" / day
    sport_dir = out_day / sport_l
    patterns = [
        out_day / f"step8_{sport_l}_direction_clean_{day}.csv",
        out_day / f"step8_{sport_l}_direction_clean_{day}.xlsx",
        sport_dir / "step8_all_direction.csv",
        sport_dir / "step8_all_direction_clean.xlsx",
        sport_dir / f"step8_{sport_l}_direction_clean.csv",
        sport_dir / f"step8_{sport_l}_direction_clean.xlsx",
        sport_dir / f"step1_*{sport_l}*.csv",
        sport_dir / "step1_pp_props_today.csv",
        sport_dir / f"step1_{sport_l}_props.csv",
        root / "ui_runner" / "templates" / f"slate_sport_{sport_l}.json",
        root / "ui_runner" / "runtime" / f"slate_sport_{sport_l}.json",
        root / "ui_runner" / "templates" / "slate_latest.json",
        root / "ui_runner" / "runtime" / "slate_latest.json",
    ]
    for pat in patterns:
        if "*" in pat.name:
            paths.extend(sorted(pat.parent.glob(pat.name)))
        else:
            paths.append(pat)

    seen: set[Path] = set()
    cands: list[BoardCandidate] = []
    for path in paths:
        path = Path(path)
        if path in seen or not path.is_file():
            continue
        seen.add(path)

        def _loader(p: Path = path, sp: str = sport_u) -> list[dict[str, Any]]:
            rows = _load_table(p)
            # slate_latest: filter to this sport only
            if p.name == "slate_latest.json":
                rows = [
                    r
                    for r in rows
                    if _fold(r.get("sport") or sp) in {_fold(sp), _fold(p.stem)}
                    or str(r.get("sport") or "").upper() in {"", sp}
                ]
                # When sports map embeds sport key only, rows already tagged.
            out = []
            for r in rows:
                item = dict(r)
                item.setdefault("sport", sp)
                out.append(item)
            return out

        try:
            sample = _loader()
        except Exception:
            continue
        if not sample and path.name == "slate_latest.json":
            continue
        fetched = _board_fetched_at(path, sample)
        cands.append(
            BoardCandidate(
                path=path,
                sport=sport_u,
                slate_date=day,
                fetched_at=fetched,
                loader=_loader,
            )
        )
    cands.sort(key=lambda c: c.fetched_at, reverse=True)
    return cands


def select_board(
    candidates: list[BoardCandidate],
    *,
    placed_at: datetime,
    game_start: datetime | None,
) -> BoardCandidate | None:
    """Latest board strictly before placed_at and before game start (when known)."""
    placed = placed_at.astimezone(timezone.utc)
    start = game_start.astimezone(timezone.utc) if game_start is not None else None
    for cand in sorted(candidates, key=lambda c: c.fetched_at, reverse=True):
        ft = cand.fetched_at.astimezone(timezone.utc)
        if ft >= placed:
            continue
        if start is not None and ft >= start:
            continue
        return cand
    return None


def _row_player(row: dict) -> str:
    return _fold(row.get("player") or row.get("player_name"))


def _row_prop(row: dict) -> str:
    return _fold(row.get("prop_type") or row.get("prop") or row.get("stat_type"))


def _row_pick(row: dict) -> str:
    return _pick_norm(row.get("pick_type") or row.get("pick"))


def _row_dir(row: dict) -> str:
    return _dir_norm(row.get("direction") or row.get("dir"))


def match_board_row(rows: list[dict[str, Any]], leg: dict[str, Any]) -> dict[str, Any] | None:
    want_player = _fold(leg.get("player"))
    want_prop = _fold(leg.get("prop_type") or leg.get("prop"))
    want_pick = _pick_norm(leg.get("pick_type") or leg.get("pick"))
    want_dir = _dir_norm(leg.get("direction") or leg.get("dir"))
    want_line = _num(leg.get("line"))
    exact: list[dict[str, Any]] = []
    for row in rows:
        if _row_player(row) != want_player:
            continue
        if _row_prop(row) != want_prop:
            continue
        if _row_pick(row) != want_pick:
            continue
        if want_dir and _row_dir(row) and _row_dir(row) != want_dir:
            continue
        exact.append(row)
    if not exact:
        return None
    if want_line is None or len(exact) == 1:
        return exact[0]
    best = min(exact, key=lambda r: abs((_num(r.get("line")) or want_line) - want_line))
    return best


def _l5_l10(row: dict, direction: str) -> tuple[float | None, float | None]:
    side = _dir_norm(direction)
    if side == "UNDER":
        l5 = _num(row.get("l5_under") or row.get("last5_under") or row.get("l5"))
        l10 = _num(row.get("l10_under") or row.get("last10_under") or row.get("l10"))
    else:
        l5 = _num(row.get("l5_over") or row.get("last5_over") or row.get("l5"))
        l10 = _num(row.get("l10_over") or row.get("last10_over") or row.get("l10"))
    return l5, l10


def feature_snapshot_from_row(
    row: dict[str, Any],
    leg: dict[str, Any],
    *,
    board_fetched_at: datetime,
    matched: bool,
    source: str,
) -> dict[str, Any]:
    line = _num(leg.get("line") if leg.get("line") not in (None, "") else row.get("line"))
    standard = _num(
        leg.get("standard_line")
        if leg.get("standard_line") not in (None, "")
        else row.get("standard_line") or row.get("std_line")
    )
    abs_gap = None
    norm_gap = None
    if line is not None and standard is not None:
        abs_gap = round(abs(line - standard), 4)
        if abs(standard) > 0:
            norm_gap = round(abs_gap / abs(standard), 6)
    direction = _dir_norm(leg.get("direction") or leg.get("dir") or row.get("direction") or row.get("dir"))
    l5, l10 = _l5_l10(row, direction) if matched else (None, None)
    def_tier = str(row.get("DEF_TIER") or row.get("def_tier") or row.get("defense_tier") or "").strip()
    def_rank = _num(row.get("DEF_RANK") or row.get("def_rank") or row.get("OVERALL_DEF_RANK") or row.get("opp_def_rank"))
    role = str(
        row.get("usage_role_type")
        or row.get("role_tier")
        or row.get("minutes_tier")
        or row.get("role")
        or ""
    ).strip()
    minutes = _num(row.get("minutes_mean_L10") or row.get("minutes") or row.get("proj_minutes"))
    projection = _num(row.get("projection") or row.get("proj") or row.get("model_proj"))
    return {
        "sport": str(leg.get("sport") or row.get("sport") or row.get("league") or "").strip().upper(),
        "game_date": str(row.get("game_date") or row.get("board_date") or "")[:10],
        "player": str(leg.get("player") or row.get("player") or "").strip(),
        "prop_type": str(leg.get("prop_type") or leg.get("prop") or row.get("prop_type") or row.get("prop") or "").strip(),
        "direction": direction,
        "pick_type": _pick_norm(leg.get("pick_type") or row.get("pick_type")),
        "line": line,
        "standard_line": standard,
        "abs_gap": abs_gap,
        "norm_gap": norm_gap,
        "L5": l5,
        "L10": l10,
        "edge": _num(row.get("edge") or row.get("abs_edge")) if matched else None,
        "ml_prob": _num(row.get("ml_prob") or row.get("hit_prob_selected")) if matched else None,
        "defense_tier": def_tier if matched else "",
        "defense_rank": def_rank if matched else None,
        "role": role if matched else "",
        "projection": projection if matched else None,
        "minutes": minutes if matched else None,
        "board_fetched_at": board_fetched_at.astimezone(timezone.utc).replace(microsecond=0).isoformat(),
        "snapshot_matched": bool(matched),
        "snapshot_source": str(source or "live_submit"),
    }


def enrich_leg(
    leg: dict[str, Any],
    *,
    placed_at: datetime | str,
    snapshot_source: str = "live_submit",
    root: Path | None = None,
) -> dict[str, Any]:
    """Return a copy of leg with board feature snapshot fields attached."""
    out = dict(leg)
    placed = parse_dt(placed_at) if not isinstance(placed_at, datetime) else placed_at
    if placed is None:
        placed = datetime.now(timezone.utc)
    game_start = parse_dt(leg.get("start_time") or leg.get("event_start_time") or leg.get("game_start"))
    sport = str(leg.get("sport") or "").strip().upper()
    slate = str(leg.get("game_date") or leg.get("slate_date") or "")[:10]
    # slate often only on slip; caller may set on leg
    cands = discover_board_candidates(sport, slate, root=root) if sport and slate else []
    board = select_board(cands, placed_at=placed, game_start=game_start)
    if board is None:
        snap = feature_snapshot_from_row(
            {},
            out,
            board_fetched_at=placed,
            matched=False,
            source=snapshot_source,
        )
        snap["board_fetched_at"] = ""
        snap["snapshot_matched"] = False
        out.update(snap)
        return out
    try:
        rows = board.loader()
    except Exception:
        rows = []
    matched = match_board_row(rows, out) or {}
    snap = feature_snapshot_from_row(
        matched,
        out,
        board_fetched_at=board.fetched_at,
        matched=bool(matched),
        source=snapshot_source,
    )
    out.update(snap)
    return out


def enrich_legs(
    legs: list[dict[str, Any]],
    *,
    placed_at: datetime | str,
    slate_date: str = "",
    snapshot_source: str = "live_submit",
    root: Path | None = None,
) -> list[dict[str, Any]]:
    day = str(slate_date or "")[:10]
    out: list[dict[str, Any]] = []
    for leg in legs or []:
        if not isinstance(leg, dict):
            continue
        item = dict(leg)
        if day and not item.get("game_date"):
            item["game_date"] = day
        if day and not item.get("slate_date"):
            item["slate_date"] = day
        out.append(
            enrich_leg(
                item,
                placed_at=placed_at,
                snapshot_source=snapshot_source,
                root=root,
            )
        )
    return out


def backfill_snapshot_on_placed_row(
    row: dict[str, Any],
    *,
    root: Path | None = None,
) -> dict[str, Any]:
    """Enrich a stored placed_slips row snapshot in-place (returns new snapshot)."""
    snap = dict(row.get("snapshot") or {})
    legs = snap.get("legs") if isinstance(snap.get("legs"), list) else []
    if not legs:
        return snap
    # Skip if already live_submit-enriched
    if any(isinstance(leg, dict) and leg.get("snapshot_source") == "live_submit" for leg in legs):
        return snap
    placed_at = row.get("placed_at") or snap.get("placed_at") or ""
    slate = str(row.get("slate_date") or snap.get("slate_date") or "")[:10]
    enriched = enrich_legs(
        [dict(leg) for leg in legs if isinstance(leg, dict)],
        placed_at=placed_at,
        slate_date=slate,
        snapshot_source="backfill",
        root=root,
    )
    snap["legs"] = enriched
    snap["leg_snapshot_backfilled_at"] = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    return snap
