"""Carry a fresh PrizePicks fetch onto the board already on disk, before rescoring.

A window fetches every sport and rescores before it publishes, so a moved NBA line used
to sit on disk for about an hour. Recent games do not change when a line moves, so the
hit counts can be recomputed from the row's own last-10 tape. Model scores and tiers do
depend on the line: they are removed from a repriced row until the full run rebuilds it.

Only markets already on the board are repriced. A brand-new market has no stats yet and
waits for the full run.
"""
from __future__ import annotations

import math
import unicodedata
from typing import Any, Iterable

# Below this share of the board's rows, the fetch is treated as partial and ignored.
MIN_FETCH_SHARE = 0.5

# Fields that were computed against the old line and cannot be recomputed here.
_LINE_DEPENDENT = (
    "tier", "rank_score", "ml_prob", "hit_rate",
    "l20_over", "l20_under", "last20_over", "last20_under",
    "leg_prob_used", "leg_prob_source",
    "hit_prob_over", "hit_prob_under", "hit_prob_over_at_line",
    "hit_prob_selected", "hit_prob_actionable", "prob_over_source", "prob_under_source",
    "consistency_score", "def_matchup_signal",
    "rank_read_score", "rank_edge_component", "rank_prob_component",
    "rank_consistency_component", "rank_matchup_component", "rank_tier_component",
    "prop_quality_score", "data_completeness_score", "pick_type_eligible",
    "confidence_score", "read_fields_missing", "edge_pct_vs_line",
    "intel_season_hit_rate", "season_over_hits", "season_under_hits",
    "season_hit_pct_over", "season_hit_pct_under",
    "season_line_hits", "season_line_n", "season_line_hit_rate",
    "season_consistent", "season_leader_tag", "season_leader_flag",
    "prop_tier", "max_gate",
)


def fold(raw: Any) -> str:
    text = unicodedata.normalize("NFKD", str(raw or ""))
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    return " ".join(text.lower().split())


def num(raw: Any) -> float | None:
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def tape(row: dict) -> list[float]:
    """Newest-first game values, up to 10."""
    series = row.get("actual_series")
    if not isinstance(series, list) or not series:
        series = [row.get(f"stat_g{i}", row.get(f"g{i}")) for i in range(1, 11)]
    return [v for v in (num(x) for x in series[:10]) if v is not None]


def hits(values: Iterable[float], line: float, side: str) -> int:
    if side == "UNDER":
        return sum(1 for v in values if v < line)
    return sum(1 for v in values if v > line)


def _market(player: Any, prop: Any) -> tuple[str, str]:
    return fold(player), fold(prop)


def _id_text(raw: Any) -> str:
    return str(raw or "").strip().split(".")[0]


def _set_standard(row: dict, standard: float | None) -> None:
    if standard is None:
        return
    row["standard_line"] = standard
    line = num(row.get("line"))
    if line is not None:
        row["line_delta_vs_standard"] = round(line - standard, 3)


def reprice(template: dict, offer: dict, standard: float | None) -> dict | None:
    """Copy ``template`` onto a new pick type / line. None when no side can be set."""
    line = offer["line"]
    pick = offer["pick_type"]
    proj = num(template.get("projection"))
    if pick.lower() == "standard":
        if proj is not None:
            side = "OVER" if proj > line else "UNDER"
        elif str(template.get("pick_type") or "").lower() == "standard" and template.get("dir"):
            side = str(template["dir"]).upper()
        else:
            return None
    else:
        side = "OVER"  # Goblins and Demons are Over-only.
    sign = 1.0 if side == "OVER" else -1.0

    row = {k: v for k, v in template.items() if k not in _LINE_DEPENDENT}
    row.update(
        {
            "pick_type": pick,
            "line": line,
            "dir": side,
            "projection_id": offer["projection_id"],
            "pp_projection_id": offer["projection_id"],
            "score_pending": True,
        }
    )
    values = tape(template)
    for window in (5, 10):
        part = values[:window]
        over, under = hits(part, line, "OVER"), hits(part, line, "UNDER")
        for prefix in (f"l{window}", f"last{window}"):
            row[f"{prefix}_over"] = over
            row[f"{prefix}_under"] = under
        row[f"l{window}_games_played"] = len(part)
        row[f"l{window}_side_hit_rate"] = (
            round((over if side == "OVER" else under) / len(part), 4) if part else None
        )
    row["line_series"] = [line] * len(values)

    avg = num(template.get("l5_avg"))
    if avg is not None:
        cover = round(sign * (avg - line), 4)
        row["edge"] = row["gap"] = row["avg_vs_line"] = cover
    else:
        for key in ("edge", "gap", "avg_vs_line"):
            row.pop(key, None)
    if proj is not None:
        row["edge_signed"] = round(sign * (proj - line), 4)
        row["abs_edge"] = round(abs(proj - line), 4)
    else:
        row.pop("edge_signed", None)
        row.pop("abs_edge", None)
    _set_standard(row, standard)
    return row


def patch_rows(rows: list[dict], offers: list[dict]) -> tuple[list[dict], dict[str, Any]]:
    """Return the board repriced to ``offers`` plus counts. Never mutates ``rows``.

    offers: dicts with player, prop_type, pick_type, line, projection_id.
    """
    clean: list[dict] = []
    for o in offers:
        line = num(o.get("line"))
        pick = str(o.get("pick_type") or "").strip()
        if line is None or not pick or not o.get("player") or not o.get("prop_type"):
            continue
        clean.append(
            {
                "market": _market(o["player"], o["prop_type"]),
                "pick_type": pick,
                "line": line,
                "projection_id": _id_text(o.get("projection_id")),
            }
        )
    summary: dict[str, Any] = {
        "ok": False, "reason": "", "before": len(rows), "offers": len(clean),
        "kept": 0, "repriced": 0, "removed": 0, "waiting_for_full_run": 0,
    }
    if not rows:
        summary["reason"] = "no rows on the board"
        return rows, summary
    if len(clean) < MIN_FETCH_SHARE * len(rows):
        summary["reason"] = f"fetch looks partial ({len(clean)} offers vs {len(rows)} board rows)"
        return rows, summary

    by_market: dict[tuple[str, str], list[int]] = {}
    exact: dict[tuple, int] = {}
    for i, row in enumerate(rows):
        market = _market(row.get("player"), row.get("prop"))
        by_market.setdefault(market, []).append(i)
        exact[(market, str(row.get("pick_type") or "").lower(), num(row.get("line")))] = i

    standards = {o["market"]: o["line"] for o in clean if o["pick_type"].lower() == "standard"}
    out: list[tuple[int, int, dict]] = []
    used: set[int] = set()
    seen: set[tuple] = set()
    for seq, offer in enumerate(clean):
        market, pick, line = offer["market"], offer["pick_type"].lower(), offer["line"]
        if (market, pick, line) in seen:
            continue
        seen.add((market, pick, line))
        hit = exact.get((market, pick, line))
        if hit is not None:
            row = dict(rows[hit])
            if offer["projection_id"]:
                row["projection_id"] = row["pp_projection_id"] = offer["projection_id"]
            _set_standard(row, standards.get(market))
            out.append((hit, -1, row))
            used.add(hit)
            summary["kept"] += 1
            continue
        candidates = by_market.get(market)
        if not candidates:
            summary["waiting_for_full_run"] += 1
            continue
        same = [i for i in candidates if str(rows[i].get("pick_type") or "").lower() == pick]
        pool = same or candidates
        best = min(pool, key=lambda i: abs((num(rows[i].get("line")) or 0.0) - line))
        row = reprice(rows[best], offer, standards.get(market))
        if row is None:
            summary["waiting_for_full_run"] += 1
            continue
        out.append((best, seq, row))
        summary["repriced"] += 1

    summary["removed"] = len(rows) - len(used)
    out.sort(key=lambda t: (t[0], t[1]))
    summary["after"] = len(out)
    summary["ok"] = True
    return [row for _, _, row in out], summary
