"""Goblin Power min-guarantee step-down model (close the ladder-fill loop).

PrizePicks does not publish a Goblin table. Live CDP sibling probes show that for a
fixed Standard/Goblin mix, Power min-x falls roughly linearly in mean Goblin Δ
(|standard_line − goblin_line|).

This module:
  * reads only clean evidence (ladder_fill sibling probes + MANUAL quotes with Δ)
  * fits per-composition:  power_min_x ≈ a + b * mean(Δ)
  * emits a freeze gate so ladder fill can stop once priority mixes are observed
    and the linear fit is stable

Not for reversion/leaderboard slips — those are a different payout mode.
"""
from __future__ import annotations

import json
import math
import statistics
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
LIVE_CDP = ROOT / "ui_runner" / "data" / "payout_ladder_live_cdp.json"
MANUAL_QUOTES = ROOT / "data" / "reports" / "manual_goblin_delta_quotes.jsonl"
OUT_LATEST = ROOT / "data" / "reports" / "goblin_stepdown_model_latest.json"

# Priority mixes we need live before freeze (Power min-x, 0 Demons).
PRIORITY_MIXES: tuple[tuple[int, int, int], ...] = (
    (2, 1, 1),  # 1S+1G
    (2, 0, 2),  # 0S+2G
    (3, 2, 1),  # 2S+1G
    (3, 1, 2),  # 1S+2G
    (3, 0, 3),  # 0S+3G
    (4, 0, 4),  # 0S+4G
    (6, 0, 6),  # 0S+6G
)
BUCKETS = (1.0, 1.5, 2.0)
# Linear step-down fit is for shallow Goblin ladders (PP 1 / 1.5 / 2 band).
# Deep CFB/NFL step-downs (Δ 10–80) are real quotes but a different regime —
# keep them as exact cells, exclude from a+b*mean_Δ.
FIT_MAX_MEAN_DELTA = 3.0
PROBE_PREFIX = "LF-"


def _f(x: Any) -> float | None:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) and v > 0 else None


def _parse_deltas(raw: Any) -> list[float]:
    vals: list[float] = []
    if isinstance(raw, list):
        items = raw
    else:
        text = str(raw or "").strip()
        if not text or text in {"—", "-", "unknown"}:
            return []
        items = text.replace("|", "+").replace(",", "+").split("+")
    for part in items:
        s = str(part).strip()
        if s in {"", ",", ".", "+", "-"}:
            continue
        v = _f(s)
        if v is not None:
            vals.append(round(v, 2))
    return sorted(vals)


def _parse_comp(comp: str) -> tuple[int, int, int] | None:
    # 1S+2G+0D
    parts = str(comp or "").strip().upper().split("+")
    if len(parts) != 3:
        return None
    try:
        ns = int(parts[0][:-1]) if parts[0].endswith("S") else -1
        ng = int(parts[1][:-1]) if parts[1].endswith("G") else -1
        nd = int(parts[2][:-1]) if parts[2].endswith("D") else -1
    except ValueError:
        return None
    if min(ns, ng, nd) < 0:
        return None
    return ns, ng, nd


def _sig(deltas: list[float]) -> str:
    return "+".join(f"{d:g}" for d in deltas)


def _mean(deltas: list[float]) -> float:
    return sum(deltas) / len(deltas) if deltas else 0.0


def _linreg(xs: list[float], ys: list[float]) -> tuple[float, float, float] | None:
    """Return (a, b, r2) for y ≈ a + b x. Needs ≥2 distinct x."""
    if len(xs) < 2 or len(set(round(x, 4) for x in xs)) < 2:
        return None
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    varx = sum((x - mx) ** 2 for x in xs)
    if varx <= 1e-12:
        return None
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    b = cov / varx
    a = my - b * mx
    ss_tot = sum((y - my) ** 2 for y in ys)
    ss_res = sum((y - (a + b * x)) ** 2 for x, y in zip(xs, ys))
    r2 = 1.0 - (ss_res / ss_tot) if ss_tot > 1e-12 else 1.0
    return a, b, r2


def load_clean_evidence(
    *,
    live_path: Path = LIVE_CDP,
    manual_path: Path = MANUAL_QUOTES,
) -> list[dict[str, Any]]:
    """Sibling ladder_fill probes + MANUAL quotes that carry a real Δ signature."""
    out: list[dict[str, Any]] = []

    if live_path.is_file():
        try:
            rows = json.loads(live_path.read_text(encoding="utf-8")).get("rows") or []
        except (OSError, json.JSONDecodeError):
            rows = []
        for r in rows:
            if not isinstance(r, dict):
                continue
            tid = str(r.get("ticket_id") or "")
            is_probe = tid.startswith(PROBE_PREFIX) or str(r.get("probe") or "") == "ladder_fill"
            if not is_probe:
                continue
            if str(r.get("standard_line_source") or "") not in ("", "sibling"):
                # Prefer sibling; allow blank on older rows that still have deltas.
                pass
            px = _f(r.get("power_payout_x"))
            if px is None:
                continue
            parsed = _parse_comp(str(r.get("leg_composition") or ""))
            if parsed is None:
                continue
            ns, ng, nd = parsed
            if nd != 0 or ng <= 0:
                continue
            deltas = _parse_deltas(r.get("goblin_deltas") or r.get("goblin_delta_sig"))
            if len(deltas) != ng:
                continue
            out.append(
                {
                    "source": "ladder_fill",
                    "date": str(r.get("date") or "")[:10],
                    "composition": f"{ns}S+{ng}G+{nd}D",
                    "n_legs": ns + ng + nd,
                    "n_s": ns,
                    "n_g": ng,
                    "n_d": nd,
                    "deltas": deltas,
                    "delta_sig": _sig(deltas),
                    "mean_delta": round(_mean(deltas), 4),
                    "power_min_x": px,
                    "ticket_id": tid,
                }
            )

    if manual_path.is_file():
        for line in manual_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                continue
            if str(r.get("product") or "").lower() != "power":
                continue
            px = _f(r.get("power_payout_x"))
            if px is None:
                nc = r.get("n_correct") if isinstance(r.get("n_correct"), dict) else {}
                n_legs = int(r.get("n_legs") or 0)
                px = _f(nc.get(str(n_legs)) or nc.get(n_legs))
            if px is None:
                continue
            ns = int(r.get("n_s") or 0)
            ng = int(r.get("n_g") or 0)
            if ng <= 0:
                continue
            deltas = _parse_deltas(r.get("goblin_delta_sig") or r.get("goblin_deltas"))
            if len(deltas) != ng:
                continue
            n_legs = int(r.get("n_legs") or (ns + ng))
            out.append(
                {
                    "source": "manual",
                    "date": str(r.get("slate_date") or "")[:10],
                    "composition": f"{ns}S+{ng}G+0D",
                    "n_legs": n_legs,
                    "n_s": ns,
                    "n_g": ng,
                    "n_d": 0,
                    "deltas": deltas,
                    "delta_sig": _sig(deltas),
                    "mean_delta": round(_mean(deltas), 4),
                    "power_min_x": px,
                    "ticket_id": str(r.get("fingerprint") or "")[:80],
                }
            )
    return out


def fit_models(evidence: list[dict[str, Any]]) -> dict[str, Any]:
    """Fit a + b*mean_Δ per composition; also list exact observed cells."""
    by_comp: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in evidence:
        by_comp[row["composition"]].append(row)

    models: list[dict[str, Any]] = []
    exact_cells: list[dict[str, Any]] = []
    for comp, rows in sorted(by_comp.items()):
        # exact cells (median if repeats)
        by_sig: dict[str, list[float]] = defaultdict(list)
        for r in rows:
            by_sig[r["delta_sig"]].append(float(r["power_min_x"]))
        for sig, xs in sorted(by_sig.items()):
            exact_cells.append(
                {
                    "composition": comp,
                    "delta_sig": sig,
                    "power_min_x": round(statistics.median(xs), 4),
                    "n": len(xs),
                    "min_x": round(min(xs), 4),
                    "max_x": round(max(xs), 4),
                }
            )

        # one point per distinct mean_Δ (median payout) — shallow band only
        pts_map: dict[float, list[float]] = defaultdict(list)
        for r in rows:
            md = round(float(r["mean_delta"]), 2)
            if md > FIT_MAX_MEAN_DELTA:
                continue
            pts_map[md].append(float(r["power_min_x"]))
        xs = sorted(pts_map)
        ys = [statistics.median(pts_map[x]) for x in xs]
        fit = _linreg(xs, ys)
        n_s = rows[0]["n_s"]
        n_g = rows[0]["n_g"]
        n_legs = rows[0]["n_legs"]
        entry: dict[str, Any] = {
            "composition": comp,
            "n_legs": n_legs,
            "n_s": n_s,
            "n_g": n_g,
            "n_points": len(xs),
            "n_rows": len(rows),
            "mean_delta_grid": xs,
            "observed_median_x": [round(y, 4) for y in ys],
        }
        if fit:
            a, b, r2 = fit
            entry.update(
                {
                    "a": round(a, 4),
                    "b": round(b, 4),
                    "r2": round(r2, 4),
                    "formula": f"power_min_x ≈ {a:.3f} + {b:.3f} * mean_Δ",
                    "fit_ok": r2 >= 0.5 and b <= 0,  # step-down should not rise with Δ
                }
            )
        else:
            entry.update({"a": None, "b": None, "r2": None, "fit_ok": False})
        models.append(entry)

    return {"models": models, "exact_cells": exact_cells}


def predict(models: list[dict[str, Any]], *, n_s: int, n_g: int, deltas: list[float]) -> dict[str, Any] | None:
    if n_g <= 0 or len(deltas) != n_g:
        return None
    comp = f"{n_s}S+{n_g}G+0D"
    mean_d = _mean(deltas)
    sig = _sig(sorted(round(d, 2) for d in deltas))
    # exact cell first
    for m in models:
        if m["composition"] != comp:
            continue
        # exact from sibling list is in exact_cells of the report, not here —
        # use formula when present
        if m.get("a") is None or m.get("b") is None:
            # nearest observed mean_Δ
            grid = m.get("mean_delta_grid") or []
            vals = m.get("observed_median_x") or []
            if not grid:
                return None
            i = min(range(len(grid)), key=lambda j: abs(grid[j] - mean_d))
            return {
                "composition": comp,
                "delta_sig": sig,
                "mean_delta": round(mean_d, 4),
                "power_min_x": float(vals[i]),
                "source": "nearest_observed",
            }
        x = float(m["a"]) + float(m["b"]) * mean_d
        return {
            "composition": comp,
            "delta_sig": sig,
            "mean_delta": round(mean_d, 4),
            "power_min_x": round(max(1.05, x), 4),
            "source": "linear_fit" if m.get("fit_ok") else "linear_fit_weak",
            "r2": m.get("r2"),
        }
    return None


def freeze_gate(report: dict[str, Any]) -> dict[str, Any]:
    """Stop blind scrapes when priority mixes have live points + a sane step-down fit."""
    models = {m["composition"]: m for m in report.get("models") or []}
    exact = report.get("exact_cells") or []
    missing_mixes: list[str] = []
    weak_fits: list[str] = []
    for n_legs, n_s, n_g in PRIORITY_MIXES:
        comp = f"{n_s}S+{n_g}G+0D"
        m = models.get(comp)
        if not m or int(m.get("n_points") or 0) < 2:
            missing_mixes.append(comp)
            continue
        # Prefer at least 2 of the 1.0 / 1.5 / 2.0 mean-Δ anchors
        anchors = 0
        for b in BUCKETS:
            if any(abs(float(x) - b) < 0.26 for x in (m.get("mean_delta_grid") or [])):
                anchors += 1
        if anchors < 2 and int(m.get("n_points") or 0) < 3:
            missing_mixes.append(f"{comp}(anchors={anchors})")
        if m.get("fit_ok") is False and int(m.get("n_points") or 0) >= 3:
            weak_fits.append(comp)

    # Priority exact cells: each priority mix × bucket mean
    need = []
    have = {(c["composition"], c["delta_sig"]) for c in exact}
    for n_legs, n_s, n_g in PRIORITY_MIXES:
        comp = f"{n_s}S+{n_g}G+0D"
        for b in BUCKETS:
            sig = "+".join([f"{b:g}"] * n_g)
            if (comp, sig) not in have:
                need.append(f"{comp}@{sig}")

    freeze = not missing_mixes and len(need) <= 8  # allow a few equal-Δ holes if fits exist
    # Stricter: freeze only when ≤3 equal-Δ holes and no missing mixes
    freeze = (not missing_mixes) and (len(need) <= 3) and (not weak_fits)
    return {
        "freeze_scrapes": freeze,
        "missing_priority_mixes": missing_mixes,
        "weak_fits": weak_fits,
        "missing_equal_delta_cells": need,
        "n_exact_cells": len(exact),
        "n_models": len(models),
        "rule": (
            "Freeze ladder_fill when every PRIORITY_MIX has ≥2 mean-Δ anchors, "
            "fits are non-rising (b≤0) when n_points≥3, and ≤3 equal-Δ holes remain. "
            "After freeze: scrape only on model break / reversion mode / new mix."
        ),
    }


def build_report(
    *,
    live_path: Path = LIVE_CDP,
    manual_path: Path = MANUAL_QUOTES,
) -> dict[str, Any]:
    evidence = load_clean_evidence(live_path=live_path, manual_path=manual_path)
    fitted = fit_models(evidence)
    report: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
        "evidence_n": len(evidence),
        "evidence_sources": dict(Counter(r["source"] for r in evidence)),
        "priority_mixes": [f"{s}S+{g}G+0D" for _, s, g in PRIORITY_MIXES],
        "models": fitted["models"],
        "exact_cells": fitted["exact_cells"],
        "notes": [
            "Power min-guarantee only (not 1st place, not Flex N-correct).",
            "Evidence = LF- sibling ladder_fill probes + MANUAL Power quotes with Δ.",
            "Historical CDP rows without legs/Δ are excluded (they poison the curve).",
            "Reversion / leaderboard slips are out of scope.",
        ],
    }
    report["gate"] = freeze_gate(report)
    return report


def write_report(report: dict[str, Any], path: Path = OUT_LATEST) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    dated = path.parent / f"goblin_stepdown_model_{datetime.now().strftime('%Y-%m-%d')}.json"
    dated.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return path
