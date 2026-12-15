#!/usr/bin/env python3
"""Offline Power payout vs Goblin Δ norms from live CDP ladder rows (0 PP calls).

Breaks down n / corr(|gap|/standard_line vs payout) / MAE across pure-Power
S/G/D compositions, and explains the 0S+2G filter.

  py -3.14 scripts/analyze_goblin_power_payouts.py
"""
from __future__ import annotations

import json
import math
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CDP = ROOT / "ui_runner" / "data" / "payout_ladder_live_cdp.json"
OUT = ROOT / "data" / "reports" / "goblin_power_payout_fit.json"


def _f(x) -> float | None:
    try:
        if x is None or x == "":
            return None
        return float(x)
    except (TypeError, ValueError):
        return None


def _comp_key(types: Counter) -> str:
    return f"{types.get('standard', 0)}S+{types.get('goblin', 0)}G+{types.get('demon', 0)}D"


def _leg_features(legs: list[dict]) -> tuple[Counter, list[float], list[float]]:
    types: Counter = Counter()
    gaps: list[float] = []
    norms: list[float] = []
    for leg in legs:
        pt = str(leg.get("pick_type") or "").strip().lower()
        if pt in {"standard", "goblin", "demon"}:
            types[pt] += 1
        else:
            types[pt or "other"] += 1
        if pt != "goblin":
            continue
        gap = _f(leg.get("gap"))
        std = _f(leg.get("standard_line"))
        line = _f(leg.get("line"))
        if gap is None and std is not None and line is not None:
            gap = abs(std - line)
        if gap is None:
            continue
        gaps.append(abs(gap))
        if std and std != 0:
            norms.append(abs(gap) / abs(std))
    return types, gaps, norms


def _fit(xs: list[float], ys: list[float]) -> dict:
    n = len(xs)
    if n < 3:
        return {"n": n, "corr": None, "mae": None, "baseline_mae": None, "a": None, "b": None}
    mx = sum(xs) / n
    my = sum(ys) / n
    varx = sum((x - mx) ** 2 for x in xs)
    vary = sum((y - my) ** 2 for y in ys)
    if varx <= 0 or vary <= 0:
        return {"n": n, "corr": None, "mae": None, "baseline_mae": None, "a": None, "b": None}
    cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    corr = cov / math.sqrt(varx * vary)
    b = cov / varx
    a = my - b * mx
    preds = [a + b * x for x in xs]
    mae = sum(abs(p - y) for p, y in zip(preds, ys)) / n
    baseline = sum(abs(my - y) for y in ys) / n
    return {
        "n": n,
        "corr": round(corr, 4),
        "mae": round(mae, 4),
        "baseline_mae": round(baseline, 4),
        "a": round(a, 4),
        "b": round(b, 4),
        "formula": f"px ~= {a:.3f} + {b:.3f}*mean(|gap|/standard_line)",
    }


def main() -> int:
    payload = json.loads(CDP.read_text(encoding="utf-8"))
    rows = payload.get("rows") or []

    # Composition census on ALL rows that claim 0S+2G in leg_composition
    claimed_0s2g = [r for r in rows if str(r.get("leg_composition") or "") == "0S+2G+0D"]
    power_ok = []
    power_fail = Counter()
    for r in claimed_0s2g:
        px = _f(r.get("power_payout_x"))
        if not px or px <= 0:
            power_fail["missing_or_zero_power_payout_x"] += 1
            continue
        legs = r.get("legs") or []
        if not isinstance(legs, list) or len(legs) != 2:
            power_fail["legs_not_2"] += 1
            continue
        types, gaps, norms = _leg_features(legs)
        if types.get("goblin", 0) != 2 or types.get("standard", 0) or types.get("demon", 0):
            power_fail["legs_not_pure_2_goblin"] += 1
            continue
        if len(gaps) < 2 or len(norms) < 2:
            power_fail["goblin_gap_or_standard_line_missing"] += 1
            continue
        power_ok.append(r)

    # All pure-Power samples with at least one goblin norm
    by_comp: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        px = _f(r.get("power_payout_x"))
        if not px or px <= 0:
            continue
        legs = r.get("legs") or []
        if not isinstance(legs, list) or not legs:
            continue
        types, gaps, norms = _leg_features(legs)
        if not gaps or not norms:
            continue
        # Pure S/G/D only (no Discount/other)
        if any(k not in {"standard", "goblin", "demon"} for k in types):
            continue
        if sum(types.values()) != len(legs):
            continue
        sample = {
            "px": px,
            "comp": _comp_key(types),
            "claimed_comp": str(r.get("leg_composition") or ""),
            "n_legs": int(_f(r.get("n_legs")) or len(legs)),
            "mean_gap": sum(gaps) / len(gaps),
            "mean_norm": sum(norms) / len(norms),
            "sum_norm": sum(norms),
        }
        by_comp[sample["comp"]].append(sample)

    by_composition = {}
    for comp, samples in sorted(by_comp.items(), key=lambda kv: (-len(kv[1]), kv[0])):
        fit = _fit([s["mean_norm"] for s in samples], [s["px"] for s in samples])
        by_composition[comp] = {
            **fit,
            "payout_min": min(s["px"] for s in samples),
            "payout_max": max(s["px"] for s in samples),
            "payout_mean": round(sum(s["px"] for s in samples) / len(samples), 4),
        }

    two_g = by_comp.get("0S+2G+0D", [])
    fit_2g = _fit([s["mean_norm"] for s in two_g], [s["px"] for s in two_g])

    report = {
        "source": str(CDP).replace("\\", "/"),
        "n_rows_total": len(rows),
        "pure_power_with_goblin_norm": sum(len(v) for v in by_comp.values()),
        "by_composition": by_composition,
        "focus_0S_2G_0D": {
            **fit_2g,
            "payout_min": min((s["px"] for s in two_g), default=None),
            "payout_max": max((s["px"] for s in two_g), default=None),
            "samples": [
                {
                    "px": s["px"],
                    "mean_gap": round(s["mean_gap"], 4),
                    "mean_norm": round(s["mean_norm"], 4),
                }
                for s in sorted(two_g, key=lambda z: z["px"])
            ],
        },
        "why_only_6_of_claimed_0S2G": {
            "claimed_leg_composition_0S_2G_0D": len(claimed_0s2g),
            "qualified_pure_power_2g_with_norm": len(power_ok),
            "drop_reasons": dict(power_fail),
            "explanation": (
                f"Of {len(claimed_0s2g)} rows labeled leg_composition=0S+2G+0D, "
                f"{power_fail.get('legs_not_2', 0)} have an empty or non-2 legs[] array "
                "(composition/n_legs tags come from the ladder-fill recipe, but many CDP captures "
                "only stored the Power quote without the per-leg objects). "
                f"Only {len(power_ok)} rows have positive power_payout_x, exactly two Goblin legs, "
                "and usable |gap|/standard_line on both — those are the Pure-Power 2G fit sample."
            ),
        },
    }
    # Note: if claimed count isn't 185 in this file, still report actuals honestly
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"wrote {OUT}")
    print(f"claimed_0S2G={len(claimed_0s2g)} qualified_2g={len(power_ok)} drop={dict(power_fail)}")
    print("by_composition:")
    for comp, stats in by_composition.items():
        print(
            f"  {comp}: n={stats['n']} corr={stats['corr']} "
            f"MAE={stats['mae']} (base {stats['baseline_mae']}) "
            f"px={stats['payout_min']}-{stats['payout_max']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
