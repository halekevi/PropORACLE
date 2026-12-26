#!/usr/bin/env python3
"""As-of Goblin OVER calibration by prop family (zero-fill, one leg / player-prop-night).

Families:
  CFB: pass_yds, rush_yds, rec_yds
  NFL: passing_yards

Rules
  - Goblin OVER only
  - as-of L5=5 on the face (l5_over == 5)
  - decided HIT/MISS only (VOID/UNKNOWN out)
  - zero-fill legs stay in (flag_zero_fill counted, not dropped)
  - broken / no-player-match / actuals-stat-absent / unverified face out of the
    primary cell (reported separately)
  - one leg per player × prop_family × night (deepest cushion wins; else
    deepest line/avg discount)

  py -3.14 scripts/report_goblin_family_asof_calibration.py
"""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path
from typing import Any

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from utils.prop_norm import canon_prop  # noqa: E402
CFB_TAPE = REPO / "data" / "reports" / "cfb_master_tape_ledger.csv"
OUT_JSON = REPO / "data" / "reports" / "goblin_family_asof_calibration.json"
OUT_MD = REPO / "data" / "reports" / "goblin_family_asof_calibration.md"

CFB_FAMILIES = ("pass_yds", "rush_yds", "rec_yds")
NFL_FAMILIES = ("passing_yards",)


def _s(x: Any) -> str:
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return ""
    return str(x).strip()


def _f(x: Any) -> float | None:
    try:
        if x is None or (isinstance(x, float) and math.isnan(x)):
            return None
        return float(x)
    except (TypeError, ValueError):
        return None


def _wilson(h: int, n: int, z: float = 1.96) -> dict[str, float | None]:
    if n <= 0:
        return {"rate": None, "wilson_lo": None, "wilson_hi": None}
    p = h / n
    den = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / den
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return {"rate": p, "wilson_lo": centre - half, "wilson_hi": centre + half}


def _bool_col(df: pd.DataFrame, name: str) -> pd.Series:
    if name not in df.columns:
        return pd.Series(False, index=df.index)
    return df[name].fillna(False).astype(bool)


def _ppn_key(row: pd.Series, family: str) -> tuple[str, str, str]:
    date = _s(row.get("slate_date") or row.get("game_date") or row.get("date"))[:10]
    player = _s(row.get("player") or row.get("player_fold")).casefold()
    return date, player, family


def _winner_score(row: pd.Series) -> tuple[float, float, float]:
    """Prefer deepest cushion, then deepest discount (lower line/avg)."""
    line = _f(row.get("line") or row.get("line_norm")) or 0.0
    cushion = _f(row.get("edge") or row.get("cushion") or row.get("cover"))
    if cushion is None:
        cushion = -1e9
    # reconstruct avg from edge if present: edge ≈ avg-line for OVER
    avg = None
    for c in ("stat_last5_avg", "l5_avg", "avg"):
        avg = _f(row.get(c))
        if avg is not None:
            break
    if avg is None and cushion is not None and cushion > -1e8:
        avg = line + cushion
    ratio = (line / avg) if avg and avg > 0 else 9.0
    return (float(cushion), -float(ratio), -float(line))


def _dedupe_ppn(
    df: pd.DataFrame, family: str, *, mode: str = "deepest_discount"
) -> pd.DataFrame:
    """One row per player×family×night.

    mode:
      deepest_discount — easiest Goblin among L5=5 (ticket-shaped; rates inflate)
      hardest_line — highest line among L5=5 (conservative family read)
    """
    if df.empty:
        return df
    scored = []
    for i, row in df.iterrows():
        cushion, neg_ratio, neg_line = _winner_score(row)
        if mode == "hardest_line":
            scored.append(((float(row.get("line") or 0), cushion), i))
        else:
            scored.append(((cushion, neg_ratio, neg_line), i))
    scored.sort(reverse=True)
    seen: set[tuple[str, str, str]] = set()
    keep_idx: list[Any] = []
    for _, i in scored:
        key = _ppn_key(df.loc[i], family)
        if key in seen or not key[0] or not key[1]:
            continue
        seen.add(key)
        keep_idx.append(i)
    return df.loc[keep_idx].copy()


def _cell(df: pd.DataFrame) -> dict[str, Any]:
    hit = int(pd.to_numeric(df.get("hit"), errors="coerce").fillna(0).sum()) if "hit" in df.columns else 0
    if "result" in df.columns and hit == 0 and len(df):
        hit = int(df["result"].astype(str).str.upper().isin(["HIT", "WIN"]).sum())
    n = int(len(df))
    w = _wilson(hit, n)
    nights = int(df.apply(lambda r: _s(r.get("slate_date") or r.get("game_date"))[:10], axis=1).nunique()) if n else 0
    zf = int(_bool_col(df, "flag_zero_fill").sum()) if n else 0
    return {
        "n": n,
        "hits": hit,
        "misses": n - hit,
        "nights": nights,
        "zero_fill_n": zf,
        **w,
    }


def load_cfb() -> pd.DataFrame:
    df = pd.read_csv(CFB_TAPE, low_memory=False)
    df["sport"] = "CFB"
    df["family"] = df["prop_canon"].map(lambda p: canon_prop("CFB", p) or _s(p).lower())
    # Normalize aliases
    df["family"] = df["family"].replace(
        {
            "passing_yards": "pass_yds",
            "passyards": "pass_yds",
            "rushing_yards": "rush_yds",
            "receiving_yards": "rec_yds",
        }
    )
    return df


def load_nfl_from_graded_props() -> pd.DataFrame:
    """Pull NFL Goblin OVER legs from graded_props_*.json (regular season)."""
    root = REPO / "ui_runner" / "templates"
    rows: list[dict[str, Any]] = []
    for path in sorted(root.glob("graded_props_2026-*.json")):
        date = path.stem.replace("graded_props_", "")
        if date < "2026-09-04":  # preseason / early
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if isinstance(data, list):
            legs = data
        elif isinstance(data, dict):
            legs = data.get("props") or data.get("legs") or []
        else:
            continue
        if not isinstance(legs, list):
            continue
        for leg in legs:
            if not isinstance(leg, dict):
                continue
            sport = _s(leg.get("sport") or leg.get("league") or leg.get("Sport")).upper()
            if sport != "NFL":
                continue
            pick = _s(leg.get("pick_type") or leg.get("Pick Type") or leg.get("book")).lower()
            if "goblin" not in pick:
                continue
            side = _s(
                leg.get("direction") or leg.get("Direction") or leg.get("over_under") or leg.get("side")
            ).upper()
            if side in {"O", "MORE"}:
                side = "OVER"
            if side != "OVER":
                continue
            prop = _s(leg.get("prop") or leg.get("prop_type") or leg.get("Prop"))
            family = canon_prop("NFL", prop) or prop.lower().replace(" ", "_")
            if family not in {"passing_yards", "pass_yds"}:
                continue
            family = "passing_yards"
            result = _s(leg.get("result") or leg.get("grade") or leg.get("outcome")).upper()
            if result in {"WIN"}:
                result = "HIT"
            if result in {"LOSS"}:
                result = "MISS"
            hit_raw = leg.get("hit")
            hit_f = None
            if isinstance(hit_raw, bool):
                hit_f = 1.0 if hit_raw else 0.0
            else:
                hit_f = _f(hit_raw)
            if result not in {"HIT", "MISS"} and hit_f in (0.0, 1.0):
                result = "HIT" if hit_f == 1.0 else "MISS"
            if result not in {"HIT", "MISS"}:
                continue
            l5 = _f(leg.get("l5_over") or leg.get("L5 Over") or leg.get("last5_over") or leg.get("hit_rate_l5"))
            # hit_rate_l5 sometimes stores a rate 0-1; only treat as count when >=1
            if l5 is not None and 0 < l5 < 1:
                l5 = None
            line = _f(leg.get("line") or leg.get("Line"))
            actual = _f(leg.get("actual") or leg.get("actual_value") or leg.get("stat"))
            # crude zero-fill flag: played-looking actual of 0 with no explicit miss reason
            zf = bool(leg.get("zero_fill") or leg.get("flag_zero_fill"))
            if not zf and actual == 0.0 and result == "MISS":
                src = _s(leg.get("actual_source")).lower()
                if "zero" in src or "fill" in src:
                    zf = True
            rows.append(
                {
                    "sport": "NFL",
                    "slate_date": _s(leg.get("game_date") or leg.get("slate_date") or date)[:10],
                    "player": _s(leg.get("player") or leg.get("Player")),
                    "prop": prop,
                    "family": family,
                    "line": line,
                    "direction_norm": "OVER",
                    "pick_norm": "goblin",
                    "l5_over": l5,
                    "result": result,
                    "hit": 1.0 if result == "HIT" else 0.0,
                    "actual_value": actual,
                    "flag_zero_fill": zf,
                    "flag_no_player_match": bool(leg.get("flag_no_player_match")),
                    "flag_actuals_stat_absent": bool(leg.get("flag_actuals_stat_absent")),
                    "edge": _f(leg.get("edge") or leg.get("cushion")),
                    "source": path.name,
                }
            )
    return pd.DataFrame(rows)


def primary_mask(df: pd.DataFrame) -> pd.Series:
    """Clean decided cell: exclude broken attach / missing player / absent stat."""
    bad = (
        _bool_col(df, "flag_no_player_match")
        | _bool_col(df, "flag_actuals_stat_absent")
        | _bool_col(df, "flag_stat_attach_invalid")
        | _bool_col(df, "flag_face_unverified")
        | _bool_col(df, "flag_two_player_combo")
        | _bool_col(df, "flag_blank_prop")
    )
    decided = df["result"].astype(str).str.upper().isin(["HIT", "MISS", "WIN", "LOSS"])
    if "hit" in df.columns:
        decided = decided | pd.to_numeric(df["hit"], errors="coerce").isin([0.0, 1.0])
    l5 = pd.to_numeric(df.get("l5_over"), errors="coerce") == 5.0
    goblin = df.get("pick_norm", pd.Series("", index=df.index)).astype(str).str.lower().eq("goblin")
    over = df.get("direction_norm", pd.Series("", index=df.index)).astype(str).str.upper().eq("OVER")
    return goblin & over & l5 & decided & ~bad


def family_report(df: pd.DataFrame, sport: str, family: str) -> dict[str, Any]:
    sub = df[df["family"] == family].copy()
    raw_g5 = sub[
        sub.get("pick_norm", pd.Series("", index=sub.index)).astype(str).str.lower().eq("goblin")
        & sub.get("direction_norm", pd.Series("", index=sub.index)).astype(str).str.upper().eq("OVER")
        & (pd.to_numeric(sub.get("l5_over"), errors="coerce") == 5.0)
    ]
    primary = sub[primary_mask(sub)].copy()
    # Prefer selection_clean when present
    if "selection_clean" in primary.columns:
        clean = primary[primary["selection_clean"].fillna(False).astype(bool)]
        if len(clean):
            primary = clean
    ppn_deep = _dedupe_ppn(primary, family, mode="deepest_discount")
    ppn_hard = _dedupe_ppn(primary, family, mode="hardest_line")
    zf_only = ppn_hard[_bool_col(ppn_hard, "flag_zero_fill")]
    no_zf = ppn_hard[~_bool_col(ppn_hard, "flag_zero_fill")]
    return {
        "sport": sport,
        "family": family,
        "raw_goblin_l5eq5_rows": int(len(raw_g5)),
        "primary_before_ppn": int(len(primary)),
        "ppn": _cell(ppn_hard),
        "ppn_hardest_line": _cell(ppn_hard),
        "ppn_deepest_discount": _cell(ppn_deep),
        "ppn_excluding_zero_fill": _cell(no_zf),
        "ppn_zero_fill_only": _cell(zf_only),
        "note": (
            "Primary ppn = hardest L5=5 line per player×family×night (conservative). "
            "Deepest-discount ppn is ticket-shaped and inflates. Zero-fill kept."
        ),
    }


def render_md(payload: dict[str, Any]) -> str:
    lines = [
        "# As-of Goblin OVER calibration by family",
        "",
        "Zero-fill kept. One leg per player × prop × night. L5=5 Goblin OVER only.",
        "Broken attach / no-player-match / absent-stat excluded from primary.",
        "",
        "| Sport | Family | n | Hits | Rate (hardest) | Wilson lo | Deepest rate | Nights | ZF n |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for cell in payload["cells"]:
        p = cell["ppn"]
        d = cell.get("ppn_deepest_discount") or {}
        rate = f"{p['rate']*100:.1f}%" if p.get("rate") is not None else "—"
        lo = f"{p['wilson_lo']*100:.1f}%" if p.get("wilson_lo") is not None else "—"
        dr = f"{d['rate']*100:.1f}%" if d.get("rate") is not None else "—"
        lines.append(
            f"| {cell['sport']} | {cell['family']} | {p['n']} | {p['hits']} | {rate} | {lo} | "
            f"{dr} | {p['nights']} | {p['zero_fill_n']} |"
        )
    lines.append("")
    lines.append("## Read")
    lines.append("")
    lines.append(
        "- Primary column uses the **hardest** L5=5 Goblin line per player-prop-night."
    )
    lines.append(
        "- Deepest-discount PPN is what a ticket packer grabs and **inflates** the rate "
        "(CFB rec_yds ~83% deepest vs ~74% hardest here)."
    )
    lines.append(
        "- CFB receiving yards is still the undecided cell — need real ladder BE, not Power floors."
    )
    lines.append(
        "- CFB pass / rush yards: no clean ticket cell yet; observe through Sat proof."
    )
    lines.append(
        "- NFL passing yards: observe-only (`NFL_GOBLIN_TICKETS_ENABLED=False` after zero-fill)."
    )
    lines.append(
        "- No bets from these lists. Any CFB Goblin GO needs open-slip Flex ladder + calculator +5%."
    )
    lines.append("")
    lines.append("## Proof freezes")
    lines.append("")
    lines.append("- CFB Sat 2026-10-31: `data/ledger/pre_tip/slate_date=2026-10-31/sport=CFB/` (all faces)")
    lines.append("- NFL Sun tips: `data/ledger/pre_tip/slate_date=2026-10-29/sport=NFL/` (tip-date filtered to 2026-11-01)")
    lines.append("- Re-freeze CFB before noon ET Sat and NFL before 1 PM ET Sun if boards move.")
    lines.append("- Grade next day with zero-fill + broken-box-section check.")
    lines.append("")
    return "\n".join(lines) + "\n"


def main() -> int:
    cells: list[dict[str, Any]] = []
    cfb = load_cfb()
    for fam in CFB_FAMILIES:
        cells.append(family_report(cfb, "CFB", fam))

    nfl = load_nfl_from_graded_props()
    if nfl.empty:
        cells.append(
            {
                "sport": "NFL",
                "family": "passing_yards",
                "raw_goblin_l5eq5_rows": 0,
                "primary_before_ppn": 0,
                "ppn": _cell(pd.DataFrame()),
                "ppn_excluding_zero_fill": _cell(pd.DataFrame()),
                "ppn_zero_fill_only": _cell(pd.DataFrame()),
                "note": "no graded_props NFL Goblin OVER passing_yards rows found",
            }
        )
    else:
        cells.append(family_report(nfl, "NFL", "passing_yards"))
        # Companion: all decided Goblin OVER passing_yards (no L5 gate) — context vs blended ~63%.
        decided = nfl[
            nfl["result"].astype(str).str.upper().isin(["HIT", "MISS"])
            & ~_bool_col(nfl, "flag_no_player_match")
            & ~_bool_col(nfl, "flag_actuals_stat_absent")
        ].copy()
        ppn_all = _dedupe_ppn(decided, "passing_yards", mode="hardest_line")
        cells.append(
            {
                "sport": "NFL",
                "family": "passing_yards_ungated",
                "raw_goblin_l5eq5_rows": int((pd.to_numeric(nfl["l5_over"], errors="coerce") == 5).sum()),
                "primary_before_ppn": int(len(decided)),
                "ppn": _cell(ppn_all),
                "ppn_hardest_line": _cell(ppn_all),
                "ppn_deepest_discount": _cell(
                    _dedupe_ppn(decided, "passing_yards", mode="deepest_discount")
                ),
                "ppn_excluding_zero_fill": _cell(ppn_all[~_bool_col(ppn_all, "flag_zero_fill")]),
                "ppn_zero_fill_only": _cell(ppn_all[_bool_col(ppn_all, "flag_zero_fill")]),
                "note": "No L5 gate — context only vs blended NFL Goblin after zero-fill. Not a ticket cell.",
            }
        )

    payload = {
        "generated_at": pd.Timestamp.now(tz="UTC").isoformat(),
        "rules": {
            "pick": "goblin",
            "side": "OVER",
            "l5": 5,
            "unit": "player × prop_family × night",
            "zero_fill": "kept in primary",
            "excluded": [
                "flag_no_player_match",
                "flag_actuals_stat_absent",
                "flag_stat_attach_invalid",
                "flag_face_unverified",
                "flag_two_player_combo",
                "flag_blank_prop",
                "VOID/UNKNOWN",
            ],
        },
        "cells": cells,
        "sources": {
            "cfb": str(CFB_TAPE.relative_to(REPO)),
            "nfl": "ui_runner/templates/graded_props_2026-*.json (RS only)",
        },
    }
    OUT_JSON.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    OUT_MD.write_text(render_md(payload), encoding="utf-8")
    print(OUT_MD.read_text(encoding="utf-8"))
    print(f"wrote {OUT_JSON}")
    print(f"wrote {OUT_MD}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
