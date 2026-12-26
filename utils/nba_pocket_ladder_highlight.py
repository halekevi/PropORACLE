"""NBA pocket × ladder highlight tags for lists / xlsx / slate scans.

From Feb–May 2026 graded ladders (minutes × Opp Def × share × L10/L5).

**Minutes rule (confirmed 2026-11-02):** pocket uses **L5 MPG** bands
(LOW ≤20 / MEDIUM ≤30 / HIGH >30), matching the workbook / backtest.
Season ``Min Tier`` stays on the row for role-change context (e.g. Cameron
Johnson season HIGH 30.5 vs L5 MEDIUM 21.2) but does not gate the tag.

Goblin OVER
  pocket: MEDIUM L5 mins + Below Avg | Avg D
  ladder: 10/5 preferred, else 9/5
  share bonus: LOW or MID (optional; ignored if missing)

Standard OVER
  pocket: MEDIUM L5 mins + Above Avg | Avg D
  ladder: 8/4  (10/5–9/5 thin in this pocket)

Standard UNDER
  pocket: HIGH L5 mins + LOW share (share optional → HIGH-only soft tag)
  ladder: 9/5
  D-align note: Elite|Above preferred; Below 9/5 is hot but fails UNDER D

Demon OVER — no playable highlight (rates stay ~36%).

Console prints ★ladder only. Plain POCKET / POCKET+ stay in xlsx.
Forward grades: track ``nba_pocket_ladder`` (observe-only; no history yet).
"""
from __future__ import annotations

from typing import Any, Mapping

from utils.defense_tiers import normalize_def_tier_label

NBA_SPORTS = frozenset({"NBA", "NBA1Q", "NBA1H"})

_SOFT_GOBLIN = frozenset({"Below Avg", "Avg"})
_SOFT_STD_OVER = frozenset({"Above Avg", "Avg"})
_STIFF_UNDER = frozenset({"Elite", "Above Avg"})


def _clean(v: object) -> str:
    return str(v or "").strip()


def _norm_min(v: object) -> str:
    s = _clean(v).upper()
    if s in {"HIGH", "MEDIUM", "LOW"}:
        return s
    if s in {"MED", "MID"}:
        return "MEDIUM"
    return s


def _norm_share(v: object) -> str:
    """Accept share_tier (HIGH/MID/LOW) or shot_role volume (HIGH_VOL/MID_VOL/LOW_VOL)."""
    s = _clean(v).upper().replace("-", "_").replace(" ", "_")
    if s in {"HIGH", "MID", "MEDIUM", "LOW"}:
        return "MID" if s == "MEDIUM" else s
    # Workbook / step8 shot_role volume bands
    if s in {"HIGH_VOL", "HIGHVOL", "HIGH_VOLUME"}:
        return "HIGH"
    if s in {"MID_VOL", "MIDVOL", "MED_VOL", "MEDIUM_VOL", "MID_VOLUME"}:
        return "MID"
    if s in {"LOW_VOL", "LOWVOL", "LOW_VOLUME"}:
        return "LOW"
    if s.endswith("_VOL") or s.endswith("_VOLUME"):
        head = s.split("_")[0]
        if head in {"HIGH", "MID", "MED", "MEDIUM", "LOW"}:
            return "MID" if head in {"MID", "MED", "MEDIUM"} else head
    return ""


def _norm_def(v: object) -> str:
    return normalize_def_tier_label(v) or ""


def _intish(v: object) -> int | None:
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def _directional_hits(row: Mapping[str, Any]) -> tuple[int | None, int | None]:
    """Return (l10_hits, l5_hits) on the play side."""
    side = _clean(row.get("side") or row.get("dir") or row.get("Direction")).upper()
    if side not in {"OVER", "UNDER"}:
        side = "OVER"
    if side == "OVER":
        l5 = _intish(
            row.get("l5_over")
            or row.get("L5 Over")
            or row.get("last5_over")
            or row.get("l5")
        )
        l10 = _intish(
            row.get("l10_over")
            or row.get("L10 Over")
            or row.get("last10_over")
            or row.get("l10")
        )
    else:
        l5 = _intish(
            row.get("l5_under")
            or row.get("L5 Under")
            or row.get("last5_under")
            or row.get("l5")
        )
        l10 = _intish(
            row.get("l10_under")
            or row.get("L10 Under")
            or row.get("last10_under")
            or row.get("l10")
        )
    return l10, l5


def _pick_type(row: Mapping[str, Any]) -> str:
    # Prefer explicit pick-type fields. Do NOT fall through to tier A/B/C/D —
    # that mislabels every step8 row as Standard and lights the wrong ladder.
    s = _clean(
        row.get("pick_type")
        or row.get("Pick Type")
        or row.get("Pick")
        or row.get("pick")
    ).lower()
    if "goblin" in s:
        return "Goblin"
    if "demon" in s:
        return "Demon"
    if "standard" in s or s in {"", "std"}:
        return "Standard"
    return _clean(row.get("pick_type") or row.get("Pick Type")).title() or "Standard"


def _minutes(row: Mapping[str, Any]) -> str:
    """Pocket minutes = L5 MPG bands (LOW≤20 / MEDIUM≤30 / HIGH>30).

    Season Min Tier can disagree (Cameron Johnson: season HIGH 30.5, L5 MEDIUM).
    Prefer L5 tier / min_last5_avg; fall back to season Min Tier.
    """
    for key in (
        "minutes_tier_l5",
        "Min Tier L5",
        "minutes_tier_label",  # pipeline L5 label when still MEDIUM/HIGH/LOW
    ):
        mt = _norm_min(row.get(key))
        if mt in {"HIGH", "MEDIUM", "LOW"}:
            return mt
    # Derive from L5 mpg when present
    for key in ("min_last5_avg", "Min Last5 Avg", "min_l5", "L5 MPG"):
        raw = row.get(key)
        if raw is None or raw == "":
            continue
        try:
            mpg = float(raw)
        except (TypeError, ValueError):
            continue
        if mpg != mpg:  # NaN
            continue
        from utils.basketball_minutes_tier import tier_minutes_from_mpg

        mt = _norm_min(tier_minutes_from_mpg(mpg))
        if mt in {"HIGH", "MEDIUM", "LOW"}:
            return mt
    return _norm_min(
        row.get("minutes_tier")
        or row.get("min_tier")
        or row.get("Min Tier")
    )


def _def(row: Mapping[str, Any]) -> str:
    return _norm_def(
        row.get("def")
        or row.get("def_tier")
        or row.get("DEF_TIER")
        or row.get("Def Tier")
        or row.get("Opp Def Tier")
        or row.get("stat_def_tier")
    )


def _share(row: Mapping[str, Any]) -> str:
    # Prefer explicit share_tier; else shot_role / usage volume (workbook bands).
    return _norm_share(
        row.get("share_tier")
        or row.get("stat_share_tier")
        or row.get("prop_share_tier")
        or row.get("Share Tier")
        or row.get("shot_role")
        or row.get("Shot Role")
        or row.get("shot_volume")
        or row.get("Shot Volume")
        or row.get("usage_tier")
        or row.get("Usage Tier")
    )


def classify_nba_pocket_ladder(row: Mapping[str, Any]) -> dict[str, Any]:
    """Return highlight fields for one NBA family row.

    Keys:
      pocket_hit, ladder_hit, ladder_cell, share_bonus, d_aligned,
      tag (print string), level (0 none / 1 pocket / 2 pocket+ladder)
    """
    sport = _clean(row.get("sport") or row.get("Sport")).upper()
    empty = {
        "pocket_hit": False,
        "ladder_hit": False,
        "ladder_cell": "",
        "share_bonus": False,
        "d_aligned": False,
        "tag": "",
        "level": 0,
        "rule": "",
    }
    if sport and sport not in NBA_SPORTS:
        # allow blank sport when caller already filtered NBA
        if sport not in {"", "NAN"}:
            return empty

    pt = _pick_type(row)
    side = _clean(
        row.get("side") or row.get("dir") or row.get("Direction") or "OVER"
    ).upper()
    if pt in {"Goblin", "Demon"} and side != "OVER":
        return empty

    mt = _minutes(row)
    dt = _def(row)
    st = _share(row)
    l10, l5 = _directional_hits(row)

    if pt == "Demon":
        return {**empty, "rule": "demon_off"}

    pocket = False
    ladder_cell = ""
    rule = ""
    d_aligned = False
    share_bonus = False
    incomplete = False

    if pt == "Goblin" and side == "OVER":
        rule = "goblin_med_soft_d"
        pocket = mt == "MEDIUM" and dt in _SOFT_GOBLIN
        d_aligned = dt in {"Below Avg", "Weak"}  # OVER wants soft
        share_bonus = st in {"LOW", "MID"}
        if l10 == 10 and l5 == 5:
            ladder_cell = "10/5"
        elif l10 == 9 and l5 == 5:
            ladder_cell = "9/5"

    elif pt == "Standard" and side == "OVER":
        rule = "std_over_med_above_avg"
        pocket = mt == "MEDIUM" and dt in _SOFT_STD_OVER
        d_aligned = dt in _SOFT_STD_OVER
        share_bonus = st == "MID"
        if l10 == 8 and l5 == 4:
            ladder_cell = "8/4"

    elif pt == "Standard" and side == "UNDER":
        rule = "std_under_high_low_share"
        d_aligned = dt in _STIFF_UNDER
        if mt == "HIGH" and st == "LOW":
            pocket = True
        elif mt == "HIGH" and not st:
            pocket = True
            incomplete = True
        share_bonus = st == "LOW"
        if l10 == 9 and l5 == 5:
            ladder_cell = "9/5"

    else:
        return empty

    if not pocket:
        return {**empty, "rule": rule}

    ladder_hit = bool(ladder_cell)
    if incomplete and not ladder_hit:
        tag = "POCKET~"
        level = 1
    elif incomplete and ladder_hit:
        tag = f"POCKET~★{ladder_cell}"
        level = 2
    elif ladder_hit and share_bonus:
        tag = f"POCKET+★{ladder_cell}"
        level = 2
    elif ladder_hit:
        tag = f"POCKET★{ladder_cell}"
        level = 2
    elif share_bonus:
        tag = "POCKET+"
        level = 1
    else:
        tag = "POCKET"
        level = 1

    # UNDER: mark D-fail hot cells so lists don't look like free money
    if pt == "Standard" and side == "UNDER" and ladder_hit and dt and not d_aligned:
        tag = f"{tag}!D"

    return {
        "pocket_hit": True,
        "ladder_hit": ladder_hit,
        "ladder_cell": ladder_cell,
        "share_bonus": share_bonus,
        "d_aligned": d_aligned,
        "tag": tag,
        "level": level,
        "rule": rule,
        "minutes_tier": mt,
        "def_tier": dt,
        "share_tier": st or "",
    }


def attach_nba_pocket_ladder_highlight(row: dict[str, Any]) -> dict[str, Any]:
    """Mutate/return row with nba_pocket_* fields and tag for printers.

    Plain POCKET / POCKET+ stay on nba_pocket_tag (xlsx column). Console /
    highlight display only uses nba_pocket_highlight (★ladder cells).
    """
    info = classify_nba_pocket_ladder(row)
    tag = info.get("tag") or ""
    ladder = bool(info.get("ladder_hit"))
    row["nba_pocket_hit"] = bool(info.get("pocket_hit"))
    row["nba_pocket_ladder"] = ladder
    row["nba_pocket_cell"] = info.get("ladder_cell") or ""
    row["nba_pocket_tag"] = tag
    # List/console highlight: ladder add-on only (base pocket is ~+2–4 pts).
    row["nba_pocket_highlight"] = tag if ladder else ""
    row["nba_pocket_level"] = int(info.get("level") or 0)
    row["nba_pocket_rule"] = info.get("rule") or ""
    return row


def format_nba_pocket_tag(row: Mapping[str, Any]) -> str:
    """Full pocket tag (including plain POCKET / POCKET+)."""
    tag = _clean(row.get("nba_pocket_tag"))
    if tag:
        return tag
    return _clean(classify_nba_pocket_ladder(row).get("tag"))


def format_nba_pocket_highlight(row: Mapping[str, Any]) -> str:
    """Console / list highlight — ★ladder only."""
    hi = _clean(row.get("nba_pocket_highlight"))
    if hi:
        return hi
    if "nba_pocket_highlight" in row:
        return ""
    info = classify_nba_pocket_ladder(row)
    return _clean(info.get("tag")) if info.get("ladder_hit") else ""
