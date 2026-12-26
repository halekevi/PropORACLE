#!/usr/bin/env python3
"""WO F/G/G2 daily tickets from ranked lists.

Standard first, then Goblin. Re-apply 30-min tip filter at build time.
Pairs → 4-leg (2 pairs) → 6-leg (3 pairs). Tables only.
"""
from __future__ import annotations

import argparse
import json
import math
import re
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
ET = ZoneInfo("America/New_York")

# Per-leg break-even for info only (Kevin: never drop/reorder on BE). Confirm N-correct on slip.
BE_PER_LEG = {
    2: 0.577,  # ~3x
    3: 0.550,  # ~6x
    4: 0.562,  # ~10x
    5: 0.549,  # ~20x
    6: 0.550,  # ~37.5x (Power); Flex k>=5 show ladder
}
GOBLIN_BE = 0.68


def parse_tip(raw) -> datetime | None:
    if raw is None or (isinstance(raw, float) and math.isnan(raw)):
        return None
    s = str(raw).strip()
    # "2026-10-31 15:00 ET" / "2026-10-31 4:00 PM"
    s = s.replace(" ET", "").strip()
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=ET)
        return dt.astimezone(ET)
    except Exception:
        pass
    for fmt in (
        "%Y-%m-%d %I:%M %p",
        "%Y-%m-%d %I:%M%p",
        "%Y-%m-%d %H:%M",
        "%m/%d %I:%M %p",
        "%m/%d/%Y %I:%M %p",
    ):
        try:
            dt = datetime.strptime(s, fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=ET)
            return dt.astimezone(ET)
        except Exception:
            continue
    return None


def player_key(name: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\s]+", "", str(name).lower())).strip()


def zero_flags(last10: str) -> dict:
    """Flag any 0 in the L10 window; L5 = first 5 of newest-first list."""
    vals = []
    for part in str(last10 or "").split(","):
        part = part.strip()
        if not part:
            continue
        try:
            vals.append(float(part))
        except ValueError:
            continue
    zero_idx = [i for i, v in enumerate(vals) if v == 0.0]
    in_l5 = any(i < 5 for i in zero_idx)
    in_l10 = bool(zero_idx)
    return {
        "zero_game_flag": in_l10,
        "zero_in_l5": in_l5,
        "zero_in_l10": in_l10,
        "zero_positions_newest_first": zero_idx,
        "last10_values": vals,
    }


def enrich(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for r in df.to_dict(orient="records"):
        tip = parse_tip(r.get("tip"))
        z = zero_flags(r.get("last10_values", ""))
        player = str(r.get("player") or "")
        if not player and r.get("player_team"):
            player = str(r["player_team"]).split(" (")[0]
        check_injury = bool(
            z["zero_game_flag"]
            and "bo jackson" in player.lower()
        )
        team = str(r.get("team") or "")
        # Prefer explicit game_key; else team+tip (avoids empty key blocking all pairs)
        gk = str(r.get("game_key") or "").strip()
        if not gk:
            tip_s = tip.strftime("%Y-%m-%dT%H:%M") if tip is not None else str(r.get("tip") or "")
            gk = f"{team}|{tip_s}" if team or tip_s else ""
        rows.append(
            {
                **r,
                "player": player,
                "tip_dt": tip,
                "model": float(pd.to_numeric(r.get("model_or_score"), errors="coerce") or 0),
                "side": str(r.get("side") or "").upper(),
                "prop": str(r.get("prop") or ""),
                "line": float(r.get("line")),
                "game_key": gk,
                "pk": player_key(player),
                **z,
                "check_injury": check_injury,
                "unconfirmed_edge": str(r.get("side") or "").upper() == "OVER",
            }
        )
    return pd.DataFrame(rows)


def tip_filter(df: pd.DataFrame, now: datetime, buffer_min: int) -> tuple[pd.DataFrame, int]:
    if df.empty:
        return df, 0
    keep = []
    dropped = 0
    cutoff = now + timedelta(minutes=buffer_min)
    for r in df.to_dict(orient="records"):
        tip = r.get("tip_dt")
        if tip is None or tip <= cutoff:
            dropped += 1
            continue
        keep.append(r)
    return pd.DataFrame(keep), dropped


def load_pool(path_5: Path, path_4: Path, now: datetime, buffer_min: int) -> tuple[pd.DataFrame, dict]:
    frames = []
    for p, tag in ((path_5, "5of5"), (path_4, "4of5")):
        if not p.exists() or p.stat().st_size < 20:
            continue
        raw = pd.read_csv(p)
        if raw.empty:
            continue
        df = enrich(raw)
        if df.empty:
            continue
        df["list_src"] = tag
        frames.append(df)
    if not frames:
        return pd.DataFrame(), {"dropped_tip": 0, "before": 0, "after": 0}
    # Prefer 5of5 ranking: sort 5of5 first by original rank, then 4of5-only rows
    all_df = pd.concat(frames, ignore_index=True)
    if "rank" not in all_df.columns:
        all_df["rank"] = range(1, len(all_df) + 1)
    all_df["rank"] = pd.to_numeric(all_df["rank"], errors="coerce").fillna(9999)
    if "model" not in all_df.columns:
        if "model_or_score" in all_df.columns:
            all_df["model"] = pd.to_numeric(all_df["model_or_score"], errors="coerce").fillna(0.0)
        else:
            all_df["model"] = 0.0
    all_df["model"] = pd.to_numeric(all_df["model"], errors="coerce").fillna(0.0)
    # dedupe player+prop keeping best (5of5 over 4of5, then lower rank, then higher model)
    all_df["_src_pri"] = all_df["list_src"].map({"5of5": 0, "4of5": 1})
    all_df = all_df.sort_values(
        ["_src_pri", "rank", "model"], ascending=[True, True, False], kind="mergesort"
    )
    all_df["_prop_k"] = all_df.apply(
        lambda r: f"{r['pk']}|{str(r.get('prop') or '').lower()}", axis=1
    )
    all_df = all_df.drop_duplicates(subset=["_prop_k"], keep="first")
    before = len(all_df)
    filtered, dropped = tip_filter(all_df, now, buffer_min)
    # stable order: 5of5 then 4of5 by rank
    if not filtered.empty:
        filtered = filtered.sort_values(
            ["_src_pri", "rank", "model"], ascending=[True, True, False], kind="mergesort"
        ).reset_index(drop=True)
    return filtered, {"dropped_tip": dropped, "before": before, "after": int(len(filtered))}


@dataclass
class Leg:
    data: dict

    @property
    def pk(self) -> str:
        return self.data["pk"]

    @property
    def game(self) -> str:
        return self.data["game_key"]

    @property
    def prop_key(self) -> str:
        return f"{self.pk}|{str(self.data['prop']).lower()}"


@dataclass
class Pair:
    a: Leg
    b: Leg
    mixed_ou: bool
    note: str
    pair_id: str

    def legs(self) -> list[Leg]:
        return [self.a, self.b]

    def players(self) -> set[str]:
        return {self.a.pk, self.b.pk}

    def games(self) -> set[str]:
        return {self.a.game, self.b.game}


def build_pairs(pool: pd.DataFrame, *, max_pairs: int = 40) -> list[Pair]:
    """Greedy pairs: prefer Under+Over, else next-best; different players; not same game."""
    if pool.empty:
        return []
    unused = pool.to_dict(orient="records")
    used_props: set[str] = set()
    used_pair_legs: set[str] = set()  # prop keys used in any pair
    pairs: list[Pair] = []
    pid = 0

    def take_leg(row: dict) -> Leg | None:
        pk = row["pk"]
        prop_k = f"{pk}|{str(row['prop']).lower()}"
        if prop_k in used_props or prop_k in used_pair_legs:
            return None
        return Leg(row)

    while len(pairs) < max_pairs and len(unused) >= 2:
        # anchor = next unused row
        anchor_row = None
        anchor_idx = None
        for i, r in enumerate(unused):
            leg = take_leg(r)
            if leg is not None:
                anchor_row, anchor_idx = r, i
                break
        if anchor_row is None:
            break
        unused.pop(anchor_idx)
        anchor = Leg(anchor_row)
        want_side = "OVER" if anchor.data["side"] == "UNDER" else "UNDER"
        partner = None
        partner_idx = None
        mixed = False
        note = ""
        # first pass: opposite side, other player, other game
        for i, r in enumerate(unused):
            if r["pk"] == anchor.pk:
                continue
            if r["game_key"] == anchor.game:
                continue
            if take_leg(r) is None:
                continue
            if r["side"] == want_side:
                partner, partner_idx, mixed, note = r, i, True, "Under+Over pair"
                break
        # second pass: any side
        if partner is None:
            for i, r in enumerate(unused):
                if r["pk"] == anchor.pk:
                    continue
                if r["game_key"] == anchor.game:
                    continue
                if take_leg(r) is None:
                    continue
                partner, partner_idx, mixed, note = (
                    r,
                    i,
                    r["side"] != anchor.data["side"],
                    f"same-side fallback ({anchor.data['side']}+{r['side']})",
                )
                break
        if partner is None:
            continue
        unused.pop(partner_idx)
        b = Leg(partner)
        pid += 1
        for leg in (anchor, b):
            used_props.add(leg.prop_key)
            used_pair_legs.add(leg.prop_key)
        pairs.append(
            Pair(
                a=anchor,
                b=b,
                mixed_ou=mixed and {anchor.data["side"], b.data["side"]} == {"OVER", "UNDER"},
                note=note if note else ("Under+Over pair" if mixed else "same-side pair"),
                pair_id=f"P{pid:02d}",
            )
        )
    return pairs


def can_combine(pairs: list[Pair]) -> bool:
    players: set[str] = set()
    games: Counter = Counter()
    props: set[str] = set()
    for p in pairs:
        for leg in p.legs():
            if leg.pk in players:
                return False
            if leg.prop_key in props:
                return False
            players.add(leg.pk)
            props.add(leg.prop_key)
            games[leg.game] += 1
            if games[leg.game] > 2:
                return False
    return True


def combine_pairs(
    pairs: list[Pair],
    size_pairs: int,
    *,
    players_used_in_size: set[str] | None = None,
) -> list[list[Pair]]:
    """Pack disjoint pairs into tickets of size_pairs (2→4-leg, 3→6-leg).

    players_used_in_size: players already on a ticket of this size today (skip).
    """
    banned = set(players_used_in_size or ())
    unused = [p for p in pairs if not (p.players() & banned)]
    tickets: list[list[Pair]] = []
    while len(unused) >= size_pairs:
        chosen: list[Pair] = []
        rest: list[Pair] = []
        for p in unused:
            if len(chosen) >= size_pairs:
                rest.append(p)
                continue
            if p.players() & banned:
                rest.append(p)
                continue
            trial = chosen + [p]
            if can_combine(trial):
                chosen.append(p)
            else:
                rest.append(p)
        if len(chosen) == size_pairs:
            tickets.append(chosen)
            for p in chosen:
                banned |= p.players()
            unused = [p for p in rest if not (p.players() & banned)]
        else:
            unused = unused[1:]
    return tickets


def legs_ok_with_single(
    pair_groups: list[Pair],
    single: dict,
    *,
    max_game: int = 2,
) -> bool:
    """Check pair set + one single: unique players/props, max 2/game."""
    players = {single["pk"]}
    props = {f"{single['pk']}|{str(single['prop']).lower()}"}
    games: Counter = Counter({single["game_key"]: 1})
    for p in pair_groups:
        for leg in p.legs():
            if leg.pk in players or leg.prop_key in props:
                return False
            players.add(leg.pk)
            props.add(leg.prop_key)
            games[leg.game] += 1
            if games[leg.game] > max_game:
                return False
    return True


def pick_singles(
    pool: pd.DataFrame,
    *,
    used_prop_keys: set[str],
    banned_players: set[str],
) -> list[dict]:
    """Next-best unused legs (by list order) not colliding on player/prop."""
    out = []
    for r in pool.to_dict(orient="records"):
        pk = r["pk"]
        prop_k = f"{pk}|{str(r['prop']).lower()}"
        if pk in banned_players or prop_k in used_prop_keys:
            continue
        out.append(r)
    return out


def product_model(legs: list[dict]) -> float:
    p = 1.0
    for leg in legs:
        p *= float(leg["model"])
    return p


def leg_flag_line(leg: dict) -> str:
    bits = []
    book = str(leg.get("book") or "").lower()
    if book == "demon":
        bits.append("Demon, unconfirmed edge")
    elif leg.get("unconfirmed_edge"):
        bits.append("unconfirmed edge")
    if book_below_goblin_be(leg):
        bits.append("below Goblin BE 68%")
    if leg.get("check_injury"):
        bits.append("check injury")
    elif leg.get("zero_game_flag"):
        bits.append("zero_game_flag")
    return "; ".join(bits)


def book_below_goblin_be(leg: dict) -> bool:
    return bool(leg.get("below_goblin_breakeven")) or (
        str(leg.get("book", "")).lower() == "goblin"
        and float(leg.get("model") or 0) < GOBLIN_BE
        and str(leg.get("model_source", "")).startswith("board")
    )


def _check_tag_line(legs: list[dict], header_tags: list[str] | None = None) -> str:
    tags: list[str] = list(header_tags or [])
    for l in legs:
        for t in l.get("check_tags") or []:
            if t and t not in tags:
                tags.append(t)
    return ", ".join(tags) if tags else ""


def ticket_table_md(
    legs: list[dict],
    *,
    sport: str,
    book: str,
    kind: str,
    tid: str,
    note: str,
    header_tags: list[str] | None = None,
) -> str:
    n = len(legs)
    sports = sorted({str(l.get("sport") or sport) for l in legs})
    sport_label = "+".join(sports) if len(sports) > 1 else sport
    lines = [
        f"# {sport_label} {book} {kind} — {tid}",
        "",
        f"Legs: **{n}** · {note}",
        "",
    ]
    tag_line = _check_tag_line(legs, header_tags)
    if tag_line:
        lines.append(f"Checks (labels, not blockers): **{tag_line}**")
    has_over = any(l.get("unconfirmed_edge") for l in legs)
    be_leg = BE_PER_LEG.get(n, 0.55)
    be_ticket = be_leg**n
    all_nba_model = all(str(l.get("sport") or sport) == "NBA" for l in legs) and book == "Standard"
    if all_nba_model:
        prod = product_model(legs)
        lines.append(
            f"Model product: **{prod:.4f}** (info only) · break-even ref ≈ {be_leg:.1%}/leg "
            f"(ticket ≈ {be_ticket:.4f} at {n}-leg). Not a gate. Confirm N-correct on slip."
        )
    elif book == "Goblin" and all(str(l.get("sport") or sport) == "NBA" for l in legs):
        prod = product_model(legs)
        g_be = GOBLIN_BE**n
        lines.append(
            f"Board-ml product: **{prod:.4f}** (unreviewed, info only) · Goblin BE ~{GOBLIN_BE:.0%}/leg "
            f"(ticket ≈ {g_be:.4f}). Not a gate. Confirm payout on slip."
        )
    else:
        # Mixed model/score or non-NBA — never product across Score vs Model
        lines.append(
            f"Model product: **n/a (mixed model / score)** · "
            f"BE ref ≈ {be_leg:.1%}/leg (info only, not a gate)."
        )
    if book.lower() == "demon":
        lines.append("Every leg: **Demon, unconfirmed edge** (actual Demon line).")
    elif has_over:
        lines.append("Contains Over leg(s): **unconfirmed edge**.")
    flags = [leg_flag_line(l) for l in legs if leg_flag_line(l)]
    if flags:
        lines.append("Flags: " + " | ".join(sorted(set(flags))))
    lines += [
        "",
        "| Player | Side | Prop | Line | L10 | L5 | Model/Score | Tip | Flags |",
        "| --- | --- | --- | ---: | --- | --- | ---: | --- | --- |",
    ]
    for l in legs:
        score_label = float(l.get("model") or 0)
        score_txt = f"{score_label:.3f}"
        if str(l.get("sport") or sport) != "NBA":
            score_txt = f"{score_label:.3f} (Score)"
        else:
            score_txt = f"{score_label:.3f} (Model)"
        lines.append(
            f"| {l['player']} | {l['side']} | {l['prop']} | {l['line']} | "
            f"{l.get('l10','')} | {l.get('l5','')} | {score_txt} | "
            f"{l.get('tip','')} | {leg_flag_line(l)} |"
        )
    lines.append("")
    return "\n".join(lines)


def write_ticket(path: Path, md: str, meta: dict) -> None:
    path.write_text(md, encoding="utf-8")
    path.with_suffix(".json").write_text(json.dumps(meta, indent=2, default=str), encoding="utf-8")


def clear_ticket_dir(out_dir: Path) -> None:
    if not out_dir.exists():
        return
    for p in out_dir.glob("*"):
        if p.suffix in {".md", ".json"}:
            p.unlink(missing_ok=True)


def emit_size_tickets(
    *,
    sport: str,
    book: str,
    out_dir: Path,
    size: int,
    tickets_legs: list[tuple[list[dict], str]],
    summary: dict,
) -> None:
    """Write tickets of one size; enforce one player per size across files."""
    used_players: set[str] = set()
    used_legs: set[str] = set()
    kept = 0
    for legs, note in tickets_legs:
        pks = {l["pk"] for l in legs}
        prop_ks = {f"{l['pk']}|{str(l['prop']).lower()}" for l in legs}
        if pks & used_players:
            continue
        if prop_ks & used_legs:
            continue
        # internal uniqueness
        if len(pks) != len(legs):
            continue
        kept += 1
        kind = {2: "pair (2-leg)", 3: "combo (3-leg)", 4: "combo (4-leg)", 5: "combo (5-leg)", 6: "combo (6-leg)"}[
            size
        ]
        prefix = "pair" if size == 2 else f"combo{size}"
        tid = f"{sport.lower()}_{book.lower()}_{prefix}_{kept:02d}"
        for l in legs:
            l["book"] = book
        header_tags = sorted(
            {
                t
                for l in legs
                for t in (l.get("check_tags") or [])
                if t
            }
        )
        md = ticket_table_md(
            legs,
            sport=sport,
            book=book,
            kind=kind,
            tid=tid,
            note=note,
            header_tags=header_tags,
        )
        write_ticket(
            out_dir / f"{tid}.md",
            md,
            {
                "ticket_id": tid,
                "kind": prefix,
                "size": size,
                "legs": legs,
                "note": note,
                "check_tags": header_tags,
            },
        )
        summary["tickets"].append(tid)
        used_players |= pks
        used_legs |= prop_ks
    summary[f"n_size_{size}"] = kept


def build_book(
    *,
    sport: str,
    book: str,
    pool: pd.DataFrame,
    filter_info: dict,
    out_dir: Path,
) -> dict:
    clear_ticket_dir(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary: dict = {
        "sport": sport,
        "book": book,
        "filter": filter_info,
        "pool_after_filter": int(len(pool)),
        "pairs": 0,
        "tickets": [],
        "why_short": [],
    }
    if pool.empty:
        summary["why_short"].append("no rows after tip filter")
        return summary

    # Pairs: also one player once across the pair pool (feeds all sizes)
    pairs = build_pairs(pool)
    # Enforce one player across standalone pair set when emitting size-2
    summary["pairs"] = len(pairs)
    if not pairs:
        summary["why_short"].append(
            "could not form any valid pairs (need 2+ eligible legs, different games/players)"
        )
        return summary

    pair_prop_keys: set[str] = set()
    for p in pairs:
        for leg in p.legs():
            pair_prop_keys.add(leg.prop_key)

    # --- size 2: pairs (player once per size via emit) ---
    size2 = [([p.a.data, p.b.data], f"{p.pair_id} · {p.note}") for p in pairs]
    emit_size_tickets(
        sport=sport, book=book, out_dir=out_dir, size=2, tickets_legs=size2, summary=summary
    )

    # --- size 4: 2 pairs ---
    fours = combine_pairs(pairs, 2)
    size4 = [
        ([leg.data for p in group for leg in p.legs()], " + ".join(p.pair_id for p in group))
        for group in fours
    ]
    emit_size_tickets(
        sport=sport, book=book, out_dir=out_dir, size=4, tickets_legs=size4, summary=summary
    )

    # --- size 6: 3 pairs ---
    sixes = combine_pairs(pairs, 3)
    size6 = [
        ([leg.data for p in group for leg in p.legs()], " + ".join(p.pair_id for p in group))
        for group in sixes
    ]
    emit_size_tickets(
        sport=sport, book=book, out_dir=out_dir, size=6, tickets_legs=size6, summary=summary
    )

    # --- size 3: 1 pair + 1 single (single = next-best leg not on this ticket;
    #     player/leg uniqueness across size-3 tickets enforced in emit) ---
    size3: list[tuple[list[dict], str]] = []
    used_s3_players: set[str] = set()
    used_s3_props: set[str] = set()
    for p in pairs:
        if p.players() & used_s3_players:
            continue
        ticket_props = {p.a.prop_key, p.b.prop_key}
        singles = pick_singles(
            pool,
            used_prop_keys=ticket_props | used_s3_props,
            banned_players=p.players() | used_s3_players,
        )
        for s in singles:
            prop_k = f"{s['pk']}|{str(s['prop']).lower()}"
            if not legs_ok_with_single([p], s):
                continue
            legs = [p.a.data, p.b.data, s]
            size3.append((legs, f"{p.pair_id} + single {s['player']} {s['side']} {s['prop']}"))
            used_s3_players |= p.players() | {s["pk"]}
            used_s3_props |= ticket_props | {prop_k}
            break
    emit_size_tickets(
        sport=sport, book=book, out_dir=out_dir, size=3, tickets_legs=size3, summary=summary
    )

    # --- size 5: 2 pairs + 1 single ---
    size5: list[tuple[list[dict], str]] = []
    used_s5_players: set[str] = set()
    used_s5_props: set[str] = set()
    for group in fours:
        gps = set().union(*(p.players() for p in group))
        if gps & used_s5_players:
            continue
        gprops = set().union(*({p.a.prop_key, p.b.prop_key} for p in group))
        singles = pick_singles(
            pool,
            used_prop_keys=gprops | used_s5_props,
            banned_players=gps | used_s5_players,
        )
        for s in singles:
            prop_k = f"{s['pk']}|{str(s['prop']).lower()}"
            if not legs_ok_with_single(group, s):
                continue
            legs = [leg.data for p in group for leg in p.legs()] + [s]
            note = (
                " + ".join(p.pair_id for p in group)
                + f" + single {s['player']} {s['side']} {s['prop']}"
            )
            size5.append((legs, note))
            used_s5_players |= gps | {s["pk"]}
            used_s5_props |= gprops | {prop_k}
            break
    emit_size_tickets(
        sport=sport, book=book, out_dir=out_dir, size=5, tickets_legs=size5, summary=summary
    )

    for size, need in ((2, 1), (3, 1), (4, 2), (5, 2), (6, 3)):
        n = summary.get(f"n_size_{size}", 0)
        if n == 0:
            summary["why_short"].append(
                f"no {size}-leg tickets (need ≥{need} pair(s)"
                + (" + unused single" if size in (3, 5) else "")
                + f"; pool={len(pool)}, pairs={len(pairs)})"
            )

    idx = [
        f"# {sport} {book} tickets index",
        "",
        f"Pool after {filter_info.get('buffer_min')}-min tip filter: "
        f"**{filter_info.get('after')}** (dropped {filter_info.get('dropped_tip')} of {filter_info.get('before')})",
        (
            f"Pairs formed: **{len(pairs)}** · "
            f"2-leg: **{summary.get('n_size_2', 0)}** · "
            f"3-leg: **{summary.get('n_size_3', 0)}** · "
            f"4-leg: **{summary.get('n_size_4', 0)}** · "
            f"5-leg: **{summary.get('n_size_5', 0)}** · "
            f"6-leg: **{summary.get('n_size_6', 0)}**"
        ),
        "",
        "Break-even shown for information only — never a drop/reorder gate.",
        "One player per ticket size per day.",
        "",
    ]
    if summary["why_short"]:
        idx.append("## Why fewer")
        for w in summary["why_short"]:
            idx.append(f"- {w}")
        idx.append("")
    idx.append("## Files")
    for t in summary["tickets"]:
        idx.append(f"- `{t}.md`")
    (out_dir / f"_index_{sport.lower()}_{book.lower()}.md").write_text("\n".join(idx) + "\n", encoding="utf-8")
    return summary


def _load_check_tags(slate: str) -> dict[str, list[str]]:
    """Map sport → human check tags from master readiness (labels only)."""
    path = REPO / "data" / "reports" / f"wo_daily_master_{slate}.json"
    out: dict[str, list[str]] = {}
    if not path.exists():
        return out
    try:
        d = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return out
    for sp, ev in (d.get("sports") or {}).items():
        tags: list[str] = []
        gates = ev.get("gates") or {}
        l5 = gates.get("2.4_independent_l5") or {}
        if not l5.get("ok"):
            n_m, n_c = l5.get("n_mismatch"), l5.get("n_compared")
            if n_c:
                pct = 100.0 * float(n_m or 0) / float(n_c)
                tags.append(f"UNVERIFIED L5, pre-patch mismatch {pct:.0f}% ({n_m}/{n_c})")
            else:
                tags.append("UNVERIFIED L5, no pre-patch compare")
        if not (gates.get("2.5_prizepicks_card") or {}).get("ok"):
            tags.append("PP card check pending")
        fr = gates.get("2.6_freshness") or {}
        if not fr.get("ok"):
            tags.append(f"STALE LOG newest={fr.get('newest')} lag={fr.get('lag_days')}d")
        for gname in (
            "2.1_regrade_clean",
            "2.2_game_log_table",
            "2.3_l5_l10_lookahead",
            "2.7_participation_scrub",
        ):
            g = gates.get(gname) or {}
            if g and not g.get("ok"):
                tags.append(gname)
        out[str(sp).upper()] = tags
    return out


def _attach_tags(pool: pd.DataFrame, sport: str, tags: list[str]) -> pd.DataFrame:
    if pool.empty:
        return pool
    pool = pool.copy()
    pool["sport"] = sport
    pool["check_tags"] = [list(tags) for _ in range(len(pool))]
    # propagate into row dicts used by Leg
    return pool


def _botd_top3(path_5: Path, sport: str, now: datetime, buffer_min: int) -> pd.DataFrame:
    """Top 3 from a sport's 5/5 Standard list (L10 then L5 then rank)."""
    if not path_5.exists():
        return pd.DataFrame()
    df = enrich(pd.read_csv(path_5))
    if df.empty:
        return df
    df["list_src"] = "5of5"
    df["_src_pri"] = 0
    before = len(df)
    filtered, _ = tip_filter(df, now, buffer_min)
    if filtered.empty:
        return filtered
    # Sort by L10 hits, L5, rank — never by Model/Score across sports
    if "l10_hits" not in filtered.columns:
        filtered["l10_hits"] = filtered.get("l10", "").map(
            lambda x: int(str(x).split("/")[0]) if "/" in str(x) else -1
        )
    if "l5_hits" not in filtered.columns:
        filtered["l5_hits"] = filtered.get("l5", "").map(
            lambda x: int(str(x).split("/")[0]) if "/" in str(x) else -1
        )
    filtered = filtered.sort_values(
        ["l10_hits", "l5_hits", "rank"], ascending=[False, False, True], kind="mergesort"
    ).head(3)
    filtered["sport"] = sport
    filtered["_botd_before"] = before
    return filtered.reset_index(drop=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="2026-10-31")
    ap.add_argument("--tip-buffer-min", type=int, default=30)
    ap.add_argument("--now-et", default="")
    ap.add_argument(
        "--preview",
        action="store_true",
        help="Tag tickets PREVIEW (night-before build; 9AM is authoritative)",
    )
    args = ap.parse_args()
    slate = args.date
    if args.now_et:
        try:
            now = datetime.fromisoformat(args.now_et)
            if now.tzinfo is None:
                now = now.replace(tzinfo=ET)
            now = now.astimezone(ET)
        except Exception:
            now = datetime.now(ET)
    else:
        now = datetime.now(ET)

    ranked = REPO / "outputs" / slate / "ranked"
    tickets_root = REPO / "outputs" / slate / "tickets"
    tickets_root.mkdir(parents=True, exist_ok=True)
    # Remove prior NO_PASS blocker marker (Kevin 1b: checks are labels)
    (tickets_root / "NO_PASS_SPORTS.txt").unlink(missing_ok=True)

    check_tags = _load_check_tags(slate)
    # Kevin 1a/1b: Standard + Goblin + Demon books. NFL Goblins stay off; Demons ON (incl NFL).
    std_sports = ["NBA", "CFB", "NHL", "NFL", "TENNIS", "SOCCER", "GOLF", "CBB"]
    gob_sports = ["NBA", "CFB", "NHL", "TENNIS", "SOCCER", "GOLF", "CBB"]  # no NFL Goblin
    dem_sports = ["NBA", "CFB", "NHL", "NFL", "TENNIS", "SOCCER", "GOLF", "CBB"]

    books: list[tuple[str, str, Path, Path]] = []
    for sp in std_sports:
        books.append(
            (
                sp,
                "Standard",
                ranked / f"{sp.lower()}_ranked_5of5.csv",
                ranked / f"{sp.lower()}_ranked_4of5.csv",
            )
        )
    for sp in gob_sports:
        books.append(
            (
                sp,
                "Goblin",
                ranked / f"{sp.lower()}_goblin_5of5.csv",
                ranked / f"{sp.lower()}_goblin_4of5.csv",
            )
        )
    for sp in dem_sports:
        books.append(
            (
                sp,
                "Demon",
                ranked / f"{sp.lower()}_demon_5of5.csv",
                ranked / f"{sp.lower()}_demon_4of5.csv",
            )
        )

    report = {
        "built_at_et": now.isoformat(),
        "tip_buffer_min": args.tip_buffer_min,
        "rule_1b": "checks are labels not blockers",
        "preview": bool(args.preview),
        "books": [],
    }
    print(f"Ticket build now ET: {now.isoformat()} · buffer {args.tip_buffer_min}m")
    print("Sizes: 2/3/4/5/6 · BE info-only · one player per size · 1b tags only")
    if args.preview:
        print("PREVIEW mode — night-before set; 9AM Final is authoritative")

    # --- Best-of-the-day: Standard + Demon (top 3 × sport, alternate sports) ---
    def _run_botd(label: str, book: str, sports: list[str], list_pat: str) -> None:
        frames = []
        for sp in sports:
            top = _botd_top3(ranked / list_pat.format(sp=sp.lower()), sp, now, args.tip_buffer_min)
            if top.empty:
                continue
            top = _attach_tags(top, sp, check_tags.get(sp, []))
            frames.append(top)
        if not frames:
            print(f"MIXED {book} BOTD: no qualifying sports")
            return
        interleaved = []
        max_n = max(len(f) for f in frames)
        for i in range(max_n):
            for f in frames:
                if i < len(f):
                    interleaved.append(f.iloc[i])
        botd = pd.DataFrame(interleaved).reset_index(drop=True)
        botd["_src_pri"] = 0
        botd["list_src"] = "5of5"
        if "rank" not in botd.columns:
            botd["rank"] = range(1, len(botd) + 1)
        finfo = {
            "dropped_tip": 0,
            "before": int(len(botd)),
            "after": int(len(botd)),
            "buffer_min": args.tip_buffer_min,
            "now_et": now.isoformat(),
            "botd": True,
        }
        sub = tickets_root / label
        summary = build_book(
            sport="MIXED", book=book, pool=botd, filter_info=finfo, out_dir=sub
        )
        report["books"].append(summary)
        print(
            f"MIXED {book} BOTD: pool {len(botd)} · pairs {summary['pairs']} · "
            f"tickets {len(summary['tickets'])}"
        )

    _run_botd("mixed_standard_botd", "Standard", std_sports, "{sp}_ranked_5of5.csv")
    _run_botd("mixed_demon_botd", "Demon", dem_sports, "{sp}_demon_5of5.csv")

    for sport, book, p5, p4 in books:
        # NHL Standard tickets: 5/5 only (thin 4/5 stays off this sport book)
        if sport == "NHL" and book == "Standard":
            p4 = ranked / "_nhl_no_4of5.csv"
        pool, finfo = load_pool(p5, p4, now, args.tip_buffer_min)
        finfo["buffer_min"] = args.tip_buffer_min
        finfo["now_et"] = now.isoformat()
        if not pool.empty:
            pool = _attach_tags(pool, sport, check_tags.get(sport, []))
        if book in ("Goblin", "Demon") and not pool.empty:
            pool = pool.sort_values(["_src_pri", "rank", "model"], ascending=[True, True, False])
            pool = pool.drop_duplicates(subset=["pk"], keep="first").reset_index(drop=True)
        sub = tickets_root / f"{sport.lower()}_{book.lower()}"
        summary = build_book(sport=sport, book=book, pool=pool, filter_info=finfo, out_dir=sub)
        report["books"].append(summary)
        sizes = ", ".join(
            f"{n}×{summary.get(f'n_size_{n}', 0)}" for n in (2, 3, 4, 5, 6)
        )
        print(
            f"{sport} {book}: pool {finfo['after']} (dropped {finfo['dropped_tip']}) · "
            f"pairs {summary['pairs']} · tickets {len(summary['tickets'])} · sizes {sizes}"
        )

    rep_path = REPO / "data" / "reports" / f"daily_wo_tickets_report_{slate}.md"
    lines = [
        f"# Daily WO tickets — {slate}",
        "",
        f"Built at **{now.isoformat()}** · tip buffer **{args.tip_buffer_min}** min",
        "",
        "Kevin 2026-10-31 **1b**: section-2 checks are **labels**, not blockers.",
        "Sizes **2/3/4/5/6**; break-even info only. BOTD = top 3 × sport 5/5 pooled.",
        "NFL Goblins / Longest / Shortest / saves / fantasy / combos off tickets. "
        "Demons ON in `<sport>_demon/` (More only).",
        "",
    ]
    for b in report["books"]:
        lines.append(f"## {b['sport']} {b['book']}")
        f = b["filter"]
        lines.append(
            f"- After filter: **{f['after']}** (dropped {f['dropped_tip']} / {f['before']})"
        )
        lines.append(
            f"- Pairs: **{b['pairs']}** · "
            f"2/3/4/5/6: "
            f"{b.get('n_size_2', 0)}/"
            f"{b.get('n_size_3', 0)}/"
            f"{b.get('n_size_4', 0)}/"
            f"{b.get('n_size_5', 0)}/"
            f"{b.get('n_size_6', 0)} · "
            f"files: **{len(b['tickets'])}**"
        )
        if b["why_short"]:
            for w in b["why_short"]:
                lines.append(f"- Why fewer: {w}")
        lines.append("")
    lines.append("Tickets: `outputs/{}/tickets/`".format(slate))
    rep_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    (REPO / "data" / "reports" / f"daily_wo_tickets_report_{slate}.json").write_text(
        json.dumps(report, indent=2, default=str), encoding="utf-8"
    )
    print(f"Wrote {rep_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
