"""Real PrizePicks ticket logger — separate from Card / Manual / Paper P&L.

Same spirit as the paper track (append-only log + daily rollup + check-in
summary), but tagged ``track=real_tickets`` so Income never rolls these into
Card stats. Mixed Standard/Goblin payouts are never assumed: EV vs break-even
only runs when ``exact_quoted_payout`` is a real logged quote.
"""

from __future__ import annotations

import csv
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

TRACK = "real_tickets"
EV_LABEL = "real"
CHECKIN_N = 30  # re-run summary once this many slips are logged
FACES = ("Standard", "Goblin", "Demon")

SLIPS_NAME = "slips.jsonl"
RUNNING_NAME = "running_log.csv"
SUMMARY_NAME = "summary_latest.json"
SUMMARY_MD = "summary_latest.md"


def repo_root_from_here() -> Path:
    return Path(__file__).resolve().parents[1]


def log_dir(repo_root: Path | None = None) -> Path:
    root = repo_root or repo_root_from_here()
    return root / "data" / "reports" / "real_tickets"


def slips_path(repo_root: Path | None = None) -> Path:
    return log_dir(repo_root) / SLIPS_NAME


def running_path(repo_root: Path | None = None) -> Path:
    return log_dir(repo_root) / RUNNING_NAME


def summary_paths(repo_root: Path | None = None) -> tuple[Path, Path]:
    d = log_dir(repo_root)
    return d / SUMMARY_NAME, d / SUMMARY_MD


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _f(raw: Any) -> float | None:
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(val):
        return None
    return val


def _norm_player(raw: Any) -> str:
    return " ".join(str(raw or "").strip().lower().replace(".", "").split())


def normalize_pick_type(raw: Any) -> str:
    s = str(raw or "").strip().lower()
    if "gob" in s:
        return "Goblin"
    if "dem" in s:
        return "Demon"
    if "std" in s or "standard" in s or not s:
        return "Standard"
    return "Standard"


def normalize_direction(raw: Any) -> str:
    s = str(raw or "").strip().upper()
    if s in {"LOWER", "U", "UNDER"}:
        return "UNDER"
    if s in {"HIGHER", "O", "OVER", "MORE"}:
        return "OVER"
    return s or "OVER"


def normalize_result(raw: Any) -> str:
    s = str(raw or "").strip().lower()
    if s in {"won", "win", "hit", "correct"}:
        return "won" if s in {"won", "win"} else "HIT"
    if s in {"lost", "loss", "miss", "incorrect"}:
        return "lost" if s in {"lost", "loss"} else "MISS"
    if s in {"void", "dnp", "push", "refunded", "refund"}:
        if s in {"refunded", "refund"}:
            return "refunded"
        return "VOID"
    if s in {"cashed_out", "cashout"}:
        return "cashed_out"
    if s in {"pending", ""}:
        return "pending"
    return s


def leg_result_mark(raw: Any) -> str:
    """HIT / MISS / VOID / PENDING for a single leg."""
    s = str(raw or "").strip().upper()
    if s in {"HIT", "CORRECT", "WON"}:
        return "HIT"
    if s in {"MISS", "INCORRECT", "LOST"}:
        return "MISS"
    if s in {"VOID", "DNP", "PUSH", "REBOOT"}:
        return "VOID"
    pp = str(raw or "").strip().lower()
    if pp in {"correct", "hit"}:
        return "HIT"
    if pp in {"incorrect", "miss"}:
        return "MISS"
    if pp in {"dnp", "void", "push", "reboot"}:
        return "VOID"
    return "PENDING"


def power_break_even_leg_rate(quoted_payout: float | None, n: int) -> float | None:
    """Implied per-leg hit rate for a Power all-hit: (1 / payout)^(1/n)."""
    if quoted_payout is None or n < 1:
        return None
    try:
        px = float(quoted_payout)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(px) or px <= 0:
        return None
    return round((1.0 / px) ** (1.0 / n), 6)


def normalize_payout_curve(raw: Any) -> dict[int, float]:
    """{hits: multiplier} from a PP payouts table ({"6": {"multiplier": 25}}) or {6: 25}."""
    out: dict[int, float] = {}
    if not isinstance(raw, dict):
        return out
    for key, val in raw.items():
        try:
            hits = int(key)
        except (TypeError, ValueError):
            continue
        mult = _f(val.get("multiplier")) if isinstance(val, dict) else _f(val)
        if mult is not None and math.isfinite(mult) and mult >= 0:
            out[hits] = mult
    return out


def flex_ev_at(curve: dict[int, float], n: int, p: float) -> float:
    return sum(math.comb(n, k) * p**k * (1.0 - p) ** (n - k) * mult for k, mult in curve.items() if 0 <= k <= n)


def flex_break_even_leg_rate(curve: dict[int, float] | None, n: int) -> float | None:
    """Per-leg hit rate where the slip's own Flex ladder returns exactly 1x (independent legs)."""
    if not curve or n < 1 or flex_ev_at(curve, n, 1.0) < 1.0:
        return None
    lo, hi = 0.0, 1.0
    for _ in range(60):
        mid = (lo + hi) / 2.0
        if flex_ev_at(curve, n, mid) < 1.0:
            lo = mid
        else:
            hi = mid
    return round(hi, 6)


def face_block(legs: list[dict[str, Any]]) -> str:
    """Strict face block. Mixed faces never merge into Standard/Goblin/Demon."""
    faces = {normalize_pick_type(leg.get("pick_type")) for leg in legs if isinstance(leg, dict)}
    faces.discard("")
    if not faces:
        return "unknown"
    if len(faces) == 1:
        return next(iter(faces))
    return "mixed_faces"


def sport_label(legs: list[dict[str, Any]]) -> tuple[str, list[str]]:
    sports = sorted(
        {
            str(leg.get("sport") or leg.get("league") or "").strip().upper()
            for leg in legs
            if isinstance(leg, dict) and str(leg.get("sport") or leg.get("league") or "").strip()
        }
    )
    if not sports:
        return "UNKNOWN", []
    if len(sports) == 1:
        return sports[0], sports
    return "MIXED", sports


def gap_vs_line(*, avg: float | None, line: float | None, direction: str) -> float | None:
    if avg is None or line is None:
        return None
    if direction == "UNDER":
        return round(line - avg, 4)
    return round(avg - line, 4)


def normalize_leg(raw: dict[str, Any]) -> dict[str, Any]:
    direction = normalize_direction(raw.get("direction") or raw.get("dir"))
    line = _f(raw.get("line"))
    l5_avg = _f(raw.get("l5_avg") or raw.get("last5_avg"))
    l10_avg = _f(raw.get("l10_avg") or raw.get("last10_avg"))
    season_hr = _f(
        raw.get("season_hit_rate")
        or raw.get("intel_season_hit_rate")
        or raw.get("hit_rate")
        or raw.get("season_hit_pct_over")
    )
    # season_hit_rate may be 0–1 or 0–100
    if season_hr is not None and season_hr > 1.5:
        season_hr = round(season_hr / 100.0, 6)
    mark = leg_result_mark(raw.get("result") or raw.get("manual_result") or raw.get("pp_result"))
    out: dict[str, Any] = {
        "player": str(raw.get("player") or "").strip(),
        "prop_type": str(raw.get("prop_type") or raw.get("prop") or "").strip(),
        "pick_type": normalize_pick_type(raw.get("pick_type") or raw.get("pick")),
        "line": line,
        "standard_line": _f(raw.get("standard_line") or raw.get("book_line")),
        "direction": direction,
        "result": mark,
        "season_hit_rate": season_hr,
        "l5_over": _f(raw.get("l5_over") or raw.get("last5_over")),
        "l5_under": _f(raw.get("l5_under") or raw.get("last5_under")),
        "l10_over": _f(raw.get("l10_over") or raw.get("last10_over")),
        "l10_under": _f(raw.get("l10_under") or raw.get("last10_under")),
        "l5_avg": l5_avg,
        "l10_avg": l10_avg,
        "l5_gap": gap_vs_line(avg=l5_avg, line=line, direction=direction),
        "l10_gap": gap_vs_line(avg=l10_avg, line=line, direction=direction),
        "def_tier": str(raw.get("def_tier") or raw.get("opp_def_tier") or "").strip() or None,
        "off_tier": str(raw.get("off_tier") or raw.get("team_off_tier") or "").strip() or None,
        "team_off_rank": _f(raw.get("team_off_rank") or raw.get("off_rank")),
        "opp_def_rank": _f(raw.get("opp_def_rank") or raw.get("stat_def_rank") or raw.get("def_rank")),
        "team": str(raw.get("team") or "").strip() or None,
        "opp": str(raw.get("opp") or raw.get("opponent") or raw.get("opp_team") or "").strip() or None,
        "sport": str(raw.get("sport") or raw.get("league") or "").strip().upper() or None,
        "actual": _f(raw.get("actual") or raw.get("actual_value")),
    }
    # Drop empty optional keys for a tighter jsonl row
    return {k: v for k, v in out.items() if v is not None and v != ""}


def _fingerprint(legs: list[dict[str, Any]], *, product: str, date: str) -> str:
    try:
        from ui_runner.placed_pnl import ticket_fingerprint

        base = ticket_fingerprint(legs)
    except Exception:
        parts = []
        for leg in legs:
            parts.append(
                "|".join(
                    [
                        _norm_player(leg.get("player")),
                        str(leg.get("prop_type") or "").lower(),
                        str(leg.get("direction") or "").upper(),
                        str(leg.get("line") or ""),
                        normalize_pick_type(leg.get("pick_type")),
                    ]
                )
            )
        base = ";".join(parts)
    prod = "flex" if "flex" in product.lower() else "power"
    return f"{date}|{prod}|{base}"


def load_slips(repo_root: Path | None = None) -> list[dict[str, Any]]:
    path = slips_path(repo_root)
    if not path.is_file():
        return []
    out: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(row, dict):
                out.append(row)
    return out


def duplicate_players_on_date(
    *,
    date: str,
    players: list[str],
    existing: list[dict[str, Any]] | None = None,
    exclude_id: str | None = None,
) -> list[str]:
    """Players already logged on this date on another slip."""
    have = {_norm_player(p) for p in players if _norm_player(p)}
    if not have:
        return []
    rows = existing if existing is not None else load_slips()
    reused: set[str] = set()
    for row in rows:
        if str(row.get("date") or "")[:10] != date[:10]:
            continue
        if exclude_id and str(row.get("id") or "") == exclude_id:
            continue
        for leg in row.get("legs") or []:
            if not isinstance(leg, dict):
                continue
            key = _norm_player(leg.get("player"))
            if key in have:
                reused.add(str(leg.get("player") or "").strip() or key)
    return sorted(reused)


def build_slip(
    *,
    date: str,
    legs: list[dict[str, Any]],
    power_or_flex: str = "Power",
    stake: float = 20.0,
    exact_quoted_payout: float | None = None,
    result: str = "pending",
    returned_amount: float | None = None,
    source: str = "cli",
    slip_id: str | None = None,
    notes: str = "",
    existing: list[dict[str, Any]] | None = None,
    payout_curve: dict[Any, Any] | None = None,
) -> dict[str, Any]:
    day = str(date or "")[:10]
    if len(day) != 10:
        raise ValueError("date must be YYYY-MM-DD")
    norm_legs = [normalize_leg(leg) for leg in legs if isinstance(leg, dict) and str(leg.get("player") or "").strip()]
    if not (2 <= len(norm_legs) <= 6):
        raise ValueError("need 2 to 6 legs")
    product = "Flex" if "flex" in str(power_or_flex or "").lower() else "Power"
    sport, sports = sport_label(norm_legs)
    face = face_block(norm_legs)
    mixed_face = face == "mixed_faces"
    n = len(norm_legs)
    curve = normalize_payout_curve(payout_curve) if product == "Flex" else {}
    quoted = _f(exact_quoted_payout)
    if quoted is None and curve.get(n):
        quoted = curve[n]
    # Never invent a mixed-face payout.
    if mixed_face and quoted is None:
        payout_assumed = False
        quoted_ok = False
    else:
        payout_assumed = False
        quoted_ok = quoted is not None and quoted > 0

    if product == "Power":
        be = power_break_even_leg_rate(quoted, n) if quoted_ok else None
    else:
        be = flex_break_even_leg_rate(curve, n)

    players = [str(leg.get("player") or "") for leg in norm_legs]
    dupes = duplicate_players_on_date(date=day, players=players, existing=existing)
    flags: list[str] = []
    if sport == "MIXED":
        flags.append("mixed_sport")
    if dupes:
        flags.append("duplicate_player_same_date")
    if mixed_face and not quoted_ok:
        flags.append("mixed_face_unquoted")
    if product == "Power" and quoted_ok and be is not None:
        flags.append(f"power_break_even_leg={be:.4f}")
    if product == "Flex" and be is not None:
        flags.append(f"flex_break_even_leg={be:.4f}")

    slip_result = str(result or "pending").strip().lower()
    if slip_result in {"win", "hit"}:
        slip_result = "won"
    if slip_result in {"loss", "miss"}:
        slip_result = "lost"
    if slip_result in {"refund"}:
        slip_result = "refunded"
    if slip_result not in {"won", "lost", "refunded", "cashed_out", "pending"}:
        slip_result = "pending"

    returned = _f(returned_amount)
    # PP settled parses carry won=0 on refunds; a refund returns the stake.
    if slip_result == "refunded" and not returned:
        returned = float(stake)
    if returned is None:
        if slip_result == "lost":
            returned = 0.0
        elif slip_result == "refunded":
            returned = float(stake)
        elif slip_result == "won" and quoted_ok:
            returned = round(float(stake) * float(quoted), 2)
        else:
            returned = None

    fp = _fingerprint(norm_legs, product=product, date=day)
    sid = slip_id or fp
    return {
        "id": sid,
        "track": TRACK,
        "ev_label": EV_LABEL,
        "exclude_from_card": True,
        "exclude_from_book": True,
        "paper": False,
        "date": day,
        "sport": sport,
        "sports": sports,
        "slip_length": n,
        "power_or_flex": product,
        "stake": round(float(stake), 2),
        "exact_quoted_payout": quoted if quoted_ok else None,
        "quoted_payout_source": "logged" if quoted_ok else ("mixed_unquoted" if mixed_face else "unknown"),
        "payout_assumed": False,
        "mixed_face": mixed_face,
        "face_block": face,
        "result": slip_result,
        "returned_amount": returned,
        "break_even_leg_hit_rate": be,
        "break_even_basis": ("flex_curve" if product == "Flex" else "power") if be is not None else None,
        "payout_curve": {str(k): v for k, v in sorted(curve.items())} or None,
        "flags": flags,
        "duplicate_players": dupes,
        "legs": norm_legs,
        "source": source,
        "fingerprint": fp,
        "notes": notes or None,
        "logged_at": _utc_now(),
    }


def append_slip(
    slip: dict[str, Any],
    *,
    repo_root: Path | None = None,
    replace_same_id: bool = True,
) -> dict[str, Any]:
    """Append (or replace same id) one real slip. Rebuilds running_log.csv."""
    root = repo_root or repo_root_from_here()
    d = log_dir(root)
    d.mkdir(parents=True, exist_ok=True)
    path = slips_path(root)
    existing = load_slips(root)
    sid = str(slip.get("id") or "")
    if replace_same_id and sid:
        existing = [row for row in existing if str(row.get("id") or "") != sid]
    existing.append(slip)
    with path.open("w", encoding="utf-8") as fh:
        for row in existing:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    write_running_log(existing, repo_root=root)
    return {
        "ok": True,
        "path": str(path),
        "n_slips": len(existing),
        "checkin_due": len(existing) >= CHECKIN_N,
        "checkin_n": CHECKIN_N,
        "id": sid,
        "flags": list(slip.get("flags") or []),
    }


def write_running_log(slips: list[dict[str, Any]] | None = None, *, repo_root: Path | None = None) -> Path:
    root = repo_root or repo_root_from_here()
    rows = slips if slips is not None else load_slips(root)
    by_date: dict[str, dict[str, Any]] = {}
    for slip in rows:
        day = str(slip.get("date") or "")[:10]
        if len(day) != 10:
            continue
        agg = by_date.get(day)
        if agg is None:
            agg = {
                "date": day,
                "tickets_built": 0,
                "tickets_won": 0,
                "tickets_lost": 0,
                "tickets_void": 0,
                "tickets_pending": 0,
                "staked": 0.0,
                "returned": 0.0,
                "legs_hit": 0,
                "legs_miss": 0,
                "legs_void": 0,
            }
            by_date[day] = agg
        agg["tickets_built"] += 1
        agg["staked"] += float(slip.get("stake") or 0)
        ret = slip.get("returned_amount")
        if ret is not None:
            agg["returned"] += float(ret)
        res = str(slip.get("result") or "")
        if res == "won":
            agg["tickets_won"] += 1
        elif res == "lost":
            agg["tickets_lost"] += 1
        elif res in {"refunded", "cashed_out"}:
            agg["tickets_void"] += 1
        else:
            agg["tickets_pending"] += 1
        for leg in slip.get("legs") or []:
            mark = str(leg.get("result") or "")
            if mark == "HIT":
                agg["legs_hit"] += 1
            elif mark == "MISS":
                agg["legs_miss"] += 1
            elif mark == "VOID":
                agg["legs_void"] += 1
    path = running_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "date",
        "tickets_built",
        "tickets_won",
        "tickets_lost",
        "tickets_void",
        "tickets_pending",
        "staked",
        "returned",
        "net",
        "win_rate",
        "legs_hit",
        "legs_miss",
        "legs_void",
        "leg_hit_rate",
    ]
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        for day in sorted(by_date):
            agg = by_date[day]
            decided = agg["tickets_won"] + agg["tickets_lost"]
            legs_dec = agg["legs_hit"] + agg["legs_miss"]
            net = agg["returned"] - agg["staked"]
            writer.writerow(
                {
                    "date": day,
                    "tickets_built": agg["tickets_built"],
                    "tickets_won": agg["tickets_won"],
                    "tickets_lost": agg["tickets_lost"],
                    "tickets_void": agg["tickets_void"],
                    "tickets_pending": agg["tickets_pending"],
                    "staked": round(agg["staked"], 2),
                    "returned": round(agg["returned"], 2),
                    "net": round(net, 2),
                    "win_rate": round(agg["tickets_won"] / decided, 4) if decided else "",
                    "legs_hit": agg["legs_hit"],
                    "legs_miss": agg["legs_miss"],
                    "legs_void": agg["legs_void"],
                    "leg_hit_rate": round(agg["legs_hit"] / legs_dec, 4) if legs_dec else "",
                }
            )
    return path


def _empty_bucket() -> dict[str, Any]:
    return {
        "n": 0,
        "won": 0,
        "lost": 0,
        "other": 0,
        "staked": 0.0,
        "returned": 0.0,
        "quoted_n": 0,
        "ev_vs_quote_sum": 0.0,
        "legs_hit": 0,
        "legs_miss": 0,
        "be_n": 0,
        "be_sum": 0.0,
        "by_length": {},
    }


def _add_leg_stats(bucket: dict[str, Any], slip: dict[str, Any]) -> None:
    for leg in slip.get("legs") or []:
        mark = str(leg.get("result") or "") if isinstance(leg, dict) else ""
        if mark == "HIT":
            bucket["legs_hit"] = int(bucket.get("legs_hit") or 0) + 1
        elif mark == "MISS":
            bucket["legs_miss"] = int(bucket.get("legs_miss") or 0) + 1
    be = _f(slip.get("break_even_leg_hit_rate"))
    if be is not None:
        bucket["be_n"] = int(bucket.get("be_n") or 0) + 1
        bucket["be_sum"] = float(bucket.get("be_sum") or 0.0) + be


def _leg_stats(bucket: dict[str, Any]) -> dict[str, Any]:
    hit = int(bucket.get("legs_hit") or 0)
    decided = hit + int(bucket.get("legs_miss") or 0)
    be_n = int(bucket.get("be_n") or 0)
    hr = round(100.0 * hit / decided, 1) if decided else None
    be = round(100.0 * float(bucket.get("be_sum") or 0.0) / be_n, 1) if be_n else None
    return {
        "legs_decided": decided,
        "legs_hit": hit,
        "leg_hit_rate_pct": hr,
        "break_even_pct": be,
        "break_even_n": be_n,
        "gap_pts": round(hr - be, 1) if hr is not None and be is not None else None,
    }


def _add_to_bucket(bucket: dict[str, Any], slip: dict[str, Any]) -> None:
    _add_leg_stats(bucket, slip)
    bucket["n"] += 1
    stake = float(slip.get("stake") or 0)
    ret = slip.get("returned_amount")
    ret_f = float(ret) if ret is not None else 0.0
    bucket["staked"] += stake
    if ret is not None:
        bucket["returned"] += ret_f
    res = str(slip.get("result") or "")
    if res == "won":
        bucket["won"] += 1
    elif res == "lost":
        bucket["lost"] += 1
    else:
        bucket["other"] += 1
    n = int(slip.get("slip_length") or 0)
    length = bucket["by_length"].setdefault(str(n), _empty_bucket())
    # avoid infinite recursion on nested by_length
    if "by_length" in length and not length["by_length"]:
        pass
    _add_leg_stats(length, slip)
    length["n"] += 1
    length["staked"] += stake
    if ret is not None:
        length["returned"] += ret_f
    if res == "won":
        length["won"] += 1
    elif res == "lost":
        length["lost"] += 1
    else:
        length["other"] += 1
    quoted = _f(slip.get("exact_quoted_payout"))
    if quoted and quoted > 0 and res in {"won", "lost"} and not slip.get("payout_assumed"):
        # Realized multiple vs quoted: won → quoted, lost → 0
        realized_x = quoted if res == "won" else 0.0
        # EV contribution relative to break-even of 1.0x stake return
        # (quoted - 1) if win expectation; here we accumulate realized - 1 per slip
        length["quoted_n"] = int(length.get("quoted_n") or 0) + 1
        length["ev_vs_quote_sum"] = float(length.get("ev_vs_quote_sum") or 0.0) + (realized_x - 1.0)
        bucket["quoted_n"] += 1
        bucket["ev_vs_quote_sum"] += realized_x - 1.0


def _finalize_bucket(bucket: dict[str, Any]) -> dict[str, Any]:
    decided = bucket["won"] + bucket["lost"]
    staked = bucket["staked"]
    returned = bucket["returned"]
    net = returned - staked
    out = {
        "n": bucket["n"],
        "won": bucket["won"],
        "lost": bucket["lost"],
        "other": bucket["other"],
        "staked": round(staked, 2),
        "returned": round(returned, 2),
        "net": round(net, 2),
        "roi_pct": round(100.0 * net / staked, 2) if staked else None,
        "win_rate_pct": round(100.0 * bucket["won"] / decided, 2) if decided else None,
        "quoted_n": bucket["quoted_n"],
        "avg_realized_ev_vs_1x": (
            round(bucket["ev_vs_quote_sum"] / bucket["quoted_n"], 4)
            if bucket["quoted_n"]
            else None
        ),
        **_leg_stats(bucket),
        "by_length": {},
    }
    for n, sub in sorted((bucket.get("by_length") or {}).items(), key=lambda kv: int(kv[0] or 0)):
        # leaf buckets have no nested by_length growth needed
        leaf = {
            "n": sub["n"],
            "won": sub["won"],
            "lost": sub["lost"],
            "other": sub["other"],
            "staked": round(sub["staked"], 2),
            "returned": round(sub["returned"], 2),
            "net": round(sub["returned"] - sub["staked"], 2),
            "roi_pct": (
                round(100.0 * (sub["returned"] - sub["staked"]) / sub["staked"], 2)
                if sub["staked"]
                else None
            ),
            "win_rate_pct": (
                round(100.0 * sub["won"] / (sub["won"] + sub["lost"]), 2)
                if (sub["won"] + sub["lost"])
                else None
            ),
            "quoted_n": int(sub.get("quoted_n") or 0),
            "avg_realized_ev_vs_1x": (
                round(float(sub.get("ev_vs_quote_sum") or 0.0) / int(sub["quoted_n"]), 4)
                if int(sub.get("quoted_n") or 0)
                else None
            ),
            **_leg_stats(sub),
            "break_even_note": (
                "Power break-even leg rate = (1 / exact_quoted_payout)^(1/n); Flex uses the "
                "slip's own payout ladder; mixed Standard/Goblin omitted until a real quote is logged"
            ),
        }
        out["by_length"][str(n)] = leaf
    return out


def summarize(repo_root: Path | None = None) -> dict[str, Any]:
    """EV/ROI vs quoted break-even. Standard / Goblin / Demon stay separate."""
    root = repo_root or repo_root_from_here()
    slips = load_slips(root)
    blocks = {face: _empty_bucket() for face in FACES}
    blocks["mixed_faces"] = _empty_bucket()
    by_length_all = _empty_bucket()
    flags = {
        "mixed_sport": 0,
        "duplicate_player_same_date": 0,
        "mixed_face_unquoted": 0,
    }
    for slip in slips:
        face = str(slip.get("face_block") or face_block(slip.get("legs") or []))
        if face not in blocks:
            face = "mixed_faces" if face == "mixed_faces" else "mixed_faces"
        _add_to_bucket(blocks[face], slip)
        _add_to_bucket(by_length_all, slip)
        for flag in slip.get("flags") or []:
            if flag in flags:
                flags[flag] += 1
            elif flag.startswith("duplicate_player"):
                flags["duplicate_player_same_date"] += 1

    summary = {
        "built_at": _utc_now(),
        "track": TRACK,
        "exclude_from_card": True,
        "n_slips": len(slips),
        "checkin_n": CHECKIN_N,
        "checkin_due": len(slips) >= CHECKIN_N,
        "checkin_note": (
            f"Re-run this summary after ~{CHECKIN_N} logged slips "
            "(sample-size trigger, not a calendar date)."
        ),
        "payout_rule": (
            "Do not assume payouts for mixed Standard/Goblin slips until "
            "exact_quoted_payout is logged. payout_assumed is always false."
        ),
        "flags": flags,
        "all": _finalize_bucket(by_length_all),
        "blocks": {
            # Strictly separate face blocks — never combined as "mix"
            "Standard": _finalize_bucket(blocks["Standard"]),
            "Goblin": _finalize_bucket(blocks["Goblin"]),
            "Demon": _finalize_bucket(blocks["Demon"]),
            "mixed_faces": _finalize_bucket(blocks["mixed_faces"]),
        },
        "mixed_faces_note": (
            "mixed_faces is reporting-only until real quotes exist; "
            "it is not merged into Standard/Goblin/Demon."
        ),
    }
    json_path, md_path = summary_paths(root)
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    md_path.write_text(format_summary_md(summary), encoding="utf-8")
    write_running_log(slips, repo_root=root)
    return summary


def _leg_stats_md(b: dict[str, Any]) -> str:
    return (
        f"legs={b.get('legs_hit')}/{b.get('legs_decided')} "
        f"leg_hit_rate={b.get('leg_hit_rate_pct')}% "
        f"break_even={b.get('break_even_pct')}% (n={b.get('break_even_n')}) "
        f"gap_pts={b.get('gap_pts')}"
    )


def format_summary_md(summary: dict[str, Any]) -> str:
    lines = [
        "# Real-ticket log summary",
        "",
        f"- Built: `{summary.get('built_at')}`",
        f"- Slips logged: **{summary.get('n_slips')}**",
        f"- Check-in due (≥{summary.get('checkin_n')}): **{summary.get('checkin_due')}**",
        f"- {summary.get('checkin_note')}",
        f"- {summary.get('payout_rule')}",
        "",
        "## All slips",
    ]
    all_b = summary.get("all") or {}
    lines.append(
        f"- n={all_b.get('n')} won={all_b.get('won')} lost={all_b.get('lost')} "
        f"net={all_b.get('net')} ROI={all_b.get('roi_pct')}% "
        f"win_rate={all_b.get('win_rate_pct')}% {_leg_stats_md(all_b)}"
    )
    lines.append("")
    lines.append("## Face blocks (strictly separate)")
    for face in (*FACES, "mixed_faces"):
        block = (summary.get("blocks") or {}).get(face) or {}
        lines.append(f"### {face}")
        lines.append(
            f"- n={block.get('n')} won={block.get('won')} lost={block.get('lost')} "
            f"net={block.get('net')} ROI={block.get('roi_pct')}% "
            f"win_rate={block.get('win_rate_pct')}% {_leg_stats_md(block)}"
        )
        for n, leaf in (block.get("by_length") or {}).items():
            lines.append(
                f"  - {n}-leg: n={leaf.get('n')} won={leaf.get('won')} "
                f"net={leaf.get('net')} ROI={leaf.get('roi_pct')}% "
                f"{_leg_stats_md(leaf)} "
                f"quoted_n={leaf.get('quoted_n')} "
                f"avg_realized_ev_vs_1x={leaf.get('avg_realized_ev_vs_1x')}"
            )
        lines.append("")
    flags = summary.get("flags") or {}
    lines.append("## Flags")
    for k, v in flags.items():
        lines.append(f"- {k}: {v}")
    lines.append("")
    lines.append(str(summary.get("mixed_faces_note") or ""))
    lines.append("")
    return "\n".join(lines)


def slip_from_pp_parsed(raw: dict[str, Any]) -> dict[str, Any]:
    """Map a PrizePicks settled-entry parse into the real-ticket schema."""
    legs_in = raw.get("legs") or []
    legs: list[dict[str, Any]] = []
    for leg in legs_in:
        if not isinstance(leg, dict):
            continue
        mark = leg_result_mark(leg.get("manual_result") or leg.get("pp_result"))
        legs.append(
            {
                "player": leg.get("player"),
                "prop_type": leg.get("prop_type") or leg.get("prop"),
                "pick_type": leg.get("pick_type") or "Standard",
                "line": leg.get("line"),
                "standard_line": leg.get("standard_line"),
                "direction": leg.get("direction"),
                "sport": leg.get("sport") or leg.get("league"),
                "result": mark,
                "actual": leg.get("actual"),
            }
        )
    stake = float(raw.get("stake") or 20)
    won = _f(raw.get("won"))
    result = str(raw.get("result") or "pending").lower()
    quoted = None
    # Prefer explicit all-hit multiplier from payouts table when present
    payouts = raw.get("payouts") if isinstance(raw.get("payouts"), dict) else {}
    n = len(legs)
    if n and str(n) in payouts and isinstance(payouts[str(n)], dict):
        quoted = _f(payouts[str(n)].get("multiplier"))
    if quoted is None and result == "won" and stake > 0 and won is not None and won > 0:
        # Only back into quote on a full win — never invent mixed quotes from losses
        faces = {normalize_pick_type(leg.get("pick_type")) for leg in legs}
        if len(faces) == 1:
            quoted = round(won / stake, 4)
    return build_slip(
        date=str(raw.get("game_date") or raw.get("created") or "")[:10],
        legs=legs,
        power_or_flex=str(raw.get("product") or "Power"),
        stake=stake,
        exact_quoted_payout=quoted,
        result=result,
        returned_amount=won if won is not None else None,
        source="pp_import",
        slip_id=str(raw.get("id") or "") or None,
        notes="imported from PrizePicks settled history",
        payout_curve=payouts,
    )


_SLATE_BASIS_KEYS = (
    "season_hit_rate",
    "intel_season_hit_rate",
    "hit_rate",
    "l5_over",
    "l5_under",
    "l10_over",
    "l10_under",
    "l5_avg",
    "l10_avg",
    "def_tier",
    "off_tier",
    "team_off_rank",
    "opp_def_rank",
    "stat_def_rank",
    "standard_line",
    "team",
    "opp",
    "opp_team",
)


def enrich_legs_from_slate(
    legs: list[dict[str, Any]],
    *,
    repo_root: Path | None = None,
) -> list[dict[str, Any]]:
    """Best-effort pick-basis fill from slate_latest (identical fields for manual vs model)."""
    root = repo_root or repo_root_from_here()
    candidates = [
        root / "ui_runner" / "templates" / "slate_latest.json",
        root / "ui_runner" / "runtime" / "slate_latest.json",
        root / "mobile" / "www" / "slate_latest.json",
    ]
    payload = None
    for path in candidates:
        if not path.is_file():
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            break
        except (OSError, json.JSONDecodeError):
            continue
    if not isinstance(payload, dict):
        return legs
    sports = payload.get("sports") if isinstance(payload.get("sports"), dict) else {}
    index: dict[tuple[str, str, str], dict[str, Any]] = {}
    for rows in sports.values():
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            key = (
                _norm_player(row.get("player")),
                " ".join(str(row.get("prop") or row.get("prop_type") or "").lower().split()),
                normalize_pick_type(row.get("pick_type") or row.get("pick")).lower(),
            )
            index[key] = row
    out: list[dict[str, Any]] = []
    for leg in legs:
        if not isinstance(leg, dict):
            continue
        row = dict(leg)
        key = (
            _norm_player(row.get("player")),
            " ".join(str(row.get("prop_type") or row.get("prop") or "").lower().split()),
            normalize_pick_type(row.get("pick_type")).lower(),
        )
        match = index.get(key)
        if match:
            for field in _SLATE_BASIS_KEYS:
                if row.get(field) in (None, "", 0, "0") and match.get(field) not in (None, ""):
                    row[field] = match.get(field)
            if row.get("opp") in (None, "") and match.get("opp_team"):
                row["opp"] = match.get("opp_team")
        out.append(row)
    return out
