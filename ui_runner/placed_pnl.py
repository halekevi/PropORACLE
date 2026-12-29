"""Personal P&L for slips marked Placed. N-correct / To Win only — never 1st place."""

from __future__ import annotations

import hashlib
import json
import math
import threading
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable

_VOID = {"void", "push", "no contest", "no_contest", "dnp"}
_HIT = {"hit", "win", "1", "true"}
_MISS = {"miss", "loss", "0", "false"}


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def fmt_line(x: Any) -> str:
    try:
        if x is None:
            return ""
        xf = float(x)
        if not math.isfinite(xf):
            return str(x)
        if abs(xf - round(xf)) < 1e-9:
            return str(int(round(xf)))
        return f"{xf:.2f}".rstrip("0").rstrip(".")
    except (TypeError, ValueError):
        return str(x or "").strip()


def ticket_fingerprint(legs: Any) -> str:
    parts: list[str] = []
    for leg in legs or []:
        if not isinstance(leg, dict):
            continue
        player = str(leg.get("player") or "").strip().lower()
        if not player:
            continue
        prop = str(leg.get("prop_type") or leg.get("prop") or "").strip().lower()
        line = fmt_line(leg.get("line"))
        direction = str(leg.get("direction") or leg.get("dir") or "").strip().upper()
        if direction == "LOWER":
            direction = "UNDER"
        parts.append(f"{player}|{prop}|{line}|{direction}")
    parts.sort()
    return ";".join(parts)


def _norm(s: Any) -> str:
    return " ".join(str(s or "").strip().lower().split())


def manual_leg_mark(leg: dict[str, Any] | None) -> str:
    """Hand grade for a slip leg that never landed on our board."""
    if not isinstance(leg, dict):
        return ""
    raw = str(leg.get("manual_result") or leg.get("hand_grade") or "").strip().upper()
    if raw in {"HIT", "WIN", "1", "TRUE"}:
        return "HIT"
    if raw in {"MISS", "LOSS", "0", "FALSE"}:
        return "MISS"
    if raw in {"VOID", "PUSH", "DNP"}:
        return "VOID"
    return ""


# NFL grade exports use snake_case (rushing_yards). Account slips use the
# PrizePicks label (Rushing Yards). CFB slips say Rush Yards. One key covers both.
_PROP_ALIASES = {
    "rushing yards": "rush yards",
    "passing yards": "pass yards",
    "rushing attempts": "rush attempts",
    "passing attempts": "pass attempts",
    "passing tds": "pass tds",
    "passing touchdowns": "pass tds",
    "interceptions": "int",
    "ints": "int",
    "2-pt attempted": "two pointers attempted",
    "2 pt attempted": "two pointers attempted",
    "2pt attempted": "two pointers attempted",
    "2-pt made": "two pointers made",
    "2 pt made": "two pointers made",
    "2pt made": "two pointers made",
    "3-pt attempted": "3-pt attempted",
    "3 pt attempted": "3-pt attempted",
    "3pt attempted": "3-pt attempted",
    "3-pt made": "3-pt made",
    "3 pt made": "3-pt made",
    "3pt made": "3-pt made",
}


def _prop_key(s: Any) -> str:
    text = _norm(str(s or "").replace("_", " "))
    return _PROP_ALIASES.get(text, text)


def _dir(s: Any) -> str:
    u = str(s or "").strip().upper()
    if u == "LOWER":
        return "UNDER"
    return u


def _line_key(v: Any) -> str:
    try:
        return f"{float(v):.2f}"
    except (TypeError, ValueError):
        return fmt_line(v) or "0.00"


def product_from_group(group_name: str, ticket: dict[str, Any] | None = None) -> str:
    name = str(group_name or "").lower()
    t = ticket or {}
    if "flex" in name:
        return "Flex"
    if t.get("flex_payout") not in (None, "", 0, 0.0) and "power" not in name:
        if str(t.get("mode") or "").lower().find("flex") >= 0:
            return "Flex"
    return "Power"


def n_correct_table(ticket: dict[str, Any]) -> dict[int, float]:
    """N-correct multipliers only. Ignores 1st-place / sweep_payout."""
    pay = ticket.get("payout") if isinstance(ticket.get("payout"), dict) else {}
    raw = pay.get("n_correct") if isinstance(pay, dict) else None
    if not isinstance(raw, dict):
        raw = ticket.get("n_correct")
    out: dict[int, float] = {}
    if isinstance(raw, dict):
        for k, v in raw.items():
            try:
                n = int(k)
                xf = float(v)
            except (TypeError, ValueError):
                continue
            if n > 0 and math.isfinite(xf) and xf > 0:
                out[n] = xf
    return out


def snapshot_from_ticket(
    ticket: dict[str, Any],
    *,
    group_name: str = "",
    stake: float = 20.0,
) -> dict[str, Any]:
    legs_in = ticket.get("legs") or []
    legs: list[dict[str, Any]] = []
    for leg in legs_in:
        if not isinstance(leg, dict):
            continue
        row = {
            "sport": str(leg.get("sport") or ""),
            "player": str(leg.get("player") or ""),
            "prop_type": str(leg.get("prop_type") or leg.get("prop") or ""),
            "direction": _dir(leg.get("direction") or leg.get("dir")),
            "line": leg.get("line"),
            "pick_type": str(leg.get("pick_type") or ""),
        }
        mark = manual_leg_mark(leg)
        if mark:
            row["manual_result"] = mark
        legs.append(row)
    gname = str(group_name or ticket.get("web_group_name") or ticket.get("group_name") or "")
    table = n_correct_table(ticket)
    display = ticket.get("display_min_x")
    try:
        display_f = float(display) if display is not None else None
    except (TypeError, ValueError):
        display_f = None
    # Keep haircut power_payout/flex_payout for product detection only.
    # Settlement must use N-correct, display_min_x, or the pre-haircut base table —
    # never the goblin-adjusted 0.70 / 0.35 fields as a PrizePicks quote.
    base_power = ticket.get("base_power_payout")
    base_flex = ticket.get("base_flex_payout")
    return {
        "group_name": gname,
        "product": product_from_group(gname, ticket),
        "n_legs": len(legs),
        "n_correct": {str(k): v for k, v in sorted(table.items())},
        "display_min_x": display_f,
        "base_power_payout": base_power,
        "base_flex_payout": base_flex,
        "power_payout": ticket.get("power_payout"),
        "flex_payout": ticket.get("flex_payout"),
        "stake": float(stake),
        "legs": legs,
        "fingerprint": ticket_fingerprint(legs),
    }


_PAYOUT_SKIP = {"first_place", "sweep_payout", "sweep", "1st", "first", "firstplace"}


def parse_n_correct(raw: Any) -> dict[int, float]:
    """N-correct / To Win only. Drops 1st-place and sweep keys."""
    if isinstance(raw, dict) and isinstance(raw.get("n_correct"), dict):
        raw = raw.get("n_correct")
    out: dict[int, float] = {}
    if not isinstance(raw, dict):
        return out
    for k, v in raw.items():
        key = str(k).strip().lower().replace(" ", "_")
        if key in _PAYOUT_SKIP or "first" in key or "sweep" in key or "place" in key:
            continue
        try:
            n = int(k)
            xf = float(v)
        except (TypeError, ValueError):
            continue
        if n > 0 and math.isfinite(xf) and xf > 0:
            out[n] = xf
    return out


def snapshot_from_custom(
    legs: list[dict[str, Any]],
    *,
    product: str = "Power",
    n_correct: Any = None,
    stake: float = 20.0,
    group_name: str = "My slip",
) -> dict[str, Any]:
    prod = "Flex" if "flex" in str(product or "").lower() else "Power"
    table = parse_n_correct(n_correct)
    n_legs = sum(1 for x in legs if isinstance(x, dict) and str(x.get("player") or "").strip())
    ticket = {
        "web_group_name": f"{group_name} {prod}",
        "payout": {"n_correct": {str(k): v for k, v in sorted(table.items())}},
        "legs": legs,
        "display_min_x": table.get(n_legs),
        "flex_payout": table.get(n_legs) if prod == "Flex" else None,
        "power_payout": table.get(n_legs) if prod == "Power" else None,
    }
    snap = snapshot_from_ticket(ticket, group_name=f"{group_name} {prod}", stake=stake)
    snap["product"] = prod
    # Same legs can be both a Power entry and a Flex entry. Keep those fingerprints apart.
    if prod == "Flex":
        base_fp = str(snap.get("fingerprint") or "")
        if base_fp and not base_fp.endswith(";flex"):
            snap["fingerprint"] = base_fp + ";flex"
    try:
        from utils.n_correct_payout import composition_from_legs, goblin_delta_sig

        n_s, n_g, n = composition_from_legs(legs)
        snap["n_s"] = n_s
        snap["n_g"] = n_g
        snap["n_legs"] = n
        snap["goblin_delta_sig"] = goblin_delta_sig(legs)
    except Exception:
        pass
    return snap


def family_from_legs(legs: list[dict[str, Any]]) -> str:
    n_g = 0
    n_s = 0
    for leg in legs or []:
        if not isinstance(leg, dict):
            continue
        pick = str(leg.get("pick_type") or leg.get("pick") or "").strip().lower()
        if "gob" in pick:
            n_g += 1
        else:
            n_s += 1
    if n_g and n_s:
        return "mix"
    if n_g:
        return "goblin"
    return "standard"


def legs_from_fingerprint(fp: str) -> list[dict[str, Any]]:
    legs: list[dict[str, Any]] = []
    for part in str(fp or "").split(";"):
        bits = part.split("|")
        if len(bits) != 4:
            continue
        player, prop, line, direction = bits
        legs.append(
            {
                "player": player,
                "prop_type": prop,
                "line": line,
                "direction": direction,
            }
        )
    return legs


def _tickets_paths(root: Path) -> list[Path]:
    ui = root / "ui_runner"
    return [
        ui / "runtime" / "tickets_latest.json",
        ui / "templates" / "tickets_latest.json",
        ui / "data" / "tickets_latest.json",
        root / "tickets_latest.json",
    ]


def find_ticket(fingerprint: str, *, root: Path | None = None) -> tuple[dict[str, Any], str] | None:
    fp = str(fingerprint or "").strip()
    if not fp:
        return None
    base = root or _repo_root()
    for path in _tickets_paths(base):
        if not path.is_file():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(data, dict):
            continue
        for group in data.get("groups") or []:
            if not isinstance(group, dict):
                continue
            gname = str(group.get("group_name") or "")
            for ticket in group.get("tickets") or []:
                if not isinstance(ticket, dict):
                    continue
                if ticket_fingerprint(ticket.get("legs") or []) == fp:
                    return ticket, gname
    return None


def _graded_paths(root: Path, date: str) -> list[Path]:
    ui = root / "ui_runner"
    name = f"graded_props_{date}.json"
    paths = [
        ui / "templates" / name,
        root / "mobile" / "www" / name,
        ui / "runtime" / name,
    ]
    try:
        from utils.graded_props_store import path_for_date

        found = path_for_date(date, root, ui / "templates")
        if found is not None:
            paths.insert(0, found)
    except Exception:
        pass
    out: list[Path] = []
    seen: set[str] = set()
    for path in paths:
        key = str(path)
        if key in seen:
            continue
        seen.add(key)
        out.append(path)
    return out


def _box_actual_paths(root: Path, date: str) -> list[Path]:
    folders = [
        root / "data" / "box_actuals" / date,
        root / "outputs" / date,
        root / "ui_runner" / "graded_slate" / date,
    ]
    found: list[Path] = []
    for folder in folders:
        if not folder.is_dir():
            continue
        found.extend(sorted(folder.glob(f"actuals_*_{date}.csv")))
        found.extend(sorted(folder.glob(f"actuals_*_{date}.csv.gz")))
    return found


def _actuals_stem(path: Path) -> str:
    name = path.name
    if name.endswith(".csv.gz"):
        return name[: -len(".csv.gz")]
    if name.endswith(".csv"):
        return name[: -len(".csv")]
    return path.stem


def _sport_from_actuals_name(path: Path, date: str) -> str:
    stem = _actuals_stem(path)
    prefix = "actuals_"
    suffix = f"_{date}"
    if stem.startswith(prefix) and stem.endswith(suffix):
        return stem[len(prefix) : -len(suffix)].replace("_", "").upper()
    return ""


def _paths_sig(paths: list[Path]) -> tuple:
    """Changes when any file in the list is added, removed, or rewritten."""
    out = []
    for path in paths:
        try:
            st = path.stat()
        except OSError:
            continue
        out.append((str(path), st.st_mtime_ns, st.st_size))
    return tuple(out)


def _merge_box_actuals(
    book: GradeBook, root: Path, date: str, paths: list[Path] | None = None
) -> None:
    """Off-board manual legs still have a box score even when graded_props skipped them."""
    import csv
    import gzip

    paths = list(paths) if paths is not None else _box_actual_paths(root, date)
    # Full-game files first so a quarter/half actual cannot become the default.
    paths.sort(key=lambda p: (_is_period_sport(_sport_from_actuals_name(p, date)), str(p)))
    for path in paths:
        sport = _norm(_sport_from_actuals_name(path, date))
        try:
            opener = gzip.open if path.name.endswith(".gz") else open
            with opener(path, "rt", encoding="utf-8", newline="") as fh:
                rows = list(csv.DictReader(fh))
        except OSError:
            continue
        for row in rows:
            player = _norm(row.get("player"))
            prop = _norm(row.get("prop_type") or row.get("prop"))
            if not player or not prop or "+" in player:
                continue
            try:
                actual = float(row.get("actual"))
            except (TypeError, ValueError):
                continue
            if not math.isfinite(actual):
                continue
            prop_key = _prop_key(prop)
            for prop_name in {prop, prop_key}:
                if sport:
                    book.actuals[(player, prop_name, sport)] = actual
                if not _is_period_sport(sport):
                    book.actuals.setdefault((player, prop_name, ""), actual)


def _is_period_sport(sport: str) -> bool:
    s = _norm(sport).replace("-", "").replace(" ", "")
    return any(s.endswith(suf) for suf in ("1h", "1q", "1p", "2h", "2q", "3q", "4q"))


class GradeBook(dict):
    """Sport-aware HIT/MISS map plus raw actuals for off-board ticket lines."""

    def __init__(self) -> None:
        super().__init__()
        self.actuals: dict[tuple[str, str, str], float] = {}
        self.voids: set[tuple[str, str, str]] = set()
        # Which box-actual files are already merged in (see load_grades).
        self.box_sig: tuple | None = None


@lru_cache(maxsize=16)
def _load_grade_index(path_str: str, mtime: float) -> GradeBook:
    _ = mtime
    path = Path(path_str)
    out = GradeBook()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return out
    rows = data.get("props") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return out
    for row in rows:
        if not isinstance(row, dict):
            continue
        player = _norm(row.get("player"))
        prop = _norm(row.get("prop") or row.get("prop_type"))
        prop_key = _prop_key(prop)
        line = _line_key(row.get("line"))
        direction = _dir(row.get("direction") or row.get("over_under"))
        sport = _norm(row.get("sport") or row.get("league") or "")
        key4 = (player, prop, line, direction)
        grade = _row_grade(row)
        try:
            act = float(row.get("actual_value"))
        except (TypeError, ValueError):
            act = float("nan")
        if math.isfinite(act):
            for prop_name in {prop, prop_key}:
                if sport:
                    out.actuals[(player, prop_name, sport)] = act
                # Full-game actual is the default when a leg omits sport.
                if not _is_period_sport(sport):
                    out.actuals.setdefault((player, prop_name, ""), act)
        if grade == "VOID":
            note = str(row.get("void_reason") or "").strip().lower()
            if note in {"dnp", "no contest", "no_contest", "no_game", "no game"} or "roster" in note or "dnp" in note or "no_game" in note or "no game" in note:
                for prop_name in {prop, prop_key}:
                    out.voids.add((player, prop_name, sport))
                    if not _is_period_sport(sport):
                        out.voids.add((player, prop_name, ""))
        if not grade:
            continue
        for prop_name in {prop, prop_key}:
            keyed = (player, prop_name, line, direction)
            if sport:
                out[(player, prop_name, line, direction, sport)] = grade
            if _is_period_sport(sport):
                # Never let NBA1H/1Q overwrite a full-game HIT/MISS on the bare key.
                out.setdefault(keyed, grade)
            else:
                out[keyed] = grade
    return out


def _row_grade(row: dict[str, Any]) -> str:
    raw = str(row.get("result") or row.get("grade") or "").strip().lower()
    if raw in _VOID:
        return "VOID"
    if raw in _HIT:
        return "HIT"
    if raw in _MISS:
        return "MISS"
    note = str(row.get("void_reason") or "").strip()
    if note and not str(row.get("actual_value") or "").strip():
        return "VOID"
    actual = row.get("actual_value")
    line = row.get("line")
    direction = _dir(row.get("direction") or row.get("over_under"))
    try:
        act_f = float(actual)
        line_f = float(line)
    except (TypeError, ValueError):
        return ""
    if not math.isfinite(act_f) or not math.isfinite(line_f):
        return ""
    if abs(act_f - line_f) < 1e-9:
        return "VOID"
    if direction == "OVER":
        return "HIT" if act_f > line_f else "MISS"
    if direction == "UNDER":
        return "HIT" if act_f < line_f else "MISS"
    return ""


def load_grades(date: str, *, root: Path | None = None) -> GradeBook:
    day = str(date or "").strip()[:10]
    if not day:
        return GradeBook()
    base = root or _repo_root()
    book: GradeBook | None = None
    for path in _graded_paths(base, day):
        if not path.is_file():
            continue
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        idx = _load_grade_index(str(path.resolve()), mtime)
        if idx:
            book = idx
            break
    # Reading every box file again cost about half a second per call. Skip it
    # while the same files are already merged into this book.
    box_paths = _box_actual_paths(base, day)
    sig = (str(base), _paths_sig(box_paths))
    if book is None:
        key = (str(base), day)
        with _BOX_BOOKS_LOCK:
            cached = _BOX_BOOKS.get(key)
        if cached is not None and cached.box_sig == sig:
            return cached
        book = GradeBook()
        _merge_box_actuals(book, base, day, box_paths)
        book.box_sig = sig
        with _BOX_BOOKS_LOCK:
            _BOX_BOOKS[key] = book
            while len(_BOX_BOOKS) > _BOX_BOOKS_MAX:
                _BOX_BOOKS.pop(next(iter(_BOX_BOOKS)))
        return book
    if book.box_sig != sig:
        _merge_box_actuals(book, base, day, box_paths)
        book.box_sig = sig
    return book


# Dates with box actuals and no graded_props file (newest entries kept).
_BOX_BOOKS: dict[tuple[str, str], GradeBook] = {}
_BOX_BOOKS_MAX = 8
_BOX_BOOKS_LOCK = threading.Lock()


class GradeCache:
    """Load each slate date's grades once while settling many slips.

    Keeps only the last few dates so a long history does not hold every
    date's grades in memory. Settle newest date first so the D-1 fallback
    reuses the next date.
    """

    def __init__(self, *, root: Path | None = None, keep: int = 3) -> None:
        self.root = root
        self.keep = max(1, int(keep))
        self._books: dict[str, GradeBook] = {}

    def __call__(self, date: str) -> GradeBook:
        day = str(date or "").strip()[:10]
        book = self._books.pop(day, None)
        if book is None:
            book = load_grades(day, root=self.root)
        self._books[day] = book
        while len(self._books) > self.keep:
            self._books.pop(next(iter(self._books)))
        return book


def _grade_from_actual(actual: float, line: Any, direction: str) -> str:
    try:
        line_f = float(line)
    except (TypeError, ValueError):
        return ""
    if not math.isfinite(actual) or not math.isfinite(line_f):
        return ""
    if abs(actual - line_f) < 1e-9:
        return "VOID"
    if direction == "OVER":
        return "HIT" if actual > line_f else "MISS"
    if direction == "UNDER":
        return "HIT" if actual < line_f else "MISS"
    return ""


def _player_aliases(
    player: str,
    grades: dict,
    prop_names: tuple[str, ...] = (),
    sport: str = "",
) -> list[str]:
    """PrizePicks often stores J. Holiday for Jrue Holiday. Use it only when unique."""
    names = [player]
    parts = player.replace(".", " ").split()
    if not (len(parts) >= 2 and len(parts[0]) == 1):
        # Only an initialed name (J. Holiday) needs the name pool scan below.
        return names
    actuals = getattr(grades, "actuals", None)
    pool: set[str] = set()
    sport_n = _norm(sport)

    def _sport_ok(key_sport: str) -> bool:
        if not sport_n:
            return True
        return _norm(key_sport) == sport_n

    if isinstance(grades, dict):
        for key in grades:
            if not isinstance(key, tuple) or not key:
                continue
            if len(key) >= 5 and not _sport_ok(str(key[4])):
                continue
            pool.add(str(key[0]))
    if isinstance(actuals, dict):
        for key in actuals:
            if not isinstance(key, tuple) or not key:
                continue
            if len(key) > 2 and not _sport_ok(str(key[2])):
                continue
            pool.add(str(key[0]))
    initial, last = parts[0], parts[-1]
    hits = [
        name
        for name in pool
        if name.endswith(" " + last) and name[:1] == initial and name != player
    ]
    if prop_names and isinstance(actuals, dict):
        hits = [
            name
            for name in hits
            if any(
                (name, prop_name, key_sport) in actuals
                for prop_name in prop_names
                for key_sport in ((sport_n,) if sport_n else {key[2] for key in actuals if isinstance(key, tuple) and len(key) > 2})
            )
        ]
    hits = sorted(set(hits))
    if len(hits) == 1:
        names.append(hits[0])
    return names


def _lookup_leg_grade(leg: dict[str, Any], grades: dict) -> str:
    prop = _norm(leg.get("prop_type") or leg.get("prop"))
    prop_key = _prop_key(prop)
    line = _line_key(leg.get("line"))
    direction = _dir(leg.get("direction") or leg.get("dir"))
    sport = _norm(leg.get("sport"))
    for player in _player_aliases(_norm(leg.get("player")), grades, (prop, prop_key), sport):
        hit = _lookup_player_grade(player, prop, prop_key, line, direction, sport, grades)
        if hit:
            return hit
    return ""


def _lookup_player_grade(
    player: str,
    prop: str,
    prop_key: str,
    line: str,
    direction: str,
    sport: str,
    grades: dict,
) -> str:
    for prop_name in (prop, prop_key):
        if sport:
            hit = grades.get((player, prop_name, line, direction, sport))
            if hit:
                return str(hit)
        hit = grades.get((player, prop_name, line, direction))
        if hit:
            return str(hit)
    # Ticket line may be missing from graded_props while the same player/prop/sport
    # has an actual (e.g. NBA1H PRA 9.5 ticket vs graded 10.5 row with actual=4).
    actuals = getattr(grades, "actuals", None)
    if isinstance(actuals, dict):
        for prop_name in (prop, prop_key):
            act = actuals.get((player, prop_name, sport)) if sport else None
            if act is None:
                act = actuals.get((player, prop_name, ""))
            if act is not None:
                return _grade_from_actual(float(act), line, direction)
    # A DNP / no-game void on another line of the same player+prop still voids
    # an off-board manual line. Blank actuals cannot score that line.
    voids = getattr(grades, "voids", None)
    if isinstance(voids, set):
        for prop_name in (prop, prop_key):
            if sport and (player, prop_name, sport) in voids:
                return "VOID"
            if (player, prop_name, "") in voids:
                return "VOID"
    return ""


def _mult_from_table(table: dict[int, float], n: int, fallback: float | None) -> float:
    if n in table:
        return float(table[n])
    if fallback is not None and math.isfinite(fallback) and fallback > 0:
        return float(fallback)
    return 0.0


def _positive_x(raw: Any) -> float | None:
    try:
        xf = float(raw) if raw is not None else None
    except (TypeError, ValueError):
        return None
    if xf is None or not math.isfinite(xf) or xf <= 0:
        return None
    return xf


def _legs_are_all_standard(snap: dict[str, Any]) -> bool:
    legs = snap.get("legs") if isinstance(snap.get("legs"), list) else []
    found = False
    for leg in legs:
        if not isinstance(leg, dict):
            continue
        player = str(leg.get("player") or "").strip()
        if not player:
            continue
        found = True
        pt = str(leg.get("pick_type") or "").strip().lower()
        if pt in ("goblin", "demon") or "goblin" in pt or "demon" in pt:
            return False
        if pt and pt not in ("standard", "std", ""):
            # Unknown non-standard face — do not invent a Standard table payout.
            return False
    return found


def _settlement_fallback_x(snap: dict[str, Any], product: str) -> float | None:
    """Board quote for settlement when n_correct is missing.

    Prefer display_min_x (verified / stored quote). The all-Standard Power/Flex
    table (base_power_payout / base_flex_payout) is only safe when every leg is
    Standard. Goblin/Demon slips without an N-correct quote stay pending —
    never use calc_adjusted_payout haircut fields (power_payout / flex_payout).
    """
    x = _positive_x(snap.get("display_min_x"))
    if x is not None:
        return x
    if not _legs_are_all_standard(snap):
        return None
    if str(product).lower() == "flex":
        return _positive_x(snap.get("base_flex_payout"))
    return _positive_x(snap.get("base_power_payout"))


def _has_payout_ladder(snap: dict[str, Any]) -> bool:
    raw = snap.get("n_correct")
    if isinstance(raw, dict) and raw:
        return True
    product = str(snap.get("product") or product_from_group(str(snap.get("group_name") or "")))
    return _settlement_fallback_x(snap, product) is not None


def payout_text(table: dict[int, float], product: str, n_legs: int) -> str:
    """Human N-correct / To Win quote. Empty if we never stored a ladder."""
    if not table:
        return ""
    if str(product).lower() == "flex":
        parts = [f"{k} correct {table[k]:g}x" for k in sorted(table, reverse=True)]
        return " / ".join(parts)
    n = n_legs if n_legs in table else max(table)
    return f"{n} correct {table[n]:g}x"


def _leg_caption(leg: dict[str, Any]) -> str:
    player = str(leg.get("player") or "").strip()
    direction = _dir(leg.get("direction") or leg.get("dir"))
    line = fmt_line(leg.get("line"))
    prop = str(leg.get("prop_type") or leg.get("prop") or "").strip()
    bits = [b for b in (player, direction, line, prop) if b]
    return " ".join(bits)


def _realized_settlement(
    snap: dict[str, Any],
    stake_f: float,
    product: str,
    marks: list[str],
    base: dict[str, Any],
) -> dict[str, Any] | None:
    """Use a stored PrizePicks return when the slip was logged from settled history."""
    kind = str(snap.get("realized_result") or "").strip().lower()
    if kind not in {"won", "lost", "refunded", "cashed_out"}:
        return None
    try:
        returned = float(snap.get("realized_returned"))
    except (TypeError, ValueError):
        return None
    if not math.isfinite(returned) or returned < 0:
        return None
    hits = sum(1 for g in marks if g == "HIT")
    misses = sum(1 for g in marks if g == "MISS")
    voids = sum(1 for g in marks if g == "VOID")
    if kind == "refunded":
        return {
            **base,
            "status": "void",
            "result": "REFUND",
            "multiplier": 1.0,
            "returned": round(stake_f, 2),
            "net": 0.0,
            "hits": hits,
            "misses": misses,
            "voids": voids,
        }
    returned = round(returned, 2)
    net = round(returned - stake_f, 2)
    mult = round(returned / stake_f, 4) if stake_f else 0.0
    if kind == "won":
        result = "CASH" if product == "Flex" and misses else "WIN"
        status = "win" if net > 0 else ("even" if net == 0 else "loss")
    elif net < 0:
        result = "LOSS"
        status = "loss"
    elif net > 0:
        result = "WIN"
        status = "win"
    else:
        result = "LOSS" if kind == "lost" else "WIN"
        status = "even"
    return {
        **base,
        "status": status,
        "result": result,
        "multiplier": mult,
        "returned": returned,
        "net": net,
        "hits": hits,
        "misses": misses,
        "voids": voids,
    }


# Bump when settle_snapshot's rules change so stored settlements are rebuilt.
SETTLE_VERSION = "1"


def settle_sig(snapshot: dict[str, Any] | None, stake: Any) -> str:
    """Identity of a slip for the stored-settlement check (legs, payout, stake)."""
    raw = json.dumps(
        {"v": SETTLE_VERSION, "snap": snapshot or {}, "stake": stake},
        sort_keys=True,
        default=str,
    )
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()


def settle_snapshot(
    snapshot: dict[str, Any] | None,
    *,
    fingerprint: str,
    slate_date: str,
    stake: float | None,
    grades: dict[tuple[str, str, str, str], str] | None = None,
    root: Path | None = None,
    loader: Callable[[str], dict] | None = None,
) -> dict[str, Any]:
    """Grade one placed slip.

    ``loader`` returns the grades for a date (a :class:`GradeCache` when many
    slips settle in one request). Without it each call reads the date itself.
    """
    try:
        stake_f = float(stake if stake is not None else (snapshot or {}).get("stake") or 20)
    except (TypeError, ValueError):
        stake_f = 20.0
    if not math.isfinite(stake_f) or stake_f < 0:
        stake_f = 20.0
    snap = dict(snapshot or {})
    if not _has_payout_ladder(snap):
        found = find_ticket(fingerprint, root=root)
        if found:
            ticket, gname = found
            snap = snapshot_from_ticket(ticket, group_name=gname, stake=stake_f)
    legs = snap.get("legs") if isinstance(snap.get("legs"), list) else None
    if not legs:
        legs = legs_from_fingerprint(fingerprint)
    product = str(snap.get("product") or product_from_group(str(snap.get("group_name") or "")))
    table: dict[int, float] = {}
    raw_table = snap.get("n_correct")
    if isinstance(raw_table, dict):
        for k, v in raw_table.items():
            try:
                table[int(k)] = float(v)
            except (TypeError, ValueError):
                continue
    fallback = _settlement_fallback_x(snap, product)

    def _grades_for(day: str) -> dict:
        if loader is not None:
            return loader(day)
        return load_grades(day, root=root)

    # A slip whose legs are all hand-graded never needs the grade files.
    needs_grades = any(isinstance(leg, dict) and not manual_leg_mark(leg) for leg in legs)
    if grades is not None:
        grade_map = grades
    elif needs_grades:
        grade_map = _grades_for(slate_date)
    else:
        grade_map = GradeBook()

    def _mark_legs(gmap: dict[tuple[str, str, str, str], str]) -> tuple[list[str], bool]:
        out: list[str] = []
        pend = False
        for leg in legs:
            if not isinstance(leg, dict):
                continue
            g = manual_leg_mark(leg) or _lookup_leg_grade(leg, gmap)
            if not g:
                pend = True
                out.append("PENDING")
            else:
                out.append(g)
        return out, pend

    marks, pending = _mark_legs(grade_map)
    # Manual slips often keep "today" as slate_date after midnight while legs are
    # still yesterday's board. If this date has no grades for those legs, try D-1.
    # D-1 must grade every leg. A player who also played the night before would
    # otherwise mark tonight's leg HIT or MISS from yesterday's box score.
    if grades is None and pending and marks and all(m == "PENDING" for m in marks):
        try:
            from datetime import date as _date
            from datetime import timedelta

            d0 = _date.fromisoformat(str(slate_date)[:10])
            alt = (d0 - timedelta(days=1)).isoformat()
            alt_map = _grades_for(alt)
            if alt_map:
                alt_marks, alt_pending = _mark_legs(alt_map)
                if alt_marks and not alt_pending:
                    marks, pending = alt_marks, alt_pending
                    grade_map = alt_map
        except Exception:
            pass

    group = str(snap.get("group_name") or "")
    captions = [
        _leg_caption(leg)
        for leg in legs
        if isinstance(leg, dict) and str(leg.get("player") or "").strip()
    ]
    label = group or "Placed slip"
    if captions:
        label = f"{label} — {'; '.join(captions[:3])}"
        if len(captions) > 3:
            label += f" +{len(captions) - 3}"

    n_legs_n = len(marks) or int(snap.get("n_legs") or 0) or len(captions)
    quoted = None
    if n_legs_n in table:
        quoted = float(table[n_legs_n])
    elif fallback is not None and math.isfinite(fallback) and fallback > 0:
        quoted = float(fallback)
    picks = []
    for leg in legs:
        if not isinstance(leg, dict) or not str(leg.get("player") or "").strip():
            continue
        pick = {
            "sport": str(leg.get("sport") or ""),
            "player": str(leg.get("player") or "").strip(),
            "prop_type": str(leg.get("prop_type") or leg.get("prop") or "").strip(),
            "direction": _dir(leg.get("direction") or leg.get("dir")),
            "line": leg.get("line"),
            "pick_type": str(leg.get("pick_type") or ""),
        }
        mark = manual_leg_mark(leg)
        if mark:
            pick["manual_result"] = mark
        picks.append(pick)
    base = {
        "slate_date": slate_date,
        "fingerprint": fingerprint,
        "group_name": group,
        "label": label,
        "product": product,
        "stake": round(stake_f, 2),
        "n_legs": n_legs_n,
        "legs": marks,
        "picks": picks,
        "n_correct": {str(k): v for k, v in sorted(table.items())},
        "payout_text": payout_text(table, product, n_legs_n),
        "quoted_x": quoted,
    }
    if not marks:
        return {**base, "status": "pending", "result": "PENDING", "multiplier": None, "returned": None, "net": None}
    if pending:
        return {**base, "status": "pending", "result": "PENDING", "multiplier": None, "returned": None, "net": None}
    if not table and not (fallback is not None and math.isfinite(fallback) and fallback > 0):
        return {**base, "status": "pending", "result": "PENDING", "multiplier": None, "returned": None, "net": None}

    realized = _realized_settlement(snap, stake_f, product, marks, base)
    if realized is not None:
        return realized

    hits = sum(1 for g in marks if g == "HIT")
    misses = sum(1 for g in marks if g == "MISS")
    voids = sum(1 for g in marks if g == "VOID")
    playable = hits + misses
    if playable == 0:
        return {
            **base,
            "status": "void",
            "result": "REFUND",
            "multiplier": 1.0,
            "returned": round(stake_f, 2),
            "net": 0.0,
        }
    if playable == 1 and voids:
        return {
            **base,
            "status": "void",
            "result": "REFUND",
            "multiplier": 1.0,
            "returned": round(stake_f, 2),
            "net": 0.0,
        }

    if product == "Flex":
        mult = float(table.get(hits) or 0.0)
        if misses == 0 and playable == len(marks) and mult <= 0 and fallback:
            mult = float(fallback)
        if misses == 0:
            result = "WIN" if mult > 0 else "LOSS"
        else:
            result = "CASH" if mult > 0 else "LOSS"
    else:
        if misses:
            mult = 0.0
            result = "LOSS"
        else:
            mult = _mult_from_table(table, playable, fallback)
            result = "WIN" if mult > 0 else "LOSS"

    returned = round(stake_f * mult, 2)
    net = round(returned - stake_f, 2)
    status = "win" if net > 0 else ("loss" if net < 0 else "even")
    if result == "LOSS":
        status = "loss"
    elif result in ("WIN", "CASH") and net >= 0:
        status = "win" if net > 0 else "even"
    return {
        **base,
        "status": status,
        "result": result,
        "multiplier": round(mult, 4) if mult else 0.0,
        "returned": returned,
        "net": net,
        "hits": hits,
        "misses": misses,
        "voids": voids,
    }


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    pending = [r for r in rows if r.get("status") == "pending"]
    risk = [r for r in rows if r.get("status") in ("win", "loss", "even")]
    voids = [r for r in rows if r.get("status") == "void"]
    at_risk = sum(float(r.get("stake") or 0) for r in risk)
    pending_stake = sum(float(r.get("stake") or 0) for r in pending)
    returned = sum(float(r.get("returned") or 0) for r in risk)
    net = sum(float(r.get("net") or 0) for r in risk)
    wins = sum(1 for r in risk if r.get("result") == "WIN")
    cash = sum(1 for r in risk if r.get("result") == "CASH")
    losses = sum(1 for r in risk if r.get("result") == "LOSS")
    roi = (net / at_risk * 100.0) if at_risk > 0 else None
    return {
        "placed": len(rows),
        "pending": len(pending),
        "decided": len(risk),
        "wins": wins,
        "cash": cash,
        "losses": losses,
        "refunds": len(voids),
        "staked": round(at_risk + pending_stake, 2),
        "staked_pending": round(pending_stake, 2),
        "returned": round(returned, 2),
        "net": round(net, 2),
        "roi_pct": round(roi, 1) if roi is not None else None,
        "rows": rows,
    }
