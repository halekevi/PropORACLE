"""Shared FanDuel / DraftKings / Underdog ladder schema + history helpers.

Reference tape only — never feed into ticket EV / Goblin-100 gates.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Optional

import pandas as pd

LADDER_COLUMNS = [
    "fetched_at",
    "slate_date",
    "book",
    "sport",
    "player",
    "prop",
    "line",
    "side",
    "american_odds",
    "payout_multiplier",
    "kind",
    "source_event_id",
    "event_start",
]

PP_SAME_LINE_COLUMNS = [
    "fetched_at",
    "slate_date",
    "book",
    "sport",
    "player",
    "prop",
    "line",
    "pp_pick",
    "book_kind",
    "american_odds",
    "payout_multiplier",
    "book_implied_p",
    "pp_need_p",
    "ud_need_p",
    "book_below_pp_need",
    "book_under_american_odds",
    "book_fair_over_p",
]

FAIR_TWO_SIDED_COLUMNS = [
    "fetched_at",
    "slate_date",
    "book",
    "sport",
    "player",
    "prop",
    "line",
    "kind",
    "over_american_odds",
    "under_american_odds",
    "over_implied_p",
    "under_implied_p",
    "overround",
    "fair_over_p",
    "fair_under_p",
    "fair_over_p_power",
    "fair_under_p_power",
    "event_start",
]

PP_NEED = {
    "Standard": (1.0 / 6.0) ** (1.0 / 3.0),
    "Goblin": (1.0 / 1.65) ** (1.0 / 3.0),
}
UD_BASE = 6.0 ** (1.0 / 3.0)

HISTORY_DIR_NAME = "book_line_history"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def american_to_prob(a) -> float:
    try:
        t = str(a).replace("\u2212", "-").replace("+", "").strip()
        if not t or t.lower() in {"nan", "none"}:
            return float("nan")
        v = float(t)
    except (TypeError, ValueError):
        return float("nan")
    if v < 0:
        return -v / (-v + 100.0)
    return 100.0 / (v + 100.0)


def no_vig_over_prob(over_odds, under_odds) -> float:
    """Multiplicative de-vig of one Over/Under pair; NaN unless both sides price."""
    po = american_to_prob(over_odds)
    pu = american_to_prob(under_odds)
    if pd.isna(po) or pd.isna(pu) or po + pu <= 0:
        return float("nan")
    return po / (po + pu)


def power_devig(p_over: float, p_under: float) -> float:
    """Fair Over prob from the Power method: find k with p_over**k + p_under**k = 1."""
    try:
        po, pu = float(p_over), float(p_under)
    except (TypeError, ValueError):
        return float("nan")
    if not (0 < po < 1 and 0 < pu < 1):
        return float("nan")
    total = po + pu
    if abs(total - 1.0) < 1e-12:
        return po
    lo, hi = (1.0, 50.0) if total > 1 else (1e-6, 1.0)
    for _ in range(100):
        k = (lo + hi) / 2.0
        s = po**k + pu**k
        if s > 1.0:
            lo = k
        else:
            hi = k
    return po ** ((lo + hi) / 2.0)


def two_sided_pairs(ladder: pd.DataFrame) -> pd.DataFrame:
    """Pair OVER/UNDER rungs at the same book/player/prop/line/kind into no-vig rows."""
    if ladder is None or ladder.empty or "side" not in ladder.columns:
        return pd.DataFrame(columns=FAIR_TWO_SIDED_COLUMNS)
    df = ladder.copy()
    df["side"] = df["side"].astype(str).str.upper()
    df["line"] = pd.to_numeric(df["line"], errors="coerce")
    keys = ["book", "sport", "player", "prop", "line", "kind"]
    for c in keys + ["fetched_at", "slate_date", "american_odds", "event_start"]:
        if c not in df.columns:
            df[c] = ""
    ov = df[df["side"].eq("OVER")].drop_duplicates(keys, keep="last")
    un = df[df["side"].eq("UNDER")].drop_duplicates(keys, keep="last")
    if ov.empty or un.empty:
        return pd.DataFrame(columns=FAIR_TWO_SIDED_COLUMNS)
    m = ov.merge(
        un[keys + ["american_odds"]].rename(columns={"american_odds": "under_american_odds"}),
        on=keys,
    )
    if m.empty:
        return pd.DataFrame(columns=FAIR_TWO_SIDED_COLUMNS)
    m = m.rename(columns={"american_odds": "over_american_odds"})
    m["over_implied_p"] = m["over_american_odds"].map(american_to_prob)
    m["under_implied_p"] = m["under_american_odds"].map(american_to_prob)
    m = m.dropna(subset=["over_implied_p", "under_implied_p"])
    tot = m["over_implied_p"] + m["under_implied_p"]
    m = m[tot > 0]
    m["overround"] = tot.loc[m.index] - 1.0
    m["fair_over_p"] = m["over_implied_p"] / tot.loc[m.index]
    m["fair_under_p"] = 1.0 - m["fair_over_p"]
    m["fair_over_p_power"] = [power_devig(o, u) for o, u in zip(m["over_implied_p"], m["under_implied_p"])]
    m["fair_under_p_power"] = 1.0 - m["fair_over_p_power"]
    return m[FAIR_TWO_SIDED_COLUMNS].reset_index(drop=True)


def ud_need_from_mult(mult) -> float:
    try:
        m = float(mult)
    except (TypeError, ValueError):
        return float("nan")
    if m <= 0:
        return float("nan")
    return 1.0 / (UD_BASE * m)


def empty_ladder() -> pd.DataFrame:
    return pd.DataFrame(columns=LADDER_COLUMNS)


def normalize_ladder(df: pd.DataFrame, *, book: str, slate_date: str, fetched_at: str = "") -> pd.DataFrame:
    """Coerce a book CSV into the shared ladder schema."""
    if df is None or df.empty:
        out = empty_ladder()
        return out
    raw = df.copy()
    rename = {
        "prop_type": "prop",
        "odds": "american_odds",
        "fd_american_odds": "american_odds",
        "dk_american_odds": "american_odds",
        "board_sport": "sport",
        "ud_sport_id": "sport",
        "fd_event_id": "source_event_id",
        "dk_event_id": "source_event_id",
        "pp_game_id": "source_event_id",
        "mult": "payout_multiplier",
        "start_time": "event_start",
    }
    raw = raw.rename(columns={k: v for k, v in rename.items() if k in raw.columns and v not in raw.columns})
    if "side" not in raw.columns:
        raw["side"] = "OVER"
    if "kind" not in raw.columns:
        raw["kind"] = "main"
    if "payout_multiplier" not in raw.columns:
        raw["payout_multiplier"] = pd.NA
    if "american_odds" not in raw.columns:
        raw["american_odds"] = pd.NA
    if "source_event_id" not in raw.columns:
        raw["source_event_id"] = ""
    raw["book"] = book
    raw["slate_date"] = slate_date
    raw["fetched_at"] = fetched_at or utc_now_iso()
    raw["line"] = pd.to_numeric(raw.get("line"), errors="coerce")
    raw["side"] = raw["side"].fillna("OVER").astype(str).str.upper()
    raw["kind"] = raw["kind"].fillna("main").astype(str).str.lower()
    raw["sport"] = raw["sport"].astype(str).str.upper()
    # Keep odds as cleaned strings so "+127" / unicode minus survive parquet.
    raw["american_odds"] = (
        raw["american_odds"]
        .map(lambda x: "" if x is None or (isinstance(x, float) and pd.isna(x)) else str(x).replace("\u2212", "-").strip())
    )
    raw["payout_multiplier"] = pd.to_numeric(raw["payout_multiplier"], errors="coerce")
    for c in LADDER_COLUMNS:
        if c not in raw.columns:
            raw[c] = pd.NA
    raw["event_start"] = raw["event_start"].map(lambda x: "" if x is None or pd.isna(x) else str(x).strip())
    out = raw[LADDER_COLUMNS].dropna(subset=["line", "player", "prop"])
    return out.reset_index(drop=True)


def history_dir(repo_root: Path) -> Path:
    d = Path(repo_root) / "data" / HISTORY_DIR_NAME
    d.mkdir(parents=True, exist_ok=True)
    return d


def _month_path(repo_root: Path, prefix: str, slate_date: str) -> Path:
    ym = str(slate_date)[:7]
    return history_dir(repo_root) / f"{prefix}_{ym}.parquet"


def append_history(repo_root: Path, prefix: str, slate_date: str, df: pd.DataFrame) -> Path:
    """Append rows to monthly parquet; hour-level dedupe on identity cols."""
    path = _month_path(repo_root, prefix, slate_date)
    if df is None or df.empty:
        return path
    new = df.copy()
    if "fetched_at" in new.columns:
        new["_hour"] = pd.to_datetime(new["fetched_at"], utc=True, errors="coerce").dt.floor("h")
    else:
        new["_hour"] = pd.NaT
    key_cols = [c for c in ("book", "sport", "player", "prop", "line", "side", "kind", "_hour") if c in new.columns]
    if path.exists():
        old = pd.read_parquet(path)
        if "_hour" not in old.columns and "fetched_at" in old.columns:
            old["_hour"] = pd.to_datetime(old["fetched_at"], utc=True, errors="coerce").dt.floor("h")
        merged = pd.concat([old, new], ignore_index=True)
    else:
        merged = new
    if key_cols:
        merged = merged.drop_duplicates(subset=key_cols, keep="last")
    merged = merged.drop(columns=["_hour"], errors="ignore")
    for c in ("american_odds", "event_start", "over_american_odds", "under_american_odds"):
        if c in merged.columns:
            merged[c] = merged[c].astype(str).replace({"nan": "", "None": "", "<NA>": ""})
    if "payout_multiplier" in merged.columns:
        merged["payout_multiplier"] = pd.to_numeric(merged["payout_multiplier"], errors="coerce")
    if "book_implied_p" in merged.columns:
        merged["book_implied_p"] = pd.to_numeric(merged["book_implied_p"], errors="coerce")
    if "line" in merged.columns:
        merged["line"] = pd.to_numeric(merged["line"], errors="coerce")
    merged.to_parquet(path, index=False)
    return path


def load_history(repo_root: Path, prefix: str = "rungs", months: Optional[Iterable[str]] = None) -> pd.DataFrame:
    d = history_dir(repo_root)
    files = sorted(d.glob(f"{prefix}_*.parquet"))
    if months:
        want = {str(m)[:7] for m in months}
        files = [f for f in files if f.stem.split("_")[-1] in want]
    if not files:
        return pd.DataFrame()
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def dk_frame_to_ladder(dk: pd.DataFrame) -> pd.DataFrame:
    """DraftKings step1-shaped CSV → ladder rows (Over / Under mains + N+ alts)."""
    if dk is None or dk.empty:
        return pd.DataFrame(columns=["sport", "player", "prop", "line", "american_odds", "kind", "source_event_id", "side"])
    raw = dk.copy()
    if "player" in raw.columns:
        raw = raw[raw["player"].astype(str).str.len() >= 5]
    if "dk_subcategory" in raw.columns:
        raw = raw[
            ~raw["dk_subcategory"].astype(str).str.contains(
                r"1Q|1H|Combined|Either|Each|Drive|H2H|Longest", case=False, na=False
            )
        ]
    lab = raw.get("dk_selection_label", pd.Series(dtype=str)).astype(str)
    is_over = lab.str.lower().eq("over")
    is_under = lab.str.lower().eq("under")
    is_plus = lab.str.match(r"^\d+\+$")
    raw = raw[is_over | is_under | is_plus].copy()
    if raw.empty:
        return pd.DataFrame(columns=["sport", "player", "prop", "line", "american_odds", "kind", "source_event_id", "side"])
    raw["kind"] = ["alt" if p else "main" for p in is_plus.loc[raw.index]]
    raw["side"] = ["UNDER" if u else "OVER" for u in is_under.loc[raw.index]]
    sport = raw["board_sport"] if "board_sport" in raw.columns else raw.get("sport", "NFL")
    prop = raw["prop_type"] if "prop_type" in raw.columns else raw.get("prop", "")
    odds = raw["dk_american_odds"] if "dk_american_odds" in raw.columns else raw.get("american_odds", pd.NA)
    eid = raw["dk_event_id"] if "dk_event_id" in raw.columns else ""
    start = raw["start_time"] if "start_time" in raw.columns else ""
    return pd.DataFrame(
        {
            "sport": sport,
            "player": raw["player"],
            "prop": prop,
            "line": raw["line"],
            "american_odds": odds,
            "kind": raw["kind"],
            "source_event_id": eid,
            "side": raw["side"],
            "payout_multiplier": pd.NA,
            "event_start": start,
        }
    )
