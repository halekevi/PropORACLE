"""Shared card-window L5/L10 helpers for player-game logs (WO all-sports)."""
from __future__ import annotations

import re
import unicodedata

import pandas as pd

_CARD_PHASES = frozenset({"REGULAR", "PLAYIN", "PLAYOFF"})


def norm_player(s: object) -> str:
    s = str(s or "").strip().lower()
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = s.replace(".", "")
    # Keep hyphenated surnames as separate tokens (Smith-Njigba → smith njigba)
    s = s.replace("-", " ").replace("'", " ")
    for suf in (" jr", " sr", " iii", " ii", " iv"):
        if s.endswith(suf):
            s = s[: -len(suf)]
    s = re.sub(r"[^a-z0-9 ]", "", s)
    parts = [
        p
        for p in s.split()
        if p not in {"da", "de", "del", "la", "le", "van", "von"}
    ]
    return " ".join(parts)


def is_dnp_pt(pt: object, *, null_is_dnp: bool = False) -> bool:
    """Playing-time DNP. For NHL/soccer WO, null PT is not a played game."""
    m = pd.to_numeric(pt, errors="coerce")
    if pd.isna(m):
        return bool(null_is_dnp)
    return float(m) <= 0.0


def add_rest_b2b(df: pd.DataFrame, player_col: str = "player_key") -> pd.DataFrame:
    out = df.copy()
    out["game_date"] = out["game_date"].astype(str).str[:10]
    out = out.sort_values([player_col, "game_date", "event_id"])
    prev = out.groupby(player_col)["game_date"].shift(1)
    g = pd.to_datetime(out["game_date"], errors="coerce")
    p = pd.to_datetime(prev, errors="coerce")
    gap = (g - p).dt.days
    out["rest_days"] = gap - 1
    out["back_to_back"] = gap.eq(1).astype("Int64")
    out.loc[prev.isna(), "rest_days"] = pd.NA
    out.loc[prev.isna(), "back_to_back"] = pd.NA
    return out


def add_card_l5_l10(
    df: pd.DataFrame,
    *,
    pt_col: str,
    stat_cols: tuple[str, ...],
    player_col: str = "player_key",
    event_col: str = "event_id",
    require_phase: bool = True,
    null_pt_is_dnp: bool = False,
) -> pd.DataFrame:
    """Last 5/10 *played* rows in REGULAR+PLAYIN+PLAYOFF (or all if no phase).

    DNP = pt_col <= 0 (and null when null_pt_is_dnp). Blank until 5/10 played.
    """
    out = df.sort_values([player_col, "game_date", event_col]).reset_index(drop=True)
    out["is_dnp"] = out[pt_col].map(lambda v: is_dnp_pt(v, null_is_dnp=null_pt_is_dnp))
    if require_phase and "phase" in out.columns:
        out["in_card_window"] = out["phase"].astype(str).isin(_CARD_PHASES)
    else:
        out["in_card_window"] = True

    n = len(out)
    l5_n: list[object] = [pd.NA] * n
    l10_n: list[object] = [pd.NA] * n
    dnp10: list[object] = [pd.NA] * n
    bufs: dict[str, dict[str, list[object]]] = {
        c: {"l5": [pd.NA] * n, "l10": [pd.NA] * n} for c in stat_cols
    }

    for _, g in out.groupby(player_col, sort=False):
        positions = g.index.to_list()
        dates = g["game_date"].astype(str).str[:10].tolist()
        dnps = [bool(x) for x in g["is_dnp"].tolist()]
        in_card = [bool(x) for x in g["in_card_window"].tolist()]
        stats = {
            c: pd.to_numeric(g[c], errors="coerce").tolist()
            if c in g.columns
            else [float("nan")] * len(positions)
            for c in stat_cols
        }
        for i, pos in enumerate(positions):
            if not in_card[i]:
                continue
            prior_card = [j for j in range(i) if in_card[j] and dates[j] < dates[i]]
            last_listed = prior_card[-10:]
            dnp10[pos] = int(sum(1 for j in last_listed if dnps[j]))
            played = [j for j in prior_card if not dnps[j]]
            l5_n[pos] = int(min(len(played), 5))
            l10_n[pos] = int(min(len(played), 10))
            if len(played) >= 5:
                w5 = played[-5:]
                for c in stat_cols:
                    vals = [float(stats[c][j]) for j in w5 if stats[c][j] == stats[c][j]]
                    bufs[c]["l5"][pos] = sum(vals) / len(vals) if vals else pd.NA
            if len(played) >= 10:
                w10 = played[-10:]
                for c in stat_cols:
                    vals = [float(stats[c][j]) for j in w10 if stats[c][j] == stats[c][j]]
                    avg = sum(vals) / len(vals) if vals else float("nan")
                    bufs[c]["l10"][pos] = avg if avg == avg else pd.NA

    out["l5_n"] = l5_n
    out["l10_n"] = l10_n
    out["dnp_last10"] = dnp10
    for c in stat_cols:
        out[f"l5_{c}"] = bufs[c]["l5"]
        out[f"l10_{c}"] = bufs[c]["l10"]
    return out


def l5_lookahead_check(
    df: pd.DataFrame,
    *,
    probe_col: str,
    pt_col: str,
    player_col: str = "player_key",
    event_col: str = "event_id",
) -> dict:
    """Fail if any filled l5_* uses same-day or future games, or thin sample."""
    d = df.sort_values([player_col, "game_date", event_col]).copy()
    d["game_date"] = d["game_date"].astype(str).str[:10]
    if "is_dnp" not in d.columns:
        d["is_dnp"] = d[pt_col].map(is_dnp_pt)
    if "in_card_window" not in d.columns:
        if "phase" in d.columns:
            d["in_card_window"] = d["phase"].astype(str).isin(_CARD_PHASES)
        else:
            d["in_card_window"] = True
    l5_col = f"l5_{probe_col}" if not probe_col.startswith("l5_") else probe_col
    base = probe_col.replace("l5_", "") if probe_col.startswith("l5_") else probe_col
    has = pd.to_numeric(d.get(l5_col), errors="coerce").notna()
    n_checked = n_thin = n_mismatch = 0
    by = {k: g for k, g in d.groupby(player_col, sort=False)}
    sample = d.loc[has]
    if len(sample) > 5000:
        sample = sample.sample(n=5000, random_state=0)
    for r in sample.itertuples(index=False):
        g = by.get(getattr(r, player_col))
        if g is None:
            continue
        card = g[g["in_card_window"].astype(bool)]
        prior = card[
            (card["game_date"] < getattr(r, "game_date"))
            & (~card["is_dnp"].astype(bool))
        ].sort_values(["game_date", event_col])
        n_checked += 1
        if len(prior) < 5:
            n_thin += 1
            continue
        w5 = prior.tail(5)
        vals = pd.to_numeric(w5[base], errors="coerce").dropna()
        expect = float(vals.mean()) if len(vals) else None
        got = float(getattr(r, l5_col))
        if expect is None or abs(expect - got) > 1e-6:
            n_mismatch += 1
    return {
        "ok": n_thin == 0 and n_mismatch == 0 and n_checked > 0,
        "n_checked": n_checked,
        "n_thin_with_l5": n_thin,
        "n_value_mismatch": n_mismatch,
        "rule": f"L5/L10 use only prior card-window played ({pt_col}>0) games",
    }
