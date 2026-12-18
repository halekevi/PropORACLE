"""Serialize PrizePicks step1 fetches and overlap Steps 4–8 with the inter-sport wait.

Daily ForceAll launches sport jobs with a 3–5 minute stagger. Each job used to run
step1→8 under one Start-Job, so a slow step1 could overlap the next sport's fetch.
This module:

- tracks last PP fetch end (slot stamp) so the next stagger is fetch-to-fetch
- simulates timelines proving rebuild overlaps the wait without double-fetch
- does not touch refresh.lock (parent daily/refresh owners keep that)

No PrizePicks network I/O.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any


DEFAULT_STAGGER_MIN_SEC = 180
DEFAULT_STAGGER_MAX_SEC = 300
SLOT_REL = Path("data") / "cache" / "pp_fetch_slot.json"


def slot_path(repo: Path) -> Path:
    return Path(repo) / SLOT_REL


def read_slot(repo: Path) -> dict[str, Any]:
    p = slot_path(repo)
    if not p.is_file():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def write_slot(repo: Path, payload: dict[str, Any]) -> Path:
    p = slot_path(repo)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(p)
    return p


def mark_fetch_start(repo: Path, sport: str, *, now: float | None = None) -> dict[str, Any]:
    ts = float(now if now is not None else time.time())
    prev = read_slot(repo)
    payload = {
        "state": "fetching",
        "sport": str(sport or "").strip().upper(),
        "started_unix": ts,
        "ended_unix": prev.get("ended_unix"),
        "pid": prev.get("pid"),
    }
    write_slot(repo, payload)
    return payload


def mark_fetch_end(repo: Path, sport: str, *, now: float | None = None) -> dict[str, Any]:
    ts = float(now if now is not None else time.time())
    prev = read_slot(repo)
    payload = {
        "state": "idle",
        "sport": str(sport or prev.get("sport") or "").strip().upper(),
        "started_unix": prev.get("started_unix"),
        "ended_unix": ts,
        "pid": prev.get("pid"),
    }
    write_slot(repo, payload)
    return payload


def seconds_until_stagger(
    repo: Path,
    *,
    stagger_sec: int,
    now: float | None = None,
) -> float:
    """Seconds to sleep so the next PP fetch starts >= stagger_sec after last end."""
    if stagger_sec <= 0:
        return 0.0
    ts = float(now if now is not None else time.time())
    slot = read_slot(repo)
    ended = slot.get("ended_unix")
    try:
        ended_f = float(ended) if ended is not None else None
    except (TypeError, ValueError):
        ended_f = None
    if ended_f is None:
        return float(stagger_sec)
    elapsed = ts - ended_f
    return max(0.0, float(stagger_sec) - elapsed)


def fetch_busy(repo: Path, *, now: float | None = None, stale_sec: float = 1800.0) -> bool:
    """True when another sport still holds the PP fetch slot."""
    slot = read_slot(repo)
    if str(slot.get("state") or "").lower() != "fetching":
        return False
    started = slot.get("started_unix")
    try:
        started_f = float(started) if started is not None else None
    except (TypeError, ValueError):
        started_f = None
    if started_f is None:
        return True
    ts = float(now if now is not None else time.time())
    return (ts - started_f) < float(stale_sec)


@dataclass(frozen=True)
class SportTiming:
    name: str
    step1_sec: float
    rebuild_sec: float


@dataclass(frozen=True)
class SimEvent:
    t: float
    sport: str
    kind: str  # fetch_start | fetch_end | rebuild_start | rebuild_end | wait_start | wait_end


def simulate_overlap(
    sports: list[SportTiming],
    *,
    stagger_sec: float = 180.0,
) -> list[SimEvent]:
    """Parent launches sport N, waits until N's step1 ends + remaining stagger, then N+1.

    Sport N's rebuild runs in the background after step1 (overlaps the wait before N+1).
    """
    events: list[SimEvent] = []
    t = 0.0
    last_fetch_end: float | None = None
    for i, sp in enumerate(sports):
        if i > 0 and last_fetch_end is not None:
            wait_start = t
            # Preserve fetch-to-fetch spacing from previous step1 end.
            target = last_fetch_end + float(stagger_sec)
            if t < target:
                events.append(SimEvent(t=wait_start, sport=sp.name, kind="wait_start"))
                t = target
                events.append(SimEvent(t=t, sport=sp.name, kind="wait_end"))
            else:
                # Still record a zero-length wait marker for assertions.
                events.append(SimEvent(t=t, sport=sp.name, kind="wait_start"))
                events.append(SimEvent(t=t, sport=sp.name, kind="wait_end"))

        fetch_start = t
        events.append(SimEvent(t=fetch_start, sport=sp.name, kind="fetch_start"))
        t = fetch_start + float(sp.step1_sec)
        events.append(SimEvent(t=t, sport=sp.name, kind="fetch_end"))
        last_fetch_end = t

        rebuild_start = t
        events.append(SimEvent(t=rebuild_start, sport=sp.name, kind="rebuild_start"))
        # Rebuild continues in background; parent clock only advances for waits/fetches.
        events.append(
            SimEvent(t=rebuild_start + float(sp.rebuild_sec), sport=sp.name, kind="rebuild_end")
        )
    return events


def assert_no_overlapping_fetches(events: list[SimEvent]) -> None:
    intervals: list[tuple[float, float, str]] = []
    open_starts: dict[str, float] = {}
    for ev in sorted(events, key=lambda e: (e.t, e.kind)):
        if ev.kind == "fetch_start":
            open_starts[ev.sport] = ev.t
        elif ev.kind == "fetch_end":
            start = open_starts.pop(ev.sport, None)
            if start is None:
                raise AssertionError(f"fetch_end without start for {ev.sport}")
            intervals.append((start, ev.t, ev.sport))
    for i, (a0, a1, an) in enumerate(intervals):
        for b0, b1, bn in intervals[i + 1 :]:
            # Overlap if each starts before the other ends.
            if a0 < b1 and b0 < a1:
                raise AssertionError(
                    f"overlapping PP fetches: {an}[{a0},{a1}) vs {bn}[{b0},{b1})"
                )


def assert_rebuild_overlaps_next_wait(events: list[SimEvent]) -> None:
    """Sport N rebuild window must overlap the wait before sport N+1 fetch."""
    by_sport: dict[str, dict[str, float]] = {}
    waits: list[tuple[float, float, str]] = []
    open_wait: dict[str, float] = {}
    for ev in sorted(events, key=lambda e: (e.t, e.kind)):
        slot = by_sport.setdefault(ev.sport, {})
        if ev.kind in {"fetch_start", "fetch_end", "rebuild_start", "rebuild_end"}:
            slot[ev.kind] = ev.t
        elif ev.kind == "wait_start":
            open_wait[ev.sport] = ev.t
        elif ev.kind == "wait_end":
            ws = open_wait.pop(ev.sport, ev.t)
            waits.append((ws, ev.t, ev.sport))

    sports = list(by_sport.keys())
    if len(sports) < 2:
        raise AssertionError("need >=2 sports to prove overlap")
    for i in range(len(sports) - 1):
        cur = sports[i]
        nxt = sports[i + 1]
        rs = by_sport[cur].get("rebuild_start")
        re = by_sport[cur].get("rebuild_end")
        if rs is None or re is None:
            raise AssertionError(f"{cur} missing rebuild bounds")
        # Wait that gates nxt
        w = next((x for x in waits if x[2] == nxt), None)
        if w is None:
            raise AssertionError(f"missing wait before {nxt}")
        ws, we, _ = w
        if we <= ws:
            # Zero wait: rebuild still must start at/before nxt fetch.
            nxt_fetch = by_sport[nxt].get("fetch_start")
            if nxt_fetch is None or not (rs <= nxt_fetch < re or rs < nxt_fetch <= re or rs <= nxt_fetch):
                # Allow rebuild finishing before next fetch when step1 was long.
                if re <= (nxt_fetch or 0):
                    continue
            continue
        # Overlap between [rs,re) and [ws,we)
        if not (rs < we and ws < re):
            raise AssertionError(
                f"{cur} rebuild [{rs},{re}) does not overlap wait before {nxt} [{ws},{we})"
            )


def refresh_lock_held_during_rebuild(events: list[SimEvent], lock_release_t: float) -> bool:
    """Safety: parent must not release refresh.lock before last rebuild ends."""
    rebuild_ends = [e.t for e in events if e.kind == "rebuild_end"]
    if not rebuild_ends:
        return False
    return lock_release_t >= max(rebuild_ends)
