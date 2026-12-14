"""Informational Scout Q&A. Never feeds lists, gates, or tickets."""
from __future__ import annotations

import csv
import hmac
import json
import os
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
UI_DIR = Path(__file__).resolve().parent
MAX_BOARD_ROWS = 50
RATE_LIMIT = 30
RATE_WINDOW_SEC = 3600
_RATE: dict[str, list[float]] = {}
_RATE_LOCK = threading.Lock()
def load_local_env(env_path: Path | None = None) -> None:
    """Fill unset process env from repo-root .env. Existing values win."""
    path = env_path or (REPO_ROOT / ".env")
    if not path.is_file():
        return
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return
    for raw in lines:
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        if not key or key in os.environ:
            continue
        os.environ[key] = val.strip().strip('"').strip("'")

_INJURY_HINTS = (
    "start",
    "starter",
    "lineup",
    "injury",
    "injured",
    "scratch",
    "out",
    "questionable",
    "doubtful",
    "inactive",
    "ruled",
)


def scout_token_configured() -> str:
    load_local_env()
    return (os.environ.get("SCOUT_ACCESS_TOKEN") or "").strip()


def header_token_matches(header_value: str | None) -> bool:
    expected = scout_token_configured()
    got = (header_value or "").strip()
    if not expected or not got:
        return False
    return hmac.compare_digest(got, expected)


def rate_limit_ok(identity: str, *, now: float | None = None) -> bool:
    stamp = time.time() if now is None else now
    key = identity or "anon"
    with _RATE_LOCK:
        hits = [ts for ts in _RATE.get(key, []) if stamp - ts < RATE_WINDOW_SEC]
        if len(hits) >= RATE_LIMIT:
            _RATE[key] = hits
            return False
        hits.append(stamp)
        _RATE[key] = hits
        return True


def reset_rate_limit() -> None:
    with _RATE_LOCK:
        _RATE.clear()


def _slate_path(sport: str) -> Path | None:
    name = f"slate_sport_{sport}.json"
    for folder in (UI_DIR / "runtime", UI_DIR / "templates"):
        path = folder / name
        if path.is_file():
            return path
    return None


def _display_slate_date() -> str:
    for folder in (UI_DIR / "runtime", UI_DIR / "templates"):
        path = folder / "slate_display_date.json"
        if not path.is_file():
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        date = str((payload or {}).get("date") or "")[:10]
        if date:
            return date
    return ""


def load_sport_rows(sport: str) -> tuple[str, list[dict[str, Any]]]:
    path = _slate_path(sport)
    if path is None:
        return _display_slate_date(), []
    payload = json.loads(path.read_text(encoding="utf-8"))
    rows = payload.get("rows") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        rows = []
    slate_date = ""
    if isinstance(payload, dict):
        slate_date = str(payload.get("date") or payload.get("slate_date") or "")[:10]
    if not slate_date:
        slate_date = _display_slate_date()
    seen: set[tuple[str, str]] = set()
    out: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        key = (
            str(row.get("pp_projection_id") or row.get("projection_id") or ""),
            str(row.get("dir") or row.get("direction") or "").upper(),
        )
        if key[0] and key in seen:
            continue
        if key[0]:
            seen.add(key)
        out.append(row)
    return slate_date, out


def _tokens(question: str) -> list[str]:
    return [part for part in re.findall(r"[A-Za-z][A-Za-z.'-]{1,}", question or "") if len(part) >= 3]


def _mentions(text: str, needles: list[str]) -> bool:
    blob = (text or "").lower()
    return any(needle.lower() in blob for needle in needles)


def filter_board_rows(rows: list[dict[str, Any]], question: str) -> list[dict[str, Any]]:
    needles = _tokens(question)
    matched: list[dict[str, Any]] = []
    if needles:
        for row in rows:
            blob = " ".join(
                str(row.get(key) or "")
                for key in ("player", "team", "opp", "prop")
            )
            if _mentions(blob, needles):
                matched.append(row)
    if not matched:
        matched = list(rows)
    compact = []
    for row in matched[:MAX_BOARD_ROWS]:
        compact.append(
            {
                "player": row.get("player"),
                "team": row.get("team"),
                "opp": row.get("opp"),
                "prop": row.get("prop"),
                "line": row.get("line"),
                "dir": row.get("dir") or row.get("direction"),
                "pick_type": row.get("pick_type"),
                "pp_projection_id": row.get("pp_projection_id") or row.get("projection_id"),
            }
        )
    return compact[:MAX_BOARD_ROWS]


def _injury_files(sport: str, slate_date: str) -> list[Path]:
    sport_u = sport.upper()
    roots = []
    if slate_date:
        roots.append(REPO_ROOT / "outputs" / slate_date)
    outputs = REPO_ROOT / "outputs"
    if outputs.is_dir():
        dated = sorted((p for p in outputs.iterdir() if p.is_dir()), reverse=True)
        roots.extend(dated[:3])
    found: list[Path] = []
    seen: set[Path] = set()
    names = (
        f"injuries_{sport}_{slate_date}.csv" if slate_date else "",
        f"injuries_{sport_u}_{slate_date}.csv" if slate_date else "",
    )
    for root in roots:
        if not root.is_dir():
            continue
        for name in names:
            if not name:
                continue
            path = root / name
            if path.is_file() and path not in seen:
                seen.add(path)
                found.append(path)
        nested = root / sport / f"injuries_{sport}_{root.name}.csv"
        if nested.is_file() and nested not in seen:
            seen.add(nested)
            found.append(nested)
    return found


def load_local_injuries(sport: str, slate_date: str, question: str) -> list[dict[str, Any]]:
    needles = _tokens(question)
    injury_question = any(hint in (question or "").lower() for hint in _INJURY_HINTS)
    name_needles = [
        needle for needle in needles
        if needle.lower() not in _INJURY_HINTS and needle.lower() not in {"who", "any", "late", "tonight", "today", "changes", "scratches"}
    ]
    rows: list[dict[str, Any]] = []
    for path in _injury_files(sport, slate_date):
        mtime = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S UTC"
        )
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            for raw in reader:
                player = str(raw.get("player") or "")
                team = str(raw.get("team") or "")
                blob = f"{player} {team} {raw.get('injury_status') or ''} {raw.get('injury_detail') or ''}"
                if name_needles and not _mentions(blob, name_needles):
                    continue
                if not injury_question and needles and not name_needles and not _mentions(blob, needles):
                    continue
                rows.append(
                    {
                        "player": player,
                        "team": team,
                        "status": raw.get("injury_status") or raw.get("status") or "",
                        "detail": raw.get("injury_detail") or raw.get("injury_type_desc") or "",
                        "file": path.name,
                        "file_timestamp": mtime,
                    }
                )
        if rows:
            break
    return rows[:80]


def gemini_settings() -> tuple[str, str, str]:
    load_local_env()
    key = (
        os.environ.get("GEMINI_API_KEY")
        or os.environ.get("GOOGLE_API_KEY")
        or os.environ.get("Google Screenshot API")
        or ""
    ).strip()
    model = (os.environ.get("GEMINI_MODEL") or "").strip()
    if not key:
        return "", "", "GEMINI_API_KEY is not set"
    if not model:
        return "", "", "GEMINI_MODEL is not set"
    return key, model, ""


def _sources_from_response(response: Any) -> list[dict[str, str]]:
    sources: list[dict[str, str]] = []
    candidates = getattr(response, "candidates", None) or []
    if not candidates:
        return sources
    meta = getattr(candidates[0], "grounding_metadata", None)
    chunks = getattr(meta, "grounding_chunks", None) or []
    for chunk in chunks:
        web = getattr(chunk, "web", None)
        if web is None:
            continue
        title = str(getattr(web, "title", "") or "")
        uri = str(getattr(web, "uri", "") or "")
        if title or uri:
            sources.append({"title": title, "uri": uri, "label": "unverified"})
    return sources


def ask_gemini(question: str, sport: str, slate_date: str, injuries: list[dict], props: list[dict]) -> dict[str, Any]:
    key, model, err = gemini_settings()
    if err:
        return {"ok": False, "error": err, "answer": "", "sources": []}
    try:
        from google import genai
        from google.genai import types
    except ImportError:
        return {"ok": False, "error": "google-genai is not installed", "answer": "", "sources": []}
    prompt = (
        "You are PropOracle Scout. Answer only as informational context. "
        "Do not recommend tickets, gates, or list changes. "
        "Local injury rows are the first source. Web search is backup and unverified.\n"
        f"Sport: {sport}\nSlate date: {slate_date}\nQuestion: {question}\n"
        f"Local injuries JSON: {json.dumps(injuries[:40], ensure_ascii=True)}\n"
        f"Board rows JSON (max {MAX_BOARD_ROWS}): {json.dumps(props[:MAX_BOARD_ROWS], ensure_ascii=True)}\n"
    )
    try:
        client = genai.Client(api_key=key)
        response = client.models.generate_content(
            model=model,
            contents=prompt,
            config=types.GenerateContentConfig(
                tools=[types.Tool(google_search=types.GoogleSearch())],
            ),
        )
    except Exception as exc:
        return {"ok": False, "error": f"Gemini request failed: {exc}", "answer": "", "sources": []}
    answer = str(getattr(response, "text", "") or "").strip()
    return {"ok": True, "error": "", "answer": answer, "sources": _sources_from_response(response)}


def answer_question(question: str, sport: str) -> dict[str, Any]:
    sport_key = re.sub(r"[^a-z0-9]", "", (sport or "").lower())
    slate_date, rows = load_sport_rows(sport_key)
    injuries = load_local_injuries(sport_key, slate_date, question)
    props = filter_board_rows(rows, question)
    gemini = ask_gemini(question, sport_key, slate_date, injuries, props)
    payload = {
        "answer": gemini.get("answer") or "",
        "local_injuries": injuries,
        "sources": gemini.get("sources") or [],
        "slate_date": slate_date,
        "sport": sport_key,
        "matched_props": props,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "unverified": True,
    }
    if not gemini.get("ok"):
        payload["error"] = gemini.get("error") or "Gemini unavailable"
        return payload
    return payload
