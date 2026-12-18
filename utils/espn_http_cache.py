"""Shared on-disk cache for ESPN HTTP lookups (Grader + Steps 4–5).

Keys are URL+params digests. Bodies stored under data/cache/espn_http/.
No network I/O unless callers fetch and put. Period boards can reuse parent
schedule/injury JSON via sport-scoped helper keys.
"""
from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path
from typing import Any

_REPO = Path(__file__).resolve().parents[1]
DEFAULT_DIR = _REPO / "data" / "cache" / "espn_http"


def cache_dir(repo: Path | None = None) -> Path:
    root = Path(repo) if repo is not None else _REPO
    return root / "data" / "cache" / "espn_http"


def _key_hash(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def cache_path(key: str, *, repo: Path | None = None, suffix: str = ".json") -> Path:
    return cache_dir(repo) / f"{_key_hash(key)}{suffix}"


def get_json(key: str, *, repo: Path | None = None, max_age_sec: float | None = None) -> Any | None:
    path = cache_path(key, repo=repo, suffix=".json")
    if not path.is_file():
        return None
    if max_age_sec is not None:
        age = time.time() - path.stat().st_mtime
        if age > float(max_age_sec):
            return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def put_json(key: str, payload: Any, *, repo: Path | None = None) -> Path:
    path = cache_path(key, repo=repo, suffix=".json")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)
    return path


def parent_share_key(sport: str, kind: str, slate_date: str) -> str:
    """Stable key for parent-board schedule/injury payloads reused by period boards."""
    return f"parent|{str(sport).upper()}|{str(kind).lower()}|{str(slate_date)[:10]}"


def get_parent_share(sport: str, kind: str, slate_date: str, *, repo: Path | None = None) -> Any | None:
    return get_json(parent_share_key(sport, kind, slate_date), repo=repo)


def put_parent_share(
    sport: str,
    kind: str,
    slate_date: str,
    payload: Any,
    *,
    repo: Path | None = None,
) -> Path:
    return put_json(parent_share_key(sport, kind, slate_date), payload, repo=repo)
