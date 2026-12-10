"""One Odds API 401/403 per Eastern day: skip later calls and alert once."""
from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

_REPO = Path(__file__).resolve().parents[1]
_ET = ZoneInfo("America/New_York")


def marker_path() -> Path:
    override = os.environ.get("PROPORACLE_ODDS_QUOTA_MARKER", "").strip()
    return Path(override) if override else _REPO / "data" / "cache" / "odds_api_quota_exhausted.json"


class OddsApiSkipped(RuntimeError):
    """Today's 401/403 is already recorded. Callers should use cache and not alert."""


def today_et() -> str:
    return datetime.now(_ET).strftime("%Y-%m-%d")


def quota_blocked() -> bool:
    try:
        payload = json.loads(marker_path().read_text(encoding="utf-8"))
    except (OSError, ValueError, json.JSONDecodeError):
        return False
    return str(payload.get("date") or "") == today_et()


def note_quota_failure(code: int | None, body: str, source: str) -> bool:
    """Record today's failure. Returns True only the first time, so the caller alerts once."""
    if quota_blocked():
        return False
    path = marker_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(
                {
                    "date": today_et(),
                    "code": code,
                    "source": source,
                    "body": (body or "")[:200],
                }
            ),
            encoding="utf-8",
        )
    except OSError:
        return True
    return True


def alert_once(code: int | None, body: str, source: str) -> None:
    if not note_quota_failure(code, body, source):
        print(f"  [odds] HTTP {code or '?'} already recorded today — not alerting again")
        return
    reason = (
        f"Odds API HTTP {code or '?'} from {source} — {body or 'auth/quota failure'}. "
        "Later calls today are skipped. Top up or rotate ODDS_API_KEY at https://the-odds-api.com"
    )
    try:
        from utils.pipeline_alerts import emit_pipeline_alert

        emit_pipeline_alert("odds-api", reason)
    except Exception:
        print(f"  [ALERT] odds-api: {reason}")
