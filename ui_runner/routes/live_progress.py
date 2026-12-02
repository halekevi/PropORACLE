"""Flask blueprint: POST /api/live-progress — in-game prop progress for Manual slip."""
from __future__ import annotations

import sys
from pathlib import Path

from flask import Blueprint, jsonify, request

live_progress_bp = Blueprint("live_progress", __name__)


def _repo_root() -> Path:
    here = Path(__file__).resolve()
    if here.parent.name == "routes" and here.parent.parent.name == "ui_runner":
        return here.parents[2]
    if here.parent.name == "routes":
        return here.parents[1]
    return here.parents[2]


_ROOT = _repo_root()
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


@live_progress_bp.post("/api/live-progress")
def live_progress():
    body = request.get_json(silent=True) or {}
    legs = body.get("legs")
    if not isinstance(legs, list):
        return jsonify({"error": "legs must be a list"}), 400
    if len(legs) > 12:
        return jsonify({"error": "max 12 legs per request"}), 400
    date_ymd = str(body.get("slate_date") or body.get("date") or "").strip()[:10]
    try:
        from utils.live_prop_progress import progress_for_legs

        payload = progress_for_legs(legs, date_ymd=date_ymd or None)
    except Exception as exc:
        return jsonify({"error": f"live progress failed: {exc}"}), 500
    return jsonify(payload)
