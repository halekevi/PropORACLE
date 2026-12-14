"""POST /api/scout/ask. Informational only."""
from __future__ import annotations

from flask import Blueprint, jsonify, request, session

scout_bp = Blueprint("scout", __name__)


def _scout():
    try:
        from ui_runner import scout_qa as scout
    except ImportError:
        import scout_qa as scout  # type: ignore
    return scout


def _session_user() -> dict | None:
    try:
        from ui_runner.routes import account as account_routes
    except ImportError:
        from routes import account as account_routes  # type: ignore
    if not session.get("user_id"):
        return None
    return account_routes._load_user()


@scout_bp.get("/api/scout/sports")
def scout_sports():
    import json
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "config" / "active_sports.json"
    sports = []
    if path.is_file():
        payload = json.loads(path.read_text(encoding="utf-8"))
        for row in payload.get("active") or []:
            if row.get("card"):
                sports.append(str(row.get("key") or "").lower())
    return jsonify({"sports": [s for s in sports if s]})


@scout_bp.post("/api/scout/ask")
def scout_ask():
    scout = _scout()
    if request.args.get("token") or request.args.get("scout_token") or request.args.get("SCOUT_ACCESS_TOKEN"):
        return jsonify({"error": "Send the scout token in the X-Scout-Token header"}), 400
    user = _session_user()
    token_ok = scout.header_token_matches(request.headers.get("X-Scout-Token"))
    if not user and not token_ok:
        return jsonify({"error": "Sign in or send X-Scout-Token"}), 401
    identity = f"user:{user['id']}" if user else "token"
    if not scout.rate_limit_ok(identity):
        return jsonify({"error": "Scout rate limit is 30 requests per hour"}), 429
    body = request.get_json(silent=True) or {}
    question = str(body.get("question") or "").strip()
    sport = str(body.get("sport") or "").strip()
    if not question:
        return jsonify({"error": "question is required"}), 400
    if not sport:
        return jsonify({"error": "sport is required"}), 400
    payload = scout.answer_question(question, sport)
    if payload.get("error"):
        return jsonify(payload), 503
    return jsonify(payload)
