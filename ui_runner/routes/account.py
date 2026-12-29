"""Flask blueprint: /account and /api/account/* (website + Android WebView)."""

from __future__ import annotations

import json
import os
import secrets
from pathlib import Path
from urllib.parse import urlparse

from flask import (
    Blueprint,
    current_app,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)

account_bp = Blueprint("account", __name__)

_GROUP_CHOICES = (
    "Goblin-100",
    "WNBA",
    "MLB",
    "Soccer",
    "Tennis",
    "NBA",
    "NFL",
    "CFB",
    "CBB",
    "STRONG",
)


def accounts_enabled() -> bool:
    return bool(current_app.config.get("PROPORACLE_ACCOUNTS_ENABLED", True))


def signup_code_required() -> str:
    """Primary env code (empty means create-account UI stays closed)."""
    return (os.environ.get("PROPORACLE_SIGNUP_CODE") or "").strip()


def _env_codes(*keys: str) -> list[str]:
    codes: list[str] = []
    for key in keys:
        val = (os.environ.get(key) or "").strip()
        if val and val not in codes:
            codes.append(val)
    return codes


def _signup_codes() -> list[str]:
    """Codes that may create accounts. Never used for password reset."""
    return _env_codes("PROPORACLE_SIGNUP_CODE", "PROPORACLE_SIGNUP_CODE_ALT")


def _password_reset_codes() -> list[str]:
    """Owner-only reset codes. Keep these off the Android / friend handout list."""
    return _env_codes("PROPORACLE_PASSWORD_RESET_CODE", "PROPORACLE_PASSWORD_RESET_CODE_ALT")


def signup_open() -> bool:
    return bool(_signup_codes())


def password_reset_open() -> bool:
    return bool(_password_reset_codes())


def _code_matches(got: str, expected_list: list[str]) -> bool:
    got_s = str(got or "").strip()
    if not got_s:
        return False
    for expected in expected_list:
        if len(got_s) == len(expected) and secrets.compare_digest(got_s, expected):
            return True
    return False


def signup_code_ok(got: str) -> bool:
    return _code_matches(got, _signup_codes())


def password_reset_code_ok(got: str) -> bool:
    return _code_matches(got, _password_reset_codes())


def _safe_next(raw: str | None) -> str:
    path = str(raw or "").strip()
    if not path.startswith("/") or path.startswith("//"):
        return "/account"
    parsed = urlparse(path)
    if parsed.scheme or parsed.netloc:
        return "/account"
    return path


def _store():
    try:
        from ui_runner import account_store as store
    except ImportError:
        import account_store as store  # type: ignore
    return store


def _login_user(user: dict) -> None:
    session.clear()
    session.permanent = True
    session["user_id"] = int(user["id"])


def _load_user():
    store = _store()
    try:
        uid = session.get("user_id")
    except RuntimeError:
        return None
    if not uid:
        return None
    try:
        return store.get_user(int(uid))
    except Exception:
        return None


def _pnl_mod():
    try:
        from ui_runner import placed_pnl as pnl
    except ImportError:
        import placed_pnl as pnl  # type: ignore
    return pnl


# A decided slip this many days past its slate keeps its stored result instead of
# being regraded on every page load. Newer slips are regraded each time, so late
# actuals and DNP fixes still land. ?refresh=1 regrades everything.
_SETTLE_KEEP_AFTER_DAYS = 3


def _et_today():
    from datetime import datetime, timedelta, timezone

    try:
        from zoneinfo import ZoneInfo

        return datetime.now(ZoneInfo("America/New_York")).date()
    except Exception:
        return (datetime.now(timezone.utc) - timedelta(hours=5)).date()


def _settle_rows(user: dict, rows: list[dict], *, refresh: bool = False) -> list[dict]:
    """Settle placed rows in order, grading each slate date's files once.

    Regrading every slip on every load took over a minute at 112 slips, so the
    Income Manual tab never finished loading.
    """
    from datetime import timedelta

    pnl = _pnl_mod()
    store = _store()
    uid = int(user["id"])
    keep_through = (_et_today() - timedelta(days=_SETTLE_KEEP_AFTER_DAYS)).isoformat()
    stored: dict = {}
    if not refresh:
        try:
            stored = store.load_settlements(uid)
        except Exception:
            stored = {}
    out: list[dict | None] = [None] * len(rows)
    todo: dict[str, list[tuple[int, dict, object, str]]] = {}
    for i, r in enumerate(rows):
        sd = str(r.get("slate_date") or "")[:10]
        fp = str(r.get("fingerprint") or "")
        stake = r.get("stake") if r.get("stake") is not None else user.get("default_stake")
        sig = pnl.settle_sig(r.get("snapshot"), stake)
        hit = stored.get((sd, fp))
        if hit and hit[0] == sig and len(sd) == 10 and sd <= keep_through:
            out[i] = hit[1]
            continue
        todo.setdefault(sd, []).append((i, r, stake, sig))
    grades = pnl.GradeCache()
    # Newest date first: the D-1 fallback then reuses the next date's grades.
    for sd in sorted(todo, reverse=True):
        fresh: list[tuple[str, str, str, dict]] = []
        for i, r, stake, sig in todo[sd]:
            fp = str(r.get("fingerprint") or "")
            res = pnl.settle_snapshot(
                r.get("snapshot"),
                fingerprint=fp,
                slate_date=sd,
                stake=stake,
                loader=grades,
            )
            out[i] = res
            if str(res.get("status") or "").lower() == "pending":
                continue
            if stored.get((sd, fp)) != (sig, res):
                fresh.append((sd, fp, sig, res))
        # Saved per date so a request that times out still keeps its progress.
        try:
            store.save_settlements(uid, fresh)
        except Exception:
            pass
    return [r for r in out if r is not None]


def _pnl_for_user(user: dict | None):
    if not user:
        return None
    pnl = _pnl_mod()
    raw_rows = _store().list_placed_rows(int(user["id"]))
    return pnl.summarize(_settle_rows(user, raw_rows))


def _account_page(*, error: str = "", message: str = "", status: int = 200):
    user = _load_user() if accounts_enabled() else None
    chosen = [
        "Goblin-100" if g == "Goblin-70" else g
        for g in list((user or {}).get("preferred_groups") or [])
    ]
    extra_groups = [g for g in chosen if g not in _GROUP_CHOICES]
    html = render_template(
        "account.html",
        nav_active="account",
        error=error,
        message=message,
        user=user,
        next_url=_safe_next(request.args.get("next") or request.form.get("next")),
        group_choices=_GROUP_CHOICES,
        extra_groups=extra_groups,
        signup_open=signup_open(),
        password_reset_open=password_reset_open(),
        ui_build_id=current_app.config.get("UI_BUILD_ID", ""),
        accounts_enabled=accounts_enabled(),
        pnl=_pnl_for_user(user),
    )
    return html, status


@account_bp.get("/account")
def page_account():
    if not accounts_enabled():
        return _account_page(
            error="Accounts are not configured (set SECRET_KEY / PROPORACLE_SECRET_KEY).",
            status=503,
        )
    return _account_page(
        error=str(request.args.get("err") or ""),
        message=str(request.args.get("msg") or ""),
    )


@account_bp.post("/account")
def page_account_post():
    if not accounts_enabled():
        return redirect(url_for("account.page_account"))
    store = _store()
    action = str(request.form.get("action") or "").strip().lower()
    next_url = _safe_next(request.form.get("next") or request.args.get("next"))

    if action == "logout":
        session.clear()
        return redirect(url_for("account.page_account", msg="Signed out."))

    if action == "signup":
        if not signup_open():
            return redirect(
                url_for("account.page_account", err="Sign-up is closed. Configure a sign-up code on the server.")
            )
        if not signup_code_ok(str(request.form.get("signup_code") or "")):
            return redirect(url_for("account.page_account", err="Sign-up code is incorrect.", next=next_url))
        try:
            user = store.create_user(request.form.get("email") or "", request.form.get("password") or "")
        except ValueError as exc:
            return redirect(url_for("account.page_account", err=str(exc), next=next_url))
        _login_user(user)
        dest = next_url if next_url != "/account" else url_for("account.page_account", msg="Account created.")
        return redirect(dest)

    if action == "login":
        user = store.verify_login(request.form.get("email") or "", request.form.get("password") or "")
        if not user:
            return redirect(
                url_for("account.page_account", err="Email or password is wrong.", next=next_url)
            )
        _login_user(user)
        dest = next_url if next_url != "/account" else url_for("account.page_account", msg="Signed in.")
        return redirect(dest)

    if action == "reset_password":
        if not password_reset_open():
            return redirect(
                url_for(
                    "account.page_account",
                    err="Password reset is closed. Set a password-reset code on the server (separate from sign-up).",
                    next=next_url,
                )
            )
        # Sign-up code must never reset passwords — friends/testers may hold that.
        if not password_reset_code_ok(
            str(request.form.get("reset_code") or request.form.get("signup_code") or "")
        ):
            return redirect(
                url_for("account.page_account", err="Reset code is incorrect.", next=next_url)
            )
        try:
            user = store.set_password(
                request.form.get("email") or "",
                request.form.get("password") or "",
            )
        except ValueError as exc:
            return redirect(url_for("account.page_account", err=str(exc), next=next_url))
        _login_user(user)
        dest = (
            next_url
            if next_url != "/account"
            else url_for("account.page_account", msg="Password updated — you are signed in.")
        )
        return redirect(dest)

    if action == "save_prefs":
        user = _load_user()
        if not user:
            return redirect(
                url_for("account.page_account", err="Sign in to save preferences.", next=next_url)
            )
        stake_raw = str(request.form.get("default_stake") or "").strip()
        stake = None
        if stake_raw:
            try:
                stake = float(stake_raw)
                if stake < 0 or stake > 10000:
                    raise ValueError
            except ValueError:
                return redirect(
                    url_for("account.page_account", err="Stake must be a number between 0 and 10000.")
                )
        groups = [
            "Goblin-100" if g.strip() == "Goblin-70" else g.strip()
            for g in request.form.getlist("preferred_groups")
            if g.strip()
        ]
        extra = str(request.form.get("preferred_extra") or "")
        for part in extra.split(","):
            tok = part.strip()
            if tok and tok not in groups:
                groups.append(tok)
        try:
            store.update_prefs(int(user["id"]), default_stake=stake, preferred_groups=groups)
        except ValueError as exc:
            return redirect(url_for("account.page_account", err=str(exc)))
        return redirect(url_for("account.page_account", msg="Preferences saved."))

    return redirect(url_for("account.page_account"))


@account_bp.post("/account/logout")
def logout():
    session.clear()
    return redirect(url_for("account.page_account", msg="Signed out."))


@account_bp.get("/api/account/me")
def api_me():
    if not accounts_enabled():
        return jsonify({"logged_in": False, "accounts_enabled": False}), 200
    user = _load_user()
    if not user:
        return jsonify({"logged_in": False, "accounts_enabled": True})
    slate = str(request.args.get("slate") or "").strip()[:10]
    placed = _store().list_placed(int(user["id"]), slate) if slate else []
    return jsonify(
        {
            "logged_in": True,
            "accounts_enabled": True,
            "email": user["email"],
            "default_stake": user.get("default_stake"),
            "preferred_groups": user.get("preferred_groups") or [],
            "placed": placed,
            "slate": slate or None,
        }
    )


@account_bp.get("/api/account/pnl")
def api_pnl():
    if not accounts_enabled():
        return jsonify({"error": "accounts_disabled"}), 503
    user = _load_user()
    if not user:
        return jsonify({"error": "login_required"}), 401
    return jsonify(_pnl_for_user(user) or {})


@account_bp.post("/api/account/placed")
def api_placed():
    if not accounts_enabled():
        return jsonify({"error": "accounts_disabled"}), 503
    user = _load_user()
    if not user:
        return jsonify({"error": "login_required", "login_url": "/account?next=/tickets"}), 401
    payload = request.get_json(silent=True) or {}
    slate = str(payload.get("slate_date") or payload.get("slate") or "").strip()[:10]
    placed = bool(payload.get("placed"))
    fps = payload.get("fingerprints")
    store = _store()
    try:
        stake = float(user.get("default_stake")) if user.get("default_stake") is not None else 20.0
    except (TypeError, ValueError):
        stake = 20.0
    pnl = _pnl_mod()

    def _snap(fp: str):
        found = pnl.find_ticket(fp)
        if not found:
            return None
        ticket, gname = found
        return pnl.snapshot_from_ticket(ticket, group_name=gname, stake=stake)

    if isinstance(fps, list) and fps:
        tokens = [str(x).strip() for x in fps if str(x).strip()]
        snaps = {fp: s for fp in tokens if (s := _snap(fp))}
        store.set_placed_many(
            int(user["id"]), slate, tokens, placed, stake=stake, snapshots=snaps
        )
        return jsonify({"ok": True, "placed": store.list_placed(int(user["id"]), slate)})
    fp = str(payload.get("fingerprint") or "").strip()
    try:
        store.set_placed(int(user["id"]), slate, fp, placed, stake=stake, snapshot=_snap(fp) if placed else None)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify({"ok": True, "placed": store.list_placed(int(user["id"]), slate)})


def _realized_fields(payload: dict) -> tuple[dict | None, str | None]:
    """Optional settled PrizePicks return. Ignored when the slip is logged by hand."""
    kind = str(payload.get("realized_result") or "").strip().lower()
    if not kind and payload.get("realized_returned") in (None, ""):
        return None, None
    if kind not in {"won", "lost", "refunded", "cashed_out"}:
        return None, "realized_result must be won, lost, refunded, or cashed_out."
    try:
        returned = float(payload.get("realized_returned"))
    except (TypeError, ValueError):
        return None, "realized_returned must be the PrizePicks dollars returned."
    if returned < 0 or returned > 100000:
        return None, "realized_returned is out of range."
    return {"realized_result": kind, "realized_returned": round(returned, 2)}, None


def _parse_legs(raw: object) -> list[dict]:
    if not isinstance(raw, list):
        return []
    out: list[dict] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        player = str(item.get("player") or "").strip()
        if not player:
            continue
        direction = str(item.get("direction") or item.get("dir") or "").strip().upper()
        if direction == "LOWER":
            direction = "UNDER"
        row = {
            "sport": str(item.get("sport") or ""),
            "player": player,
            "prop_type": str(item.get("prop_type") or item.get("prop") or "").strip(),
            "direction": direction,
            "line": item.get("line"),
            "pick_type": str(item.get("pick_type") or item.get("pick") or "Standard").strip(),
            "standard_line": item.get("standard_line") or item.get("book_line"),
        }
        mark = str(item.get("manual_result") or "").strip().upper()
        if mark in {"HIT", "MISS", "VOID"}:
            row["manual_result"] = mark
        out.append(row)
    return out


def _norm_key(s: object) -> str:
    return " ".join(str(s or "").strip().lower().replace(".", "").split())


def _enrich_goblin_standard_lines(legs: list[dict], slate: str) -> list[dict]:
    """Fill missing Goblin standard_line from slate_latest so MANUAL quotes carry Δ."""
    need = [
        i
        for i, leg in enumerate(legs)
        if "gob" in str(leg.get("pick_type") or "").lower()
        and leg.get("standard_line") in (None, "", 0, "0")
    ]
    if not need:
        return legs
    root = Path(__file__).resolve().parents[2]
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
    # player+prop -> Standard line (and Goblin's own standard_line if stamped)
    std_by_key: dict[tuple[str, str], float] = {}
    gob_std_by_key: dict[tuple[str, str], float] = {}
    for rows in sports.values():
        if not isinstance(rows, list):
            continue
        for r in rows:
            if not isinstance(r, dict):
                continue
            pk = (_norm_key(r.get("player")), _norm_key(r.get("prop") or r.get("prop_type")))
            pick = str(r.get("pick_type") or r.get("pick") or "").lower()
            try:
                line = float(r.get("line"))
            except (TypeError, ValueError):
                continue
            if "standard" in pick:
                std_by_key[pk] = line
            if "gob" in pick:
                try:
                    sl = float(r.get("standard_line"))
                except (TypeError, ValueError):
                    sl = None
                if sl is not None and sl == sl:
                    gob_std_by_key[pk] = sl
    for i in need:
        leg = legs[i]
        pk = (_norm_key(leg.get("player")), _norm_key(leg.get("prop_type") or leg.get("prop")))
        sl = gob_std_by_key.get(pk)
        if sl is None:
            sl = std_by_key.get(pk)
        if sl is not None:
            leg["standard_line"] = sl
            leg["standard_line_source"] = "slate_sibling"
    return legs


@account_bp.post("/api/account/payout-hint")
def api_payout_hint():
    """Suggested N-correct for a custom mix. Confirm on the PrizePicks slip."""
    if not accounts_enabled():
        return jsonify({"error": "accounts_disabled"}), 503
    payload = request.get_json(silent=True) or {}
    slate = str(payload.get("slate_date") or payload.get("slate") or "").strip()[:10]
    legs = _enrich_goblin_standard_lines(_parse_legs(payload.get("legs")), slate)
    product = "Flex" if "flex" in str(payload.get("product") or "").lower() else "Power"
    if len(legs) < 2:
        return jsonify({"n_correct": {}, "note": "Add at least 2 legs.", "source": ""})
    try:
        from utils.n_correct_payout import resolve_n_correct
    except ImportError:
        resolve_n_correct = None  # type: ignore
    pnl = _pnl_mod()
    family = pnl.family_from_legs(legs)
    if resolve_n_correct is None:
        return jsonify({"n_correct": {}, "note": "Type N-correct from PrizePicks.", "source": ""})
    pay = resolve_n_correct(legs, product, family, date=slate)
    table = pay.get("n_correct") or {}
    n_correct = {str(k): v for k, v in table.items()}
    source = str(pay.get("payout_source") or "")
    delta_sig = ""
    try:
        from utils.n_correct_payout import goblin_delta_sig

        delta_sig = goblin_delta_sig(legs)
    except Exception:
        delta_sig = ""
    note = str(pay.get("note") or "")
    if delta_sig:
        note = f"Δ {delta_sig} · {note}" if note else f"Δ {delta_sig}"
    return jsonify(
        {
            "n_correct": n_correct,
            "note": note,
            "source": source,
            "family": family,
            "product": product,
            "goblin_delta_sig": delta_sig,
            "needs_confirm": source != "n_correct_live",
        }
    )


@account_bp.post("/api/account/custom-slip")
def api_custom_slip():
    if not accounts_enabled():
        return jsonify({"error": "accounts_disabled"}), 503
    user = _load_user()
    if not user:
        return jsonify({"error": "login_required", "login_url": "/account?next=/"}), 401
    payload = request.get_json(silent=True) or {}
    slate = str(payload.get("slate_date") or payload.get("slate") or "").strip()[:10]
    if len(slate) != 10:
        return jsonify({"error": "Missing slate date."}), 400
    legs = _enrich_goblin_standard_lines(_parse_legs(payload.get("legs")), slate)
    if not (2 <= len(legs) <= 6):
        return jsonify({"error": "Need 2 to 6 legs."}), 400
    product = "Flex" if "flex" in str(payload.get("product") or "").lower() else "Power"
    pnl = _pnl_mod()
    table = pnl.parse_n_correct(payload.get("n_correct") or payload.get("payout"))
    if not table:
        return jsonify({"error": "Enter N-correct / To Win from PrizePicks — not 1st place."}), 400
    try:
        stake = float(payload.get("stake") if payload.get("stake") is not None else user.get("default_stake") or 20)
    except (TypeError, ValueError):
        stake = 20.0
    if stake < 0 or stake > 10000:
        return jsonify({"error": "Stake must be between 0 and 10000."}), 400
    snap = pnl.snapshot_from_custom(
        legs, product=product, n_correct=table, stake=stake, group_name="MANUAL"
    )
    realized, realized_err = _realized_fields(payload)
    if realized_err:
        return jsonify({"error": realized_err}), 400
    if realized:
        snap.update(realized)
    fp = str(snap.get("fingerprint") or "")
    if not fp:
        return jsonify({"error": "Could not fingerprint those legs."}), 400
    try:
        _store().set_placed(int(user["id"]), slate, fp, True, stake=stake, snapshot=snap)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    _record_manual_delta_quote(
        slate=slate,
        product=product,
        legs=legs,
        n_correct=table,
        stake=stake,
        fingerprint=fp,
        user_id=int(user["id"]),
        snap=snap,
    )
    _record_real_ticket_log(
        slate=slate,
        product=product,
        legs=legs,
        n_correct=table,
        stake=stake,
        fingerprint=fp,
        snap=snap,
    )
    return jsonify(
        {
            "ok": True,
            "fingerprint": fp,
            "group_name": "MANUAL",
            "goblin_delta_sig": snap.get("goblin_delta_sig") or "",
            "placed": _store().list_placed(int(user["id"]), slate),
        }
    )


def _record_manual_delta_quote(
    *,
    slate: str,
    product: str,
    legs: list,
    n_correct: dict,
    stake: float,
    fingerprint: str,
    user_id: int,
    snap: dict,
) -> None:
    """Append live PrizePicks N-correct + Goblin-Δ from Manual logs (ground truth)."""
    try:
        from datetime import datetime, timezone
        from pathlib import Path

        root = Path(__file__).resolve().parents[2]
        out = root / "data" / "reports" / "manual_goblin_delta_quotes.jsonl"
        out.parent.mkdir(parents=True, exist_ok=True)
        n_legs = int(snap.get("n_legs") or len(legs) or 0)
        power_x = None
        if n_legs and isinstance(n_correct, dict):
            power_x = n_correct.get(n_legs) or n_correct.get(str(n_legs))
        row = {
            "captured_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            "source": "manual_slip",
            "slate_date": slate,
            "user_id": user_id,
            "product": product,
            "n_legs": n_legs,
            "n_s": snap.get("n_s"),
            "n_g": snap.get("n_g"),
            "composition": f"{int(snap.get('n_s') or 0)}S+{int(snap.get('n_g') or 0)}G",
            "goblin_delta_sig": snap.get("goblin_delta_sig") or "",
            "n_correct": {str(k): float(v) for k, v in sorted(n_correct.items())},
            "power_payout_x": float(power_x) if power_x is not None else None,
            "stake": stake,
            "fingerprint": fingerprint,
        }
        with out.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    except Exception:
        return


def _record_real_ticket_log(
    *,
    slate: str,
    product: str,
    legs: list,
    n_correct: dict,
    stake: float,
    fingerprint: str,
    snap: dict,
) -> None:
    """Append to the real-ticket logger (never Card). Mixed quotes stay null until logged."""
    try:
        from pathlib import Path

        from utils.real_ticket_log import (
            append_slip,
            build_slip,
            enrich_legs_from_slate,
            load_slips,
        )

        root = Path(__file__).resolve().parents[2]
        n_legs = int(snap.get("n_legs") or len(legs) or 0)
        quoted = None
        if n_legs and isinstance(n_correct, dict):
            quoted = n_correct.get(n_legs) or n_correct.get(str(n_legs))
            try:
                quoted = float(quoted) if quoted is not None else None
            except (TypeError, ValueError):
                quoted = None
        enriched = enrich_legs_from_slate(list(legs), repo_root=root)
        slip = build_slip(
            date=slate,
            legs=enriched,
            power_or_flex=product,
            stake=stake,
            exact_quoted_payout=quoted,
            result="pending",
            returned_amount=None,
            source="manual_api",
            slip_id=fingerprint or None,
            notes="logged from /api/account/custom-slip",
            existing=load_slips(root),
        )
        append_slip(slip, repo_root=root)
    except Exception:
        return


def _is_manual_snapshot(snap: dict | None) -> bool:
    g = str((snap or {}).get("group_name") or "").strip().upper()
    return g.startswith("MANUAL") or g.startswith("MY SLIP")


def _settle_manual_tickets(
    user: dict, *, slate: str | None = None, refresh: bool = False
) -> list[dict]:
    day = str(slate or "").strip()[:10]
    rows: list[dict] = []
    for r in _store().list_placed_rows(int(user["id"]), limit=500):
        sd = str(r.get("slate_date") or "")[:10]
        if day and sd != day:
            continue
        snap = r.get("snapshot") if isinstance(r.get("snapshot"), dict) else None
        if not _is_manual_snapshot(snap):
            continue
        rows.append(r)
    return _settle_rows(user, rows, refresh=refresh)


def _manual_income_daily_rows(settled: list[dict]) -> list[dict]:
    """Roll settled MANUAL slips into Income daily_rows shape in real dollars."""
    by: dict[str, dict] = {}
    for t in settled:
        if not isinstance(t, dict):
            continue
        d = str(t.get("slate_date") or "")[:10]
        if len(d) != 10:
            continue
        agg = by.get(d)
        if agg is None:
            agg = {
                "date": d,
                "track": "MANUAL",
                "tickets": 0,
                "wins": 0,
                "losses": 0,
                "void_loss_ct": 0,
                "guarantees": 0,
                "decided": 0,
                "paid": 0,
                "net_dollars": 0.0,
                "staked": 0.0,
                "roi_pct": 0.0,
                "win_rate": None,
                "pending": 0,
            }
            by[d] = agg
        agg["tickets"] += 1
        result = str(t.get("result") or "").upper()
        status = str(t.get("status") or "").lower()
        if status == "pending" or result == "PENDING":
            agg["pending"] = int(agg.get("pending") or 0) + 1
            continue
        try:
            stake = float(t.get("stake") if t.get("stake") is not None else 10)
        except (TypeError, ValueError):
            stake = 10.0
        if stake <= 0:
            stake = 10.0
        try:
            net = float(t.get("net") if t.get("net") is not None else 0)
        except (TypeError, ValueError):
            net = 0.0
        agg["net_dollars"] += net
        if result in ("WIN", "CASH", "LOSS"):
            agg["staked"] += stake
        if result == "WIN":
            agg["wins"] += 1
            agg["decided"] += 1
            agg["paid"] += 1
        elif result == "CASH":
            agg["guarantees"] += 1
            agg["decided"] += 1
            agg["paid"] += 1
        elif result == "LOSS":
            agg["losses"] += 1
            agg["decided"] += 1
        elif result == "REFUND" or status == "void":
            agg["void_loss_ct"] += 1
    out: list[dict] = []
    for agg in by.values():
        decided = int(agg["decided"] or 0)
        paid = int(agg["paid"] or 0)
        net = round(float(agg["net_dollars"] or 0), 2)
        staked = round(float(agg["staked"] or 0), 2)
        agg["net_dollars"] = net
        agg["staked"] = staked
        agg["roi_pct"] = round((net / staked) * 100.0, 2) if staked else 0.0
        agg["win_rate"] = (paid / decided) if decided else None
        out.append(agg)
    out.sort(key=lambda r: str(r.get("date") or ""))
    return out


@account_bp.get("/api/account/manual-tickets")
def api_manual_tickets():
    """Logged-in user's manually built slips (Tickets / Grades / Income Manual scope)."""
    if not accounts_enabled():
        return jsonify({"ok": False, "error": "accounts_disabled", "tickets": [], "daily_rows": []}), 503
    user = _load_user()
    if not user:
        return (
            jsonify(
                {
                    "ok": False,
                    "error": "login_required",
                    "tickets": [],
                    "daily_rows": [],
                    "login_url": "/account?next=/income",
                }
            ),
            401,
        )
    slate = str(request.args.get("date") or request.args.get("slate") or "").strip()[:10]
    want_all = str(request.args.get("all") or "").strip().lower() in {"1", "true", "yes"}
    if len(slate) != 10 and not want_all:
        return jsonify({"ok": False, "error": "Missing slate date.", "tickets": [], "daily_rows": []}), 400
    refresh = str(request.args.get("refresh") or "").strip().lower() in {"1", "true", "yes"}
    settled = _settle_manual_tickets(user, slate=None if want_all else slate, refresh=refresh)
    pnl = _pnl_mod()
    summary = (
        pnl.summarize(settled)
        if settled
        else {
            "placed": 0,
            "pending": 0,
            "decided": 0,
            "wins": 0,
            "cash": 0,
            "losses": 0,
            "refunds": 0,
            "staked": 0,
            "returned": 0,
            "net": 0,
            "roi_pct": None,
            "rows": [],
        }
    )
    from utils.income_ticket_views import manual_views_from_settled

    return jsonify(
        {
            "ok": True,
            "date": slate or None,
            "tickets": settled,
            "daily_rows": _manual_income_daily_rows(settled),
            "views": manual_views_from_settled(settled),
            "summary": summary,
        }
    )


@account_bp.post("/api/account/placed-fix")
def api_placed_fix():
    """Correct To Win / directions on a saved slip. Never stores 1st place."""
    if not accounts_enabled():
        return jsonify({"error": "accounts_disabled"}), 503
    user = _load_user()
    if not user:
        return jsonify({"error": "login_required"}), 401
    payload = request.get_json(silent=True) or {}
    slate = str(payload.get("slate_date") or payload.get("slate") or "").strip()[:10]
    fp = str(payload.get("fingerprint") or "").strip()
    store = _store()
    if payload.get("remove"):
        try:
            store.set_placed(int(user["id"]), slate, fp, False)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify({"ok": True, "removed": True})
    if not slate or not fp:
        return jsonify({"error": "Missing slate date or fingerprint."}), 400
    rows = store.list_placed_rows(int(user["id"]), limit=200)
    row = next((r for r in rows if r.get("fingerprint") == fp and r.get("slate_date") == slate), None)
    if not row:
        return jsonify({"error": "Slip not found."}), 404
    pnl = _pnl_mod()
    snap = dict(row.get("snapshot") or {})
    legs = _parse_legs(payload.get("picks") or payload.get("legs") or snap.get("legs") or [])
    if not (2 <= len(legs) <= 6):
        return jsonify({"error": "Need 2 to 6 legs."}), 400
    product = str(payload.get("product") or snap.get("product") or "Power")
    table = pnl.parse_n_correct(payload.get("n_correct") or snap.get("n_correct"))
    to_win = payload.get("to_win")
    if to_win is not None and str(to_win).strip() != "":
        try:
            xf = float(to_win)
        except (TypeError, ValueError):
            return jsonify({"error": "To Win must be a number (N-correct, not 1st place)."}), 400
        if xf <= 0 or xf > 100:
            return jsonify({"error": "To Win multiplier looks wrong."}), 400
        table[len(legs)] = xf
    if not table:
        return jsonify({"error": "Enter N-correct / To Win from PrizePicks — not 1st place."}), 400
    try:
        stake = float(payload.get("stake") if payload.get("stake") is not None else row.get("stake") or 20)
    except (TypeError, ValueError):
        stake = 20.0
    new_snap = pnl.snapshot_from_custom(
        legs,
        product=product,
        n_correct=table,
        stake=stake,
        group_name="MANUAL",
    )
    realized, realized_err = _realized_fields(payload)
    if realized_err:
        return jsonify({"error": realized_err}), 400
    if realized:
        new_snap.update(realized)
    elif snap.get("realized_result") and snap.get("realized_returned") is not None:
        new_snap["realized_result"] = snap.get("realized_result")
        new_snap["realized_returned"] = snap.get("realized_returned")
    new_fp = str(new_snap.get("fingerprint") or "")
    try:
        store.replace_placed(
            int(user["id"]),
            slate,
            fp,
            slate_date=slate,
            fingerprint=new_fp,
            stake=stake,
            snapshot=new_snap,
        )
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify({"ok": True, "fingerprint": new_fp})
