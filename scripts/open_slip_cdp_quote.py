#!/usr/bin/env python3
"""Quote one PrizePicks deep-link slip via local Chrome CDP (Open slip button).

Opens the same ?projections=… URL in the debug Chrome, reads Power N-correct
(not 1st place), syncs payout_ladder_live_cdp.json, appends manual Δ quotes.

Local helper (Railway site can call this with CORS):
  py -3.14 scripts/open_slip_cdp_quote.py --serve --port 8765

One-shot:
  py -3.14 scripts/open_slip_cdp_quote.py --url "https://app.prizepicks.com/?projections=…"
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

DEFAULT_CDP = "http://127.0.0.1:9222"
QUOTE_JSONL = ROOT / "data" / "reports" / "manual_goblin_delta_quotes.jsonl"


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _norm_legs(raw: list[dict] | None) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for item in raw or []:
        if not isinstance(item, dict):
            continue
        player = str(item.get("player") or "").strip()
        if not player:
            continue
        direction = str(item.get("direction") or item.get("dir") or "OVER").strip().upper()
        if direction == "LOWER":
            direction = "UNDER"
        line = item.get("line")
        std = item.get("standard_line") or item.get("book_line") or item.get("std_line")
        pick = str(item.get("pick_type") or item.get("pick") or "Standard").strip()
        prop = str(item.get("prop_type") or item.get("prop") or "").strip()
        leg: dict[str, Any] = {
            "sport": str(item.get("sport") or "").strip(),
            "player": player,
            "prop_type": prop,
            "direction": direction,
            "line": line,
            "pick_type": pick,
            "standard_line": std,
        }
        try:
            if line is not None and std is not None:
                dist = abs(float(line) - float(std))
                if dist >= 0.25:
                    leg["line_distance"] = round(dist, 2)
        except (TypeError, ValueError):
            pass
        out.append(leg)
    return out


def _n_correct_from_power_slip(slip: dict, n_legs: int) -> dict[int, float]:
    table: dict[int, float] = {}
    hits = slip.get("min_guarantee_hits_required")
    pay = slip.get("min_guarantee_payout")
    try:
        if hits is not None and pay is not None:
            table[int(hits)] = float(pay)
    except (TypeError, ValueError):
        pass
    if not table and pay is not None and n_legs >= 2:
        try:
            table[int(n_legs)] = float(pay)
        except (TypeError, ValueError):
            pass
    return table


def capture_from_projections_url(
    url: str,
    legs: list[dict] | None = None,
    *,
    cdp_url: str = DEFAULT_CDP,
    date_str: str = "",
    product: str = "Power",
    sync_live: bool = True,
) -> dict[str, Any]:
    """Navigate CDP Chrome to deep-link URL and read Power N-correct."""
    import collect_payout_data as cpd

    url_s = str(url or "").strip()
    if not url_s or "prizepicks.com" not in urlparse(url_s).netloc.lower():
        return {"ok": False, "error": "Need a PrizePicks projections URL."}
    legs_n = _norm_legs(legs)
    n_legs = len(legs_n) or 0
    day = str(date_str or "").strip()[:10] or datetime.now().strftime("%Y-%m-%d")
    product_s = "Flex" if "flex" in str(product or "").lower() else "Power"

    p, browser, context, page = cpd.connect_existing_browser(cdp_url)
    power_slip: dict[str, Any] = {}
    flex_slip: dict[str, Any] = {}
    try:
        print(f"[open-slip-quote] goto {url_s}", flush=True)
        page.goto(url_s, wait_until="domcontentloaded", timeout=45_000)
        page.wait_for_timeout(3500)
        frame = cpd.find_prizepicks_frame(page)
        try:
            cpd.dismiss_modal(frame, page)
        except Exception:
            pass
        power_slip = cpd.read_slip(frame, n_legs=n_legs or None, ticket_type="power") or {}
        if product_s == "Flex" or True:
            try:
                flex_slip = cpd.read_slip(frame, n_legs=n_legs or None, ticket_type="flex") or {}
            except Exception:
                flex_slip = {}
    finally:
        try:
            browser.close()
        except Exception:
            pass
        try:
            p.stop()
        except Exception:
            pass

    if not power_slip.get("has_slip"):
        return {
            "ok": False,
            "error": "PrizePicks slip not found in CDP Chrome — open debug Chrome on 9222 and retry.",
            "raw": (power_slip.get("raw_slip_section") or "")[:400],
        }

    n_sel = int(power_slip.get("n_selected") or n_legs or 0)
    if n_legs <= 0:
        n_legs = n_sel
    n_correct = _n_correct_from_power_slip(power_slip, n_legs)
    if not n_correct:
        return {
            "ok": False,
            "error": "Could not parse N-correct / To Win (ignored 1st place).",
            "raw": (power_slip.get("raw_slip_section") or "")[:400],
        }

    power_x = float(next(iter(n_correct.values())))
    flex_ladder: dict[str, float] = {}
    for hits_s, pay_s in flex_slip.get("flex_correct_pays") or []:
        try:
            flex_ladder[str(int(hits_s))] = float(pay_s)
        except (TypeError, ValueError):
            continue

    try:
        from utils.n_correct_payout import composition_from_legs, goblin_delta_sig

        n_s, n_g, n = composition_from_legs(legs_n) if legs_n else (0, n_legs, n_legs)
        delta_sig = goblin_delta_sig(legs_n) if legs_n else ""
    except Exception:
        n_s, n_g, n = 0, n_legs, n_legs
        delta_sig = ""

    tid = f"{day}|OPEN_SLIP|{n_s}S+{n_g}G|{abs(hash(url_s)) % 10_000_000}"
    rec = {
        "status": "ok",
        "ticket_id": tid,
        "captured_at": _now(),
        "source": "live_cdp",
        "legs": legs_n,
        "n_legs": n or n_legs,
        "power_min_x": power_x,
        "min_x": power_x,
        "flex_n_correct": {int(k): float(v) for k, v in flex_ladder.items()} if flex_ladder else {},
        "leg_composition": f"{n_s}S+{n_g}G+0D",
        "goblin_deltas": delta_sig.split("+") if delta_sig else [],
        "goblin_delta_sig": delta_sig,
        "observe_path": "open_slip_button",
    }

    sync_info: dict[str, Any] = {}
    if sync_live:
        try:
            sync_info = cpd.sync_captures_to_payout_ladder_live(
                [rec], date_str=day, allow_tipped=True
            )
        except Exception as exc:
            sync_info = {"error": str(exc)}

    try:
        QUOTE_JSONL.parent.mkdir(parents=True, exist_ok=True)
        row = {
            "captured_at": _now(),
            "source": "open_slip_cdp",
            "slate_date": day,
            "product": product_s,
            "n_legs": n or n_legs,
            "n_s": n_s,
            "n_g": n_g,
            "composition": f"{n_s}S+{n_g}G",
            "goblin_delta_sig": delta_sig,
            "n_correct": {str(k): float(v) for k, v in sorted(n_correct.items())},
            "power_payout_x": power_x,
            "url": url_s,
            "ticket_id": tid,
        }
        with QUOTE_JSONL.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    except Exception:
        pass

    return {
        "ok": True,
        "n_correct": {str(k): float(v) for k, v in sorted(n_correct.items())},
        "power_payout_x": power_x,
        "flex_n_correct": flex_ladder,
        "goblin_delta_sig": delta_sig,
        "composition": f"{n_s}S+{n_g}G",
        "n_legs": n or n_legs,
        "product": product_s,
        "source": "live_cdp",
        "ticket_id": tid,
        "sync": sync_info,
        "note": f"CDP Power {n or n_legs}-correct {power_x}x · Δ {delta_sig or '—'}",
    }


def _serve(port: int, cdp_url: str) -> None:
    class Handler(BaseHTTPRequestHandler):
        def _cors(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")

        def do_OPTIONS(self) -> None:  # noqa: N802
            self.send_response(204)
            self._cors()
            self.end_headers()

        def do_POST(self) -> None:  # noqa: N802
            if self.path.rstrip("/") not in {"/quote", "/api/payout/cdp-quote"}:
                self.send_response(404)
                self._cors()
                self.end_headers()
                return
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b"{}"
            try:
                payload = json.loads(raw.decode("utf-8") or "{}")
            except json.JSONDecodeError:
                payload = {}
            try:
                result = capture_from_projections_url(
                    str(payload.get("url") or ""),
                    payload.get("legs") if isinstance(payload.get("legs"), list) else [],
                    cdp_url=cdp_url,
                    date_str=str(payload.get("slate_date") or payload.get("date") or ""),
                    product=str(payload.get("product") or "Power"),
                )
                code = 200 if result.get("ok") else 502
            except Exception as exc:
                result = {"ok": False, "error": str(exc)}
                code = 500
            body = json.dumps(result).encode("utf-8")
            self.send_response(code)
            self._cors()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt: str, *args: Any) -> None:
            sys.stderr.write("[open-slip-quote] " + (fmt % args) + "\n")

    httpd = ThreadingHTTPServer(("127.0.0.1", int(port)), Handler)
    print(f"[open-slip-quote] listening on http://127.0.0.1:{port}/quote (CDP {cdp_url})", flush=True)
    httpd.serve_forever()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--url", default="", help="PrizePicks ?projections= URL")
    ap.add_argument("--legs-json", default="", help="Optional legs JSON file or inline JSON")
    ap.add_argument("--date", default="", help="Slate date YYYY-MM-DD")
    ap.add_argument("--cdp-url", default=DEFAULT_CDP)
    ap.add_argument("--serve", action="store_true", help="Run local CORS quote server for the website button")
    ap.add_argument("--port", type=int, default=8765)
    args = ap.parse_args()
    if args.serve:
        _serve(args.port, args.cdp_url)
        return 0
    legs: list[dict] = []
    raw_legs = str(args.legs_json or "").strip()
    if raw_legs:
        path = Path(raw_legs)
        text = path.read_text(encoding="utf-8") if path.is_file() else raw_legs
        parsed = json.loads(text)
        if isinstance(parsed, list):
            legs = [x for x in parsed if isinstance(x, dict)]
    out = capture_from_projections_url(
        args.url, legs, cdp_url=args.cdp_url, date_str=args.date
    )
    print(json.dumps(out, indent=2))
    return 0 if out.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
