/* Shared Game Lines board (info-only). Mounts into #game-lines-board. */
(function initGameLinesBoard() {
  const ROOT_ID = "game-lines-board";
  const SPORTS = ["NBA", "CFB", "NHL", "NFL"];
  let data = null;
  let sport = "NBA";

  function root() {
    return document.getElementById(ROOT_ID);
  }
  function el(id) {
    const r = root();
    return r ? r.querySelector("#" + id) || document.getElementById(id) : document.getElementById(id);
  }

  function fmt(n, d) {
    if (n == null || Number.isNaN(n)) return "—";
    const x = Number(n);
    return x > 0 ? "+" + x.toFixed(d) : x.toFixed(d);
  }
  function pct(n) {
    if (n == null || Number.isNaN(n)) return "—";
    return Number(n).toFixed(1) + "%";
  }
  function ml(n) {
    if (n == null || Number.isNaN(n)) return "—";
    const x = Math.round(Number(n));
    return x > 0 ? "+" + x : String(x);
  }
  function diffClass(n) {
    if (n == null || Number.isNaN(n)) return "";
    return Number(n) > 0 ? "gl-diff-pos" : Number(n) < 0 ? "gl-diff-neg" : "";
  }
  function when(iso) {
    if (!iso) return "";
    try {
      const dt = new Date(iso);
      return dt.toLocaleString(undefined, { weekday: "short", hour: "numeric", minute: "2-digit" });
    } catch (_e) {
      return "";
    }
  }
  function btLine(sp) {
    const bt = (((data || {}).sports || {})[sp] || {}).backtest;
    if (!bt) return "";
    const m = (bt.markets || {}).spread || {};
    const t = (bt.markets || {}).total || {};
    const w = (bt.markets || {}).moneyline || {};
    return (
      "Holdout record vs close (all games): spread " +
      (m.n ? (100 * m.win_rate).toFixed(1) + "% / ROI " + (100 * m.roi).toFixed(1) + "%" : "—") +
      ", total " +
      (t.n ? (100 * t.win_rate).toFixed(1) + "% / ROI " + (100 * t.roi).toFixed(1) + "%" : "—") +
      ", ML " +
      (w.n ? (100 * w.win_rate).toFixed(1) + "% / ROI " + (100 * w.roi).toFixed(1) + "%" : "—") +
      ". Model margin MAE " +
      bt.model_margin_mae +
      " vs line " +
      bt.line_margin_mae +
      "."
    );
  }

  function renderTabs() {
    const host = el("gl-tabs");
    if (!host) return;
    host.innerHTML = "";
    SPORTS.forEach((s) => {
      const n = ((((data || {}).sports || {})[s] || {}).games || []).length;
      const b = document.createElement("button");
      b.type = "button";
      b.className = "gl-tab" + (s === sport ? " active" : "");
      b.textContent = s + " (" + n + ")";
      b.addEventListener("click", () => {
        sport = s;
        render();
      });
      host.appendChild(b);
    });
  }

  function render() {
    if (!root()) return;
    renderTabs();
    const block = ((data || {}).sports || {})[sport] || {};
    const games = block.games || [];
    const meta = el("gl-meta");
    const bt = el("gl-bt");
    const note = el("gl-note");
    if (meta) {
      meta.textContent =
        (data && data.date ? "Slate " + data.date : "—") +
        (data && data.generated_at ? " · updated " + data.generated_at : "") +
        " · " +
        games.length +
        " games";
    }
    if (bt) bt.textContent = btLine(sport);
    if (note && !String(note.textContent || "").trim() && data && data.note) note.textContent = data.note;
    const body = el("gl-body");
    const empty = el("gl-empty");
    if (!body) return;
    body.innerHTML = "";
    if (empty) empty.hidden = games.length > 0;
    games.forEach((g) => {
      const m = g.market || {};
      const mo = g.model || {};
      const d = g.model_minus_market || {};
      const tr = document.createElement("tr");
      tr.innerHTML =
        `<td><span class="gl-match">${g.away || "?"} @ ${g.home || "?"}</span>` +
        `<span class="gl-sub">${when(g.start_utc)}${g.provider ? " · " + g.provider : ""}</span></td>` +
        `<td>${fmt(m.home_spread, 1)} <span class="gl-sub">${ml(m.home_spread_price)}</span></td>` +
        `<td class="${diffClass(d.spread_pts)}">${fmt(mo.home_spread_equiv, 1)}` +
        `<span class="gl-sub">Δ ${fmt(d.spread_pts, 1)}</span></td>` +
        `<td>${fmt(m.total, 1)} <span class="gl-sub">o ${ml(m.over_price)} / u ${ml(m.under_price)}</span></td>` +
        `<td class="${diffClass(d.total_pts)}">${fmt(mo.total, 1)}` +
        `<span class="gl-sub">Δ ${fmt(d.total_pts, 1)}</span></td>` +
        `<td>${ml(m.away_ml)} / ${ml(m.home_ml)}` +
        `<span class="gl-sub">home ${pct(m.home_win_pct_no_vig)}</span></td>` +
        `<td class="${diffClass(d.home_win_pct)}">${pct(mo.home_win_pct)}` +
        `<span class="gl-sub">Δ ${fmt(d.home_win_pct, 1)} pp</span></td>`;
      body.appendChild(tr);
    });
  }

  async function load() {
    const urls = ["/api/game-lines", "/game_lines_latest.json", "game_lines_latest.json"];
    let lastErr = null;
    for (const url of urls) {
      try {
        const res = await fetch(url, { cache: "no-store" });
        if (!res.ok) continue;
        const j = await res.json();
        if (j && (j.sports || j.ok !== false)) {
          data = j;
          if (SPORTS.indexOf(sport) < 0 || !((((j.sports || {})[sport] || {}).games || []).length)) {
            sport = SPORTS.find((s) => ((((j.sports || {})[s] || {}).games || []).length)) || "NBA";
          }
          render();
          return;
        }
      } catch (e) {
        lastErr = e;
      }
    }
    const meta = el("gl-meta");
    if (meta) meta.textContent = "Failed to load game lines" + (lastErr ? ": " + lastErr : "");
  }

  function openFromHash() {
    if (String(location.hash || "") !== "#game-lines-cat") return;
    const det = document.getElementById("game-lines-cat");
    if (!det) return;
    det.open = true;
    try {
      det.scrollIntoView({ behavior: "smooth", block: "start" });
    } catch (_e) {
      try {
        det.scrollIntoView(true);
      } catch (_e2) {}
    }
  }

  function boot() {
    if (!root()) return;
    load();
    openFromHash();
    window.addEventListener("hashchange", openFromHash);
  }

  window.GameLinesBoard = { reload: load, render: render };
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", boot);
  else boot();
})();
