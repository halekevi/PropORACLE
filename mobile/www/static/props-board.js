/* Props Board — config/props_board.json + /api/slate-sport; missing cells = n/a */
(function initPropsBoard() {
  const NA = "n/a";
  const PP_BOARD = "https://app.prizepicks.com/board";
  const PP_ENTRY = "https://app.prizepicks.com/";
  const state = {
    cfg: null,
    sport: "nba",
    tab: "Goblin",
    side: "", // "" | OVER | UNDER
    groupIdx: 0,
    rows: [],
    sortKey: "gap",
    sortDir: "desc",
    selected: new Set(),
    rowByKey: {},
  };

  const SORT_LABELS = {
    side: "Side",
    player: "Player",
    team: "Team",
    prop: "Prop",
    line: "Line",
    proj: "Proj",
    l5_avg: "L5",
    gap: "Gap",
    sd: "SD",
    season: "Sea",
    l10: "L10",
    l20: "L20",
    games_played: "GP",
  };

  function activeSportKeys() {
    const fromHome = window.HOME_ACTIVE_SPORTS;
    if (fromHome && typeof fromHome.forEach === "function") {
      return [...fromHome].map((s) => String(s).toLowerCase());
    }
    return Object.keys((state.cfg && state.cfg.sports) || {});
  }

  function num(v) {
    if (v == null || v === "") return null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  }

  function fmt2(v) {
    const n = num(v);
    return n == null ? NA : n.toFixed(2);
  }

  function sideOf(r) {
    return String(r.dir || r.direction || r.side || "").trim().toUpperCase() || NA;
  }

  function pickTypeOf(r) {
    return String(r.pick_type || "").trim().toLowerCase();
  }

  function rowKey(r) {
    return [
      String(r.player || "").trim().toLowerCase(),
      String(r.prop || r.prop_type || "").trim().toLowerCase(),
      String(r.line ?? ""),
      sideOf(r),
      pickTypeOf(r),
      String(r.sport || state.sport || "").toLowerCase(),
    ].join("|");
  }

  function hitsFrac(r, window) {
    // CFB seasons are ~16 games — L20 is permanently n/a (use prior-year for averages).
    const neverL20 = new Set((state.cfg && state.cfg.l20_never) || ["cfb", "cfb1h"]);
    if (window === "l20" && neverL20.has(String(state.sport || "").toLowerCase())) {
      return null;
    }
    const side = sideOf(r);
    const over = num(r[window + "_over"] != null ? r[window + "_over"] : r["last" + window.slice(1) + "_over"]);
    const under = num(r[window + "_under"] != null ? r[window + "_under"] : r["last" + window.slice(1) + "_under"]);
    const gp = num(r[window + "_games_played"]) || (over != null && under != null ? over + under : null);
    let hits = null;
    if (side === "OVER") hits = over;
    else if (side === "UNDER") hits = under;
    else hits = over;
    if (hits == null || gp == null) return null;
    return { hits, gp, text: Math.round(hits) + "/" + Math.round(gp), rate: gp > 0 ? hits / gp : null };
  }

  function l5Hits(r) {
    const side = sideOf(r);
    const over = num(r.l5_over != null ? r.l5_over : r.last5_over);
    const under = num(r.l5_under != null ? r.l5_under : r.last5_under);
    if (side === "UNDER") return under;
    return over;
  }

  function gamesPlayed(r) {
    // Season GP first — never fall back to L10 sample size when Sea/intel GP exists.
    return (
      num(r.season_n) ||
      num(r.intel_season_games) ||
      num(r.GP) ||
      num(r.gp) ||
      num(r.games_played) ||
      num(r.l10_games_played) ||
      num(r.distribution_n) ||
      num(r.l5_games_played)
    );
  }

  /**
   * Season hit% vs tonight's line = hits / current-season games for this prop.
   * Never derived from L5/L10/L20 windows or a truncated g1..g10 tape.
   */
  function seasonHits(r) {
    const side = sideOf(r);
    let n = num(r.season_n);
    let overH = num(r.season_over_hits);
    let underH = num(r.season_under_hits);
    let pctOver = num(r.season_hit_pct_over);
    let pctUnder = num(r.season_hit_pct_under);

    const intelN = num(r.intel_season_games);
    let intelPct = num(r.intel_season_hit_rate);
    if (intelPct != null && intelPct <= 1) intelPct *= 100;

    // Prefer explicit season fields; else current-season intel (OVER%).
    if ((n == null || n <= 0) && intelN != null && intelN > 0 && intelPct != null) {
      n = intelN;
      overH = Math.round((intelPct / 100) * n);
      underH = Math.max(0, Math.round(n) - Math.round(overH));
      pctOver = intelPct;
      pctUnder = n > 0 ? (100 * underH) / n : null;
    } else if (pctOver == null && intelPct != null) {
      pctOver = intelPct;
    }

    if (n != null && n > 0 && (overH != null || pctOver != null)) {
      const hits =
        side === "UNDER"
          ? underH != null
            ? underH
            : pctUnder != null
              ? (pctUnder / 100) * n
              : n - (overH != null ? overH : (pctOver / 100) * n)
          : overH != null
            ? overH
            : (pctOver / 100) * n;
      const pct =
        side === "UNDER"
          ? pctUnder != null
            ? pctUnder
            : (100 * hits) / n
          : pctOver != null
            ? pctOver
            : (100 * hits) / n;
      return {
        hits,
        gp: n,
        pct: Math.round(pct * 10) / 10,
        text: Math.round(hits) + "/" + Math.round(n),
        title:
          (side === "UNDER" ? "UNDER" : "OVER") +
          " " +
          Math.round(pct * 10) / 10 +
          "% vs line across " +
          Math.round(n) +
          " season games",
      };
    }
    // No season sample — leave Sea blank (do not fake it from L10/g1..g10).
    return null;
  }

  /** Play-side cover: OVER = L5−line, UNDER = line−L5. Positive = clearing the play. */
  function gapOf(r) {
    const line = num(r.line);
    const l5 = num(r.l5_avg);
    if (line == null || l5 == null) return num(r.avg_vs_line);
    const side = sideOf(r);
    if (side === "UNDER") return line - l5;
    if (side === "OVER") return l5 - line;
    return l5 - line;
  }

  /** Model projected stat for this prop (same idea as projectedStatForPick). */
  function projOf(r) {
    const line = num(r.line);
    const tryProj = (raw) => {
      const pj = num(raw);
      if (pj == null) return null;
      if (pj === 0 && line != null && line >= 2) return null;
      return pj;
    };
    // Prefer matchup-adjusted µ, then rate×minutes, then blend projection.
    let pj = tryProj(r.projection_with_matchup);
    if (pj == null) pj = tryProj(r.proj_mu);
    if (pj == null && typeof window.projectedStatForPick === "function") {
      pj = tryProj(window.projectedStatForPick(r));
    }
    if (pj == null) pj = tryProj(r.projection ?? r.proj ?? r.Projected);
    if (pj == null) pj = tryProj(r.standard_projection);
    if (pj != null) return pj;
    const edge = num(r.edge);
    if (line != null && edge != null) return line + edge;
    return null;
  }

  function propAllowed(prop, group) {
    if (!group || !Array.isArray(group.props) || !group.props.length) return true;
    const want = new Set(group.props.map((p) => String(p).toLowerCase()));
    return want.has(String(prop || "").toLowerCase());
  }

  function sortValue(r, key) {
    switch (key) {
      case "side":
        return sideOf(r);
      case "player":
        return String(r.player || "").toLowerCase();
      case "team":
        return String(r.team || "").toLowerCase();
      case "prop":
        return String(r.prop || r.prop_type || "").toLowerCase();
      case "line":
        return num(r.line);
      case "proj":
        return projOf(r);
      case "l5_avg":
        return num(r.l5_avg);
      case "gap":
        return gapOf(r);
      case "sd":
        return num(r.sd);
      case "season": {
        const h = seasonHits(r);
        if (!h || h.pct == null) return null;
        return h.pct;
      }
      case "l10": {
        const h = hitsFrac(r, "l10");
        return h ? h.rate : null;
      }
      case "l20": {
        const h = hitsFrac(r, "l20");
        return h ? h.rate : null;
      }
      case "games_played":
        return gamesPlayed(r);
      default:
        return null;
    }
  }

  function cmpSort(a, b) {
    const key = state.sortKey || "gap";
    const va = sortValue(a, key);
    const vb = sortValue(b, key);
    const aMiss = va == null || va === "";
    const bMiss = vb == null || vb === "";
    if (aMiss !== bMiss) return aMiss ? 1 : -1;
    let primary = 0;
    if (typeof va === "number" && typeof vb === "number") {
      primary = va - vb;
    } else {
      primary = String(va).localeCompare(String(vb), undefined, { sensitivity: "base" });
    }
    if (primary !== 0) {
      return state.sortDir === "asc" ? primary : -primary;
    }
    // Tie-break: Gap desc magnitude, then SD asc, then player.
    if (key !== "gap") {
      const ga = gapOf(a);
      const gb = gapOf(b);
      if (ga != null && gb != null && ga !== gb) return gb - ga;
    }
    if (key !== "sd") {
      const sa = num(a.sd);
      const sb = num(b.sd);
      if (sa != null && sb != null && sa !== sb) return sa - sb;
    }
    return String(a.player || "").localeCompare(String(b.player || ""));
  }

  function fillSportSelect() {
    const sel = document.getElementById("pb-sport");
    if (!sel || !state.cfg) return;
    const keys = activeSportKeys().filter((k) => state.cfg.sports[k]);
    const order = Object.keys(state.cfg.sports);
    const sorted = order.filter((k) => keys.includes(k));
    for (const k of keys) if (!sorted.includes(k)) sorted.push(k);
    sel.innerHTML = sorted.map((k) => `<option value="${k}">${k.toUpperCase()}</option>`).join("");
    if (!sorted.includes(state.sport)) state.sport = sorted[0] || "nba";
    sel.value = state.sport;
  }

  function fillGroups() {
    const host = document.getElementById("pb-groups");
    if (!host || !state.cfg) return;
    const sportCfg = state.cfg.sports[state.sport] || {};
    const groups = sportCfg.groups || [{ name: "All props", props: sportCfg.props_catalog || [] }];
    if (state.groupIdx >= groups.length) state.groupIdx = 0;
    host.innerHTML = groups
      .map(
        (g, i) =>
          `<button type="button" class="pb-group slate-filter-btn${i === state.groupIdx ? " active on" : ""}" data-gi="${i}">${g.name}</button>`
      )
      .join("");
    host.querySelectorAll(".pb-group").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.groupIdx = Number(btn.getAttribute("data-gi") || 0);
        fillGroups();
        render();
      });
    });
  }

  function syncSideButtons() {
    document.querySelectorAll("#props-board .pb-side").forEach((btn) => {
      const side = String(btn.getAttribute("data-side") || "").toUpperCase();
      const on = state.side === side;
      btn.classList.toggle("active", on);
      btn.classList.toggle("on", on);
    });
  }

  function updateSortHeaders() {
    document.querySelectorAll("#props-board th[data-sort]").forEach((th) => {
      const key = th.getAttribute("data-sort");
      const label = SORT_LABELS[key] || key;
      const active = key === state.sortKey;
      const arrow = active ? (state.sortDir === "asc" ? " ▲" : " ▼") : "";
      th.textContent = label + arrow;
      th.setAttribute("aria-sort", active ? (state.sortDir === "asc" ? "ascending" : "descending") : "none");
      th.title = active
        ? `Sorted ${state.sortDir === "asc" ? "ascending" : "descending"} — click to reverse`
        : `Sort by ${label}`;
      th.classList.toggle("pb-sort-active", active);
    });
  }

  async function fetchSportRows(sport) {
    const res = await fetch("/api/slate-sport/" + encodeURIComponent(sport), { cache: "no-store" });
    if (!res.ok) return [];
    const payload = await res.json();
    const sports = payload.sports || payload;
    let rows = sports[sport] || payload.rows || [];
    if (!Array.isArray(rows) && sports && typeof sports === "object") {
      rows = sports[sport] || [];
    }
    return Array.isArray(rows) ? rows : [];
  }

  function rowsHaveProjectionIds(rows) {
    if (!Array.isArray(rows) || !rows.length) return false;
    let seen = 0;
    for (const r of rows) {
      if (projectionIdOf(r)) {
        seen += 1;
        if (seen >= 3) return true;
      }
    }
    return seen > 0 && seen >= Math.min(3, rows.length);
  }

  async function loadRows(opts) {
    const force = !!(opts && opts.force);
    const sport = state.sport;
    let rows = [];
    // Always prefer a fresh API payload for PrizePicks deep links. Home SLATE_DATA
    // can be an older in-memory load from before projection IDs were backfilled.
    try {
      rows = await fetchSportRows(sport);
    } catch (_e) {
      rows = [];
    }
    if (!rows.length || (!force && !rowsHaveProjectionIds(rows))) {
      try {
        if (typeof ensureSlateSportLoaded === "function") {
          await ensureSlateSportLoaded(sport);
        } else if (typeof loadSlateSport === "function") {
          await Promise.resolve(loadSlateSport(sport));
        }
      } catch (_e) {}
      const fallback = (window.SLATE_DATA && window.SLATE_DATA[sport]) || [];
      if ((!rows.length && fallback.length) || (fallback.length && rowsHaveProjectionIds(fallback) && !rowsHaveProjectionIds(rows))) {
        rows = fallback;
      }
    }
    state.rows = Array.isArray(rows) ? rows : [];
    if (window.SLATE_DATA && state.rows.length && rowsHaveProjectionIds(state.rows)) {
      window.SLATE_DATA[sport] = state.rows;
    }
  }

  function filtered() {
    const sportCfg = (state.cfg && state.cfg.sports[state.sport]) || {};
    const groups = sportCfg.groups || [{ name: "All", props: sportCfg.props_catalog || [] }];
    const group = groups[state.groupIdx] || groups[0];
    const tab = String(state.tab || "").toLowerCase();
    const want5 = document.getElementById("pb-l5-5")?.checked;
    const want4 = document.getElementById("pb-l5-4")?.checked;
    const wantL10_8 = document.getElementById("pb-l10-8")?.checked;
    const wantL10_10 = document.getElementById("pb-l10-10")?.checked;
    const out = [];
    for (const r of state.rows) {
      if (pickTypeOf(r) !== tab) continue;
      if (!propAllowed(r.prop || r.prop_type, group)) continue;
      if (state.side && sideOf(r) !== state.side) continue;
      const l5 = l5Hits(r);
      if (want5 || want4) {
        let ok = false;
        if (want5 && l5 != null && Math.round(l5) === 5) ok = true;
        if (want4 && l5 != null && Math.round(l5) === 4) ok = true;
        if (!ok) continue;
      }
      if (wantL10_8 || wantL10_10) {
        const l10 = hitsFrac(r, "l10");
        let okL10 = false;
        if (wantL10_8 && l10 && l10.hits != null && Math.round(l10.hits) >= 8) okL10 = true;
        if (wantL10_10 && l10 && l10.hits != null && Math.round(l10.hits) === 10) okL10 = true;
        if (!okL10) continue;
      }
      const keyed = { ...r, sport: r.sport || state.sport };
      out.push(keyed);
    }
    if (document.getElementById("pb-lowest-goblin")?.checked && tab === "goblin") {
      const best = new Map();
      const kept = [];
      for (const r of out) {
        const line = num(r.line);
        if (line == null) {
          kept.push(r);
          continue;
        }
        const key = `${String(r.player || "")}|${String(r.prop || r.prop_type || "").toLowerCase()}|${sideOf(r)}`;
        const prev = best.get(key);
        if (!prev) {
          best.set(key, r);
          continue;
        }
        const prevLine = num(prev.line);
        const gap = gapOf(r);
        const prevGap = gapOf(prev);
        if (prevLine == null || line < prevLine || (line === prevLine && (gap == null ? -Infinity : gap) > (prevGap == null ? -Infinity : prevGap))) {
          best.set(key, r);
        }
      }
      out.length = 0;
      for (const r of best.values()) out.push(r);
      for (const r of kept) out.push(r);
    }
    const multi = new Set();
    const byPlayer = {};
    for (const r of out) {
      const p = String(r.player || "");
      byPlayer[p] = (byPlayer[p] || 0) + 1;
    }
    for (const [p, n] of Object.entries(byPlayer)) if (n > 1) multi.add(p);

    out.sort(cmpSort);
    return { rows: out, multi };
  }

  function selectedRows() {
    const out = [];
    for (const k of state.selected) {
      const r = state.rowByKey[k];
      if (r) out.push(r);
    }
    return out;
  }

  function updateActionBar(visibleRows) {
    const n = state.selected.size;
    const countEl = document.getElementById("pb-sel-count");
    if (countEl) countEl.textContent = n ? `${n} selected` : "";
    const addBtn = document.getElementById("pb-add-slip");
    const copyBtn = document.getElementById("pb-copy-pp");
    const openBtn = document.getElementById("pb-open-pp");
    if (addBtn) addBtn.disabled = n === 0;
    if (copyBtn) copyBtn.disabled = n === 0;
    if (openBtn) openBtn.disabled = n === 0;
    const master = document.getElementById("pb-check-all");
    if (master) {
      const keys = visibleRows.map(rowKey);
      const allOn = keys.length > 0 && keys.every((k) => state.selected.has(k));
      const someOn = keys.some((k) => state.selected.has(k));
      master.checked = allOn;
      master.indeterminate = someOn && !allOn;
    }
  }

  function formatLegLine(r) {
    const side = sideOf(r);
    const line = r.line == null ? "" : r.line;
    const prop = r.prop || r.prop_type || "";
    const pick = r.pick_type || state.tab || "";
    return `${r.player} · ${side} ${line} ${prop}${pick ? " · " + pick : ""}`;
  }

  function projectionIdOf(r) {
    const raw = r.pp_projection_id != null ? r.pp_projection_id : r.projection_id;
    if (raw == null || raw === "") return null;
    const n = Number(raw);
    if (Number.isFinite(n) && n > 0) return String(Math.trunc(n));
    const s = String(raw).trim();
    return s && s.toLowerCase() !== "nan" ? s : null;
  }

  function lineToken(v) {
    const n = num(v);
    if (n == null) return "";
    return Number.isInteger(n) ? String(n) : String(n);
  }

  /** PrizePicks share/entry URL: ?projections={id}-o|{u}-{line}, comma-joined. */
  function buildPrizePicksSlipUrl(rows) {
    const parts = [];
    const missing = [];
    for (const r of rows) {
      const pid = projectionIdOf(r);
      const line = lineToken(r.line);
      const side = sideOf(r);
      if (!pid || !line || (side !== "OVER" && side !== "UNDER")) {
        missing.push(formatLegLine(r));
        continue;
      }
      const ou = side === "UNDER" ? "u" : "o";
      parts.push(`${pid}-${ou}-${line}`);
    }
    if (!parts.length) {
      return { url: null, missing, parts: [] };
    }
    return {
      url: PP_ENTRY + "?projections=" + parts.join(","),
      missing,
      parts,
    };
  }

  function setActionMsg(msg, ok) {
    const el = document.getElementById("pb-action-msg");
    if (!el) return;
    el.textContent = msg || "";
    el.classList.toggle("ok", !!ok);
    el.classList.toggle("err", msg && !ok);
  }

  function addSelectedToSlip() {
    const rows = selectedRows();
    if (!rows.length) {
      setActionMsg("Select at least one prop first.", false);
      return;
    }
    if (!window.MySlip || typeof MySlip.addPick !== "function") {
      setActionMsg("Manual slip is not loaded on this page.", false);
      return;
    }
    for (const r of rows) {
      MySlip.addPick({
        sport: r.sport || state.sport,
        player: r.player,
        prop: r.prop || r.prop_type,
        prop_type: r.prop || r.prop_type,
        dir: sideOf(r),
        direction: sideOf(r),
        line: r.line,
        pick: r.pick_type || state.tab,
        pick_type: r.pick_type || state.tab,
        standard_line: r.standard_line,
      });
    }
    setActionMsg(
      `Sent ${rows.length} leg${rows.length === 1 ? "" : "s"} to Manual slip — confirm N-correct, then Log Manual ticket (Tickets + Grades).`,
      true
    );
    if (typeof MySlip.render === "function") MySlip.render();
  }

  async function copySelectedForPp() {
    const rows = selectedRows();
    if (!rows.length) {
      setActionMsg("Select at least one prop first.", false);
      return;
    }
    const text = rows.map(formatLegLine).join("\n");
    try {
      await navigator.clipboard.writeText(text);
      setActionMsg(`Copied ${rows.length} leg${rows.length === 1 ? "" : "s"} — paste into notes while you build on PrizePicks.`, true);
    } catch (_e) {
      setActionMsg("Clipboard blocked — use Add to My slip instead.", false);
    }
  }

  function legsPayloadFromRows(rows) {
    return rows.map(function (r) {
      return {
        sport: r.sport || state.sport,
        player: r.player,
        prop_type: r.prop || r.prop_type,
        direction: sideOf(r),
        line: r.line,
        pick_type: r.pick_type || state.tab,
        standard_line: r.standard_line,
      };
    });
  }

  function boardSlateDate() {
    if (window.MySlip && typeof window.MySlip.slateDate === "function") {
      return window.MySlip.slateDate();
    }
    return new Date().toISOString().slice(0, 10);
  }

  async function fetchCdpQuote(payload) {
    const endpoints = [
      "http://127.0.0.1:8765/quote",
      "/api/payout/cdp-quote",
    ];
    let lastErr = "";
    for (let i = 0; i < endpoints.length; i++) {
      try {
        const res = await fetch(endpoints[i], {
          method: "POST",
          credentials: endpoints[i].startsWith("http") ? "omit" : "same-origin",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        const data = await res.json().catch(function () { return null; });
        if (data && data.ok) return data;
        if (data && data.error) lastErr = String(data.error);
      } catch (e) {
        lastErr = String((e && e.message) || e || "network");
      }
    }
    return { ok: false, error: lastErr || "cdp_quote_failed" };
  }

  async function openPrizePicksSlip() {
    let rows = selectedRows();
    if (!rows.length) {
      setActionMsg("Select at least one prop first.", false);
      return;
    }
    if (rows.length > 6) {
      setActionMsg("PrizePicks max is 6 legs — deselect some first.", false);
      return;
    }
    let built = buildPrizePicksSlipUrl(rows);
    if (!built.url) {
      setActionMsg("Refreshing slate for PrizePicks IDs…", true);
      try {
        await loadRows({ force: true });
        render();
        rows = selectedRows();
        built = buildPrizePicksSlipUrl(rows);
      } catch (_e) {}
    }
    if (!built.url) {
      setActionMsg(
        "Missing PrizePicks projection IDs on these rows (slate needs a refresh with IDs). Use Copy / My slip for now.",
        false
      );
      return;
    }
    // Also seed Manual slip so Log Manual / live track have the same legs.
    if (window.MySlip && typeof window.MySlip.addPick === "function") {
      for (const r of rows) {
        window.MySlip.addPick({
          sport: r.sport || state.sport,
          player: r.player,
          prop: r.prop || r.prop_type,
          prop_type: r.prop || r.prop_type,
          dir: sideOf(r),
          direction: sideOf(r),
          line: r.line,
          pick: r.pick_type || state.tab,
          pick_type: r.pick_type || state.tab,
          standard_line: r.standard_line,
        });
      }
    }
    window.open(built.url, "_blank", "noopener,noreferrer");
    const missNote = built.missing.length
      ? ` Skipped ${built.missing.length} without an ID.`
      : "";
    setActionMsg(
      `Opened PrizePicks (${built.parts.length} legs). Scraping N-correct via local Chrome CDP…${missNote}`,
      true
    );
    const quote = await fetchCdpQuote({
      url: built.url,
      legs: legsPayloadFromRows(rows),
      slate_date: boardSlateDate(),
      product: "Power",
    });
    if (quote && quote.ok) {
      if (window.MySlip && typeof window.MySlip.applyQuote === "function") {
        window.MySlip.applyQuote(quote.n_correct, quote.product || "Power");
      }
      const x = quote.power_payout_x != null ? quote.power_payout_x : "";
      const d = quote.goblin_delta_sig ? ` · Δ ${quote.goblin_delta_sig}` : "";
      setActionMsg(
        `Opened PP + captured Power ${x}x${d}. Confirm on Manual slip → Log Manual ticket.`,
        true
      );
      return;
    }
    const err = (quote && quote.error) || "cdp_unavailable";
    setActionMsg(
      `Opened PP, but payout scrape failed (${err}). Keep local helper running: py -3.14 scripts\\open_slip_cdp_quote.py --serve — or type N-correct on Manual slip.`,
      false
    );
  }

  function openPrizePicksBoard() {
    window.open(PP_BOARD, "_blank", "noopener,noreferrer");
    setActionMsg("Opened PrizePicks board (empty).", true);
  }

  function render() {
    const tbody = document.getElementById("pb-tbody");
    const countEl = document.getElementById("pb-count");
    if (!tbody) return;
    const flagThin = document.getElementById("pb-flag-thin")?.checked;
    const flagMulti = document.getElementById("pb-flag-multi")?.checked;
    const { rows, multi } = filtered();
    state.rowByKey = {};
    for (const r of rows) state.rowByKey[rowKey(r)] = r;

    const sideLbl = state.side ? ` · ${state.side}` : "";
    const periodPending = (state.rows || []).some(
      (r) => String(r.history_scope || "") === "period_pending" || String(r.l5_note || "") === "full_game_proxy_cleared"
    );
    if (countEl) {
      countEl.textContent =
        `${rows.length} rows · ${state.tab}${sideLbl} · ${state.sport.toUpperCase()}` +
        ` · sort ${SORT_LABELS[state.sortKey] || state.sortKey} ${state.sortDir === "asc" ? "↑" : "↓"}` +
        (periodPending ? " · L5/Sea n/a until period history (was full-game proxy)" : "");
    }
    syncSideButtons();
    updateSortHeaders();
    tbody.innerHTML = rows
      .map((r) => {
        const key = rowKey(r);
        const gp = gamesPlayed(r);
        const thin = flagThin && gp != null && gp < 15;
        const isMulti = flagMulti && multi.has(String(r.player || ""));
        const season = seasonHits(r);
        const l10 = hitsFrac(r, "l10");
        const proj = projOf(r);
        const cls = [r.max_gate ? "pb-max-gate" : "", thin ? "pb-flag-thin" : "", isMulti ? "pb-flag-multi" : "", state.selected.has(key) ? "pb-selected" : ""]
          .filter(Boolean)
          .join(" ");
        const cell = (txt, missing) => (missing ? `<span class="pb-na">${NA}</span>` : txt);
        const checked = state.selected.has(key) ? " checked" : "";
        const playerName = String(r.player || "").replace(/</g, "&lt;").replace(/"/g, "&quot;");
        const teamAttr = String(r.team || "").replace(/"/g, "&quot;");
        const propAttr = String(r.prop || r.prop_type || "").replace(/"/g, "&quot;");
        const playerBtn = r.player
          ? `<button type="button" class="pb-player-link" data-pb-key="${key.replace(/"/g, "&quot;")}" data-pb-team="${teamAttr}" data-pb-prop="${propAttr}" data-pb-player="${playerName}" data-pb-sport="${String(state.sport || "").replace(/"/g, "&quot;")}" title="Load Matchup Edge for this player">${playerName}</button>`
          : NA;
        const seasonCell = season
          ? `<span title="${String(season.title || "").replace(/"/g, "&quot;")}">${season.pct != null ? `${Math.round(season.pct)}%` : season.text}<small style="opacity:.65"> ${season.text}</small></span>`
          : cell(NA, true);
        return `<tr class="${cls}" data-pb-key="${key.replace(/"/g, "&quot;")}" data-pb-team="${teamAttr}" data-pb-prop="${propAttr}" data-pb-player="${playerName}">
        <td class="pb-check-cell"><input type="checkbox" class="pb-row-check" data-key="${key.replace(/"/g, "&quot;")}"${checked} aria-label="Select ${String(r.player || "prop").replace(/"/g, "&quot;")}"></td>
        <td class="pb-side-cell">${sideOf(r)}</td>
        <td class="pb-player">${playerBtn}${typeof window.maxGateChipHtml === "function" ? window.maxGateChipHtml(r) : ""}</td>
        <td class="pb-team">${r.team || NA}</td>
        <td class="pb-prop">${r.prop || r.prop_type || NA}</td>
        <td class="pb-num">${fmt2(r.line)}</td>
        <td class="pb-num pb-col-proj">${cell(fmt2(proj), proj == null)}</td>
        <td class="pb-num">${cell(fmt2(r.l5_avg), num(r.l5_avg) == null)}</td>
        <td class="pb-num">${cell(fmt2(gapOf(r)), gapOf(r) == null)}</td>
        <td class="pb-num">${seasonCell}</td>
        <td class="pb-num">${l10 ? l10.text : cell(NA, true)}</td>
        <td class="pb-num pb-col-gp">${gp != null ? fmt2(gp) : cell(NA, true)}</td>
      </tr>`;
      })
      .join("");

    tbody.querySelectorAll(".pb-row-check").forEach((box) => {
      box.addEventListener("change", () => {
        const k = box.getAttribute("data-key") || "";
        if (!k) return;
        if (box.checked) state.selected.add(k);
        else state.selected.delete(k);
        const tr = box.closest("tr");
        if (tr) tr.classList.toggle("pb-selected", box.checked);
        updateActionBar(rows);
      });
    });
    updateActionBar(rows);
  }

  async function openMatchupFromRow(payload) {
    const sport = String(payload?.sport || state.sport || "").toLowerCase();
    const team = String(payload?.team || "").trim();
    const prop = String(payload?.prop || "").trim();
    const player = String(payload?.player || "").trim();
    if (!team && !player) {
      setActionMsg("Missing team/player for Matchup Edge.", false);
      return;
    }
    const me = window.MatchupEdge;
    if (!me || typeof me.applyFromBoard !== "function") {
      setActionMsg("Matchup Edge script not loaded — hard-refresh the page.", false);
      return;
    }
    setActionMsg(`Loading Matchup Edge · ${player || team}…`, true);
    try {
      const ok = await me.applyFromBoard({ sport, team, prop, player });
      if (ok) {
        setActionMsg(
          `Matchup Edge → ${team || "?"}${prop ? " · " + prop : ""}${player ? " · " + player : ""}`,
          true
        );
      } else {
        setActionMsg(
          `Could not load Matchup Edge for ${team || player || "that row"} (no panel/data).`,
          false
        );
      }
    } catch (e) {
      console.warn("Props Board → Matchup Edge failed", e);
      setActionMsg("Matchup Edge update failed — see console.", false);
    }
  }

  function bindPlayerClicks() {
    const root = document.getElementById("props-board");
    if (!root || root.dataset.pbMeClickBound) return;
    root.dataset.pbMeClickBound = "1";
    root.addEventListener("click", (ev) => {
      const btn = ev.target.closest(".pb-player-link");
      const cell = ev.target.closest("td.pb-player");
      const tr = ev.target.closest("tr[data-pb-team]");
      if (!btn && !cell) return;
      if (ev.target.closest("input,a,button:not(.pb-player-link)")) return;
      ev.preventDefault();
      ev.stopPropagation();
      const src = btn || tr || cell?.closest("tr");
      if (!src) return;
      const k = src.getAttribute("data-pb-key") || btn?.getAttribute("data-pb-key") || "";
      const r = k ? state.rowByKey[k] : null;
      openMatchupFromRow({
        sport: btn?.getAttribute("data-pb-sport") || state.sport,
        team: r?.team || src.getAttribute("data-pb-team") || "",
        prop: r?.prop || r?.prop_type || src.getAttribute("data-pb-prop") || "",
        player: r?.player || src.getAttribute("data-pb-player") || "",
      });
    });
  }

  function exportCsv() {
    const { rows } = filtered();
    const headers = ["side", "player", "team", "prop", "line", "proj", "l5_avg", "gap", "sd", "season", "season_pct", "l10", "l20", "games_played"];
    const lines = [headers.join(",")];
    for (const r of rows) {
      const season = seasonHits(r);
      const l10 = hitsFrac(r, "l10");
      const l20 = hitsFrac(r, "l20");
      const vals = [
        sideOf(r),
        r.player || "",
        r.team || "",
        r.prop || r.prop_type || "",
        fmt2(r.line),
        fmt2(projOf(r)),
        fmt2(r.l5_avg),
        fmt2(gapOf(r)),
        fmt2(r.sd),
        season ? season.text : NA,
        season && season.pct != null ? String(season.pct) : NA,
        l10 ? l10.text : NA,
        l20 ? l20.text : NA,
        (() => {
          const g = gamesPlayed(r);
          return g == null ? NA : fmt2(g);
        })(),
      ].map((v) => `"${String(v).replace(/"/g, '""')}"`);
      lines.push(vals.join(","));
    }
    const blob = new Blob([lines.join("\n")], { type: "text/csv;charset=utf-8" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = `props_board_${state.sport}_${state.tab.toLowerCase()}_${(state.cfg && state.cfg.as_of) || "slate"}.csv`;
    a.click();
    URL.revokeObjectURL(a.href);
  }

  function bindSortHeaders() {
    document.querySelectorAll("#props-board th[data-sort]").forEach((th) => {
      th.addEventListener("click", () => {
        const key = th.getAttribute("data-sort");
        if (!key) return;
        if (state.sortKey === key) {
          state.sortDir = state.sortDir === "asc" ? "desc" : "asc";
        } else {
          state.sortKey = key;
          // Text / rate columns default largest-first; names A→Z.
          const textKeys = new Set(["side", "player", "team", "prop"]);
          state.sortDir = textKeys.has(key) ? "asc" : "desc";
        }
        render();
      });
    });
  }

  function syncTabButtons() {
    document.querySelectorAll("#props-board .pb-tab").forEach((btn) => {
      const on = String(btn.getAttribute("data-tab") || "").toLowerCase() === String(state.tab || "").toLowerCase();
      btn.classList.toggle("active", on);
      btn.classList.toggle("on", on);
    });
  }

  function clearStickyHitFilters() {
    for (const id of ["pb-l5-5", "pb-l5-4", "pb-l10-8", "pb-l10-10"]) {
      const el = document.getElementById(id);
      if (el) el.checked = false;
    }
  }

  /** Period boards (NBA1H/1Q): Points/PRA are usually Standard; Goblins are often Fantasy-only. */
  function preferVisibleTabAndGroup() {
    const sportCfg = (state.cfg && state.cfg.sports[state.sport]) || {};
    const groups = sportCfg.groups || [{ name: "All", props: sportCfg.props_catalog || [] }];
    const period = !!sportCfg.period;
    const rowsFor = (tab, gi) => {
      const g = groups[gi] || groups[0];
      const t = String(tab || "").toLowerCase();
      return state.rows.filter(
        (r) => pickTypeOf(r) === t && propAllowed(r.prop || r.prop_type, g)
      );
    };
    // Prefer Standard + Scoring combos on period boards when Goblin scoring is empty.
    if (period && groups.length) {
      const scoringGi = 0;
      const goblinScoring = rowsFor("goblin", scoringGi).length;
      const standardScoring = rowsFor("standard", scoringGi).length;
      if (!goblinScoring && standardScoring) {
        state.tab = "Standard";
        state.groupIdx = scoringGi;
        // L5=5 alone often blanks thin 1H boards — leave filter on only if it still has rows.
        const l5box = document.getElementById("pb-l5-5");
        if (l5box && l5box.checked) {
          const withL5 = rowsFor("standard", scoringGi).filter((r) => {
            const n = l5Hits(r);
            return n != null && Math.round(n) === 5;
          });
          if (!withL5.length) l5box.checked = false;
        }
        syncTabButtons();
        fillGroups();
        return;
      }
    }
    const tab = String(state.tab || "Goblin").toLowerCase();
    if (rowsFor(tab, state.groupIdx).length) {
      // Pool exists but sticky L5/L10 checkboxes can still blank the table (e.g. Golf after NBA).
      if (!filtered().rows.length && state.rows.length) clearStickyHitFilters();
      return;
    }
    for (let i = 0; i < groups.length; i++) {
      if (rowsFor(tab, i).length) {
        state.groupIdx = i;
        fillGroups();
        if (!filtered().rows.length && state.rows.length) clearStickyHitFilters();
        return;
      }
    }
    for (const t of ["standard", "goblin", "demon"]) {
      for (let i = 0; i < groups.length; i++) {
        if (!rowsFor(t, i).length) continue;
        state.tab = t.charAt(0).toUpperCase() + t.slice(1);
        state.groupIdx = i;
        syncTabButtons();
        fillGroups();
        if (!filtered().rows.length && state.rows.length) clearStickyHitFilters();
        return;
      }
    }
    // Last resort: sport has rows but every tab×filter combo is empty.
    if (state.rows.length) clearStickyHitFilters();
  }

  async function setSport(sport, opts) {
    const next = String(sport || "").trim().toLowerCase();
    if (!next) return;
    const silent = !!(opts && opts.silent);
    if (next === state.sport && state.rows.length) {
      const sel = document.getElementById("pb-sport");
      if (sel) sel.value = next;
      return;
    }
    state.sport = next;
    state.groupIdx = 0;
    state.selected.clear();
    const sel = document.getElementById("pb-sport");
    if (sel) sel.value = next;
    fillGroups();
    await loadRows({ force: true });
    preferVisibleTabAndGroup();
    render();
    if (!silent && typeof toggleSlatePanel === "function") {
      const open = document.getElementById("sp-" + next);
      if (open && !open.classList.contains("open")) {
        try { toggleSlatePanel(next); } catch (_e) {}
      }
    }
  }

  async function boot() {
    try {
      const res = await fetch("/api/props-board/config", { cache: "no-store" });
      if (!res.ok) throw new Error("config " + res.status);
      state.cfg = await res.json();
    } catch (e) {
      const countEl = document.getElementById("pb-count");
      if (countEl) countEl.textContent = "Props Board config missing";
      return;
    }
    fillSportSelect();
    fillGroups();
    bindSortHeaders();
    bindPlayerClicks();
    syncSideButtons();
    document.getElementById("pb-sport")?.addEventListener("change", async (ev) => {
      await setSport(String(ev.target.value || "").toLowerCase(), { silent: true });
      const sport = state.sport;
      if (typeof toggleSlatePanel === "function") {
        const open = document.getElementById("sp-" + sport);
        if (open && !open.classList.contains("open")) {
          try { toggleSlatePanel(sport); } catch (_e) {}
        } else if (typeof syncPropsBoardWithSlate === "function") {
          syncPropsBoardWithSlate(sport);
        }
      }
    });
    document.querySelectorAll("#props-board .pb-tab").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll("#props-board .pb-tab").forEach((b) => {
          b.classList.remove("active", "on");
        });
        btn.classList.add("active", "on");
        state.tab = btn.getAttribute("data-tab") || "Goblin";
        if (String(state.tab).toLowerCase() !== "goblin") {
          const lowest = document.getElementById("pb-lowest-goblin");
          if (lowest) lowest.checked = false;
        }
        state.selected.clear();
        render();
      });
    });
    document.querySelectorAll("#props-board .pb-side").forEach((btn) => {
      btn.addEventListener("click", () => {
        const side = String(btn.getAttribute("data-side") || "").toUpperCase();
        state.side = state.side === side ? "" : side;
        render();
      });
    });
    ["pb-l5-5", "pb-l5-4", "pb-l10-8", "pb-l10-10", "pb-flag-thin", "pb-flag-multi", "pb-lowest-goblin"].forEach((id) => {
      document.getElementById(id)?.addEventListener("change", () => {
        if (id === "pb-lowest-goblin" && document.getElementById(id)?.checked) {
          state.tab = "Goblin";
          document.querySelectorAll("#props-board .pb-tab").forEach((btn) => {
            const on = String(btn.getAttribute("data-tab") || "").toLowerCase() === "goblin";
            btn.classList.toggle("active", on);
            btn.classList.toggle("on", on);
          });
        }
        render();
      });
    });
    document.getElementById("pb-export")?.addEventListener("click", exportCsv);
    document.getElementById("pb-add-slip")?.addEventListener("click", addSelectedToSlip);
    document.getElementById("pb-copy-pp")?.addEventListener("click", () => {
      copySelectedForPp();
    });
    document.getElementById("pb-open-pp")?.addEventListener("click", openPrizePicksSlip);
    document.getElementById("pb-open-pp-board")?.addEventListener("click", openPrizePicksBoard);
    document.getElementById("pb-check-all")?.addEventListener("change", (ev) => {
      const on = !!ev.target.checked;
      const { rows } = filtered();
      for (const r of rows) {
        const k = rowKey(r);
        if (on) state.selected.add(k);
        else state.selected.delete(k);
      }
      render();
    });
    await loadRows();
    render();
  }

  function start() {
    // Wait briefly for HOME_ACTIVE_SPORTS from pipeline status.
    setTimeout(boot, 600);
  }
  window.PropsBoard = {
    setSport: setSport,
    getSport: function () { return state.sport; },
  };
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
