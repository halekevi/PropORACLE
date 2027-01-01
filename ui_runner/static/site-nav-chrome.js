/**
 * Shared site nav: slate date, local date/time, hamburger, theme, scroll-hide.
 * Also injects glass-minimal CSS last so every page that loads this script inherits the look.
 */
(function () {
  "use strict";

  (function injectGlassMinimal() {
    if (typeof document === "undefined" || !document.head) return;
    if (document.getElementById("proporacle-glass-minimal")) return;
    if (document.querySelector('link[href*="proporacle-glass-minimal.css"]')) return;
    var scripts = document.getElementsByTagName("script");
    var base = "/static/";
    for (var i = 0; i < scripts.length; i++) {
      var src = scripts[i].src || "";
      var m = src.match(/^(.*\/)(?:js\/)?site-nav-chrome\.js/i);
      if (m) {
        base = m[1].replace(/\/js\/$/, "/");
        break;
      }
    }
    var link = document.createElement("link");
    link.id = "proporacle-glass-minimal";
    link.rel = "stylesheet";
    link.href = base + "proporacle-glass-minimal.css?v=20261121herotitle1";
    document.head.appendChild(link);
  })();

  function formatSlateDateDisplay(isoYmd) {
    let dt;
    if (isoYmd && typeof isoYmd === "string" && isoYmd.length >= 10) {
      const parts = isoYmd.slice(0, 10).split("-").map(Number);
      dt = new Date(parts[0], parts[1] - 1, parts[2]);
    } else {
      dt = new Date();
    }
    return dt.toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" });
  }

  async function applyHeroSlateDate() {
    const el = document.getElementById("slate-date");
    // Do not paint the phone's calendar day. The banner is the card slate date.
    if (el && (!el.textContent || el.textContent === "—" || el.textContent === "-")) {
      el.textContent = "—";
    }
    try {
      let j = null;
      try {
        const fb = await fetch("slate_display_date.json", { cache: "no-store" });
        if (fb.ok) j = await fb.json();
      } catch (e2) {}
      try {
        const res = await fetch("/api/slate-display-date", { cache: "no-store" });
        if (res.ok) {
          const api = await res.json();
          if (api && api.date) j = api;
        }
      } catch (e) {}
      if (!j || !j.date) return;
      if (el) el.textContent = formatSlateDateDisplay(j.date);
    } catch (e) {}
  }
  // Backwards-compat: some page scripts call this directly.
  window.applyHeroSlateDate = applyHeroSlateDate;

  function formatUpdatedAt(raw) {
    const text = String(raw || "").trim().replace(/\s+UTC$/i, "");
    if (!text) return "";
    const iso = text.includes("T") ? text : text.replace(" ", "T");
    const stamped = /Z$|[+-]\d\d:\d\d$/.test(iso) ? iso : iso + "Z";
    const dt = new Date(stamped);
    if (Number.isNaN(dt.getTime())) return text;
    return new Intl.DateTimeFormat("en-US", {
      hour: "numeric",
      minute: "2-digit",
      hour12: true,
    }).format(dt);
  }

  function newestSlateModified(status) {
    if (!status || typeof status !== "object") return "";
    const keys = [
      "nba", "nba1h", "nba1q", "cbb", "wcbb", "cfb", "cfb1h", "nhl", "nhl1p",
      "soccer", "mlb", "nfl", "nfl1q", "nfl1h", "tennis", "golf", "wnba", "wnba1h", "wnba1q", "combined",
    ];
    let best = "";
    for (const key of keys) {
      const modified = status[key] && status[key].slate && status[key].slate.modified;
      if (modified && String(modified) > best) best = String(modified);
    }
    return best || status.as_of || "";
  }

  async function initBoardFreshness() {
    const el = document.getElementById("nav-local-datetime");
    if (!el) return;
    el.textContent = "Updated —";
    try {
      let status = null;
      try {
        const res = await fetch("/api/pipeline/status", { cache: "no-store" });
        if (res.ok) status = await res.json();
      } catch (e) {}
      if (!status) {
        try {
          const fb = await fetch("pipeline_status.json", { cache: "no-store" });
          if (fb.ok) status = await fb.json();
        } catch (e2) {}
      }
      const stamp = formatUpdatedAt(newestSlateModified(status));
      el.textContent = stamp ? "Updated " + stamp : "Updated —";
    } catch (e) {
      el.textContent = "Updated —";
    }
  }

  window.ProporacleNav = {
    /** @deprecated Nav no longer shows pipeline last sync; kept so older inline callers do not throw. */
    updateLastSyncFromPipelineStatus: function () {},
    refreshNavSync: async function () {},
  };

  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    document.documentElement.classList.toggle("light-theme", theme === "light");
    if (document.body) document.body.classList.toggle("light-mode", theme === "light");
    try {
      localStorage.setItem("proporacle-theme", theme);
      localStorage.setItem("theme", theme);
    } catch (e) {}
    const moon = document.getElementById("theme-toggle")?.querySelector(".tt-moon");
    const sun = document.getElementById("theme-toggle")?.querySelector(".tt-sun");
    if (moon) moon.style.display = theme === "dark" ? "" : "none";
    if (sun) sun.style.display = theme === "dark" ? "none" : "";
  }

  window.applyTheme = applyTheme;
  window.toggleTheme = function () {
    const curr = document.documentElement.getAttribute("data-theme") || "dark";
    applyTheme(curr === "dark" ? "light" : "dark");
  };

  function bindHamburger() {
    const ham = document.getElementById("hamburger");
    const mob = document.getElementById("mobile-menu");
    const nl = document.getElementById("nav-links");
    if (!ham || !mob) return;
    const syncNavLinksOpen = () => {
      if (!nl) return;
      nl.classList.toggle("open", ham.classList.contains("open"));
    };
    ham.addEventListener("click", () => {
      ham.classList.toggle("open");
      mob.classList.toggle("open");
      syncNavLinksOpen();
    });
    document.addEventListener("click", (e) => {
      if (!ham.contains(e.target) && !mob.contains(e.target)) {
        ham.classList.remove("open");
        mob.classList.remove("open");
        syncNavLinksOpen();
      }
    });
  }

  function bindNavScrollHide() {
    const nav = document.querySelector(".snav");
    if (!nav) return;
    const mq = window.matchMedia("(max-width: 900px), (pointer: coarse)");
    let lastY = window.scrollY || 0;
    let ticking = false;
    const hideAfter = 140;
    const minDelta = 8;
    const update = () => {
      ticking = false;
      if (mq.matches) {
        nav.classList.remove("nav-hidden");
        lastY = window.scrollY || 0;
        return;
      }
      const y = window.scrollY || 0;
      const delta = y - lastY;
      if (y < hideAfter || delta < -minDelta) nav.classList.remove("nav-hidden");
      else if (delta > minDelta) nav.classList.add("nav-hidden");
      lastY = y;
    };
    window.addEventListener(
      "scroll",
      () => {
        if (!ticking) {
          ticking = true;
          window.requestAnimationFrame(update);
        }
      },
      { passive: true }
    );
    window.addEventListener("resize", update);
    update();
  }

  function init() {
    const saved = localStorage.getItem("proporacle-theme") || "dark";
    applyTheme(saved);
    bindHamburger();
    bindNavScrollHide();
    applyHeroSlateDate();
    initBoardFreshness();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
