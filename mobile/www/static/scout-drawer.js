(function () {
  const drawer = document.getElementById("scout-drawer");
  if (!drawer) return;
  const sportSel = document.getElementById("scout-sport");
  const statusEl = document.getElementById("scout-status");
  const injuriesEl = document.getElementById("scout-injuries");
  const answerEl = document.getElementById("scout-answer");
  const stampEl = document.getElementById("scout-stamp");
  const sourcesEl = document.getElementById("scout-sources");
  const propsBody = document.querySelector("#scout-props tbody");

  const openButtons = [
    document.getElementById("scout-open"),
    document.getElementById("scout-open-mobile"),
  ].filter(Boolean);

  function setExpanded(open) {
    openButtons.forEach((btn) => btn.setAttribute("aria-expanded", open ? "true" : "false"));
  }

  function placeBelowNav() {
    const nav = document.querySelector("nav.snav");
    const top = nav ? Math.max(0, Math.round(nav.getBoundingClientRect().bottom)) : 0;
    drawer.style.top = `${top}px`;
  }

  function openDrawer() {
    placeBelowNav();
    drawer.hidden = false;
    setExpanded(true);
  }

  function closeDrawer() {
    drawer.hidden = true;
    setExpanded(false);
  }

  function toggleDrawer() {
    if (drawer.hidden) openDrawer();
    else closeDrawer();
  }

  openButtons.forEach((btn) => {
    btn.setAttribute("aria-expanded", "false");
    btn.addEventListener("click", toggleDrawer);
  });
  document.getElementById("scout-close")?.addEventListener("click", closeDrawer);
  window.addEventListener("resize", () => {
    if (!drawer.hidden) placeBelowNav();
  });

  fetch("/api/scout/sports").then((r) => r.json()).then((data) => {
    const sports = data.sports || [];
    sportSel.innerHTML = sports.map((s) => `<option value="${s}">${s.toUpperCase()}</option>`).join("");
    const saved = localStorage.getItem("proporacle-scout-sport");
    if (saved && sports.includes(saved)) sportSel.value = saved;
  }).catch(() => {});

  sportSel.addEventListener("change", () => {
    localStorage.setItem("proporacle-scout-sport", sportSel.value);
  });

  function esc(value) {
    return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;",
    }[ch]));
  }

  function safeHref(uri) {
    const href = String(uri || "");
    return /^https?:\/\//i.test(href) ? href : "#";
  }

  function render(payload) {
    const injuries = payload.local_injuries || [];
    injuriesEl.innerHTML = injuries.length
      ? injuries.map((row) => `<p>${esc(row.player)} · ${esc(row.team)} · ${esc(row.status)} · ${esc(row.detail)}<br><small>${esc(row.file)} · ${esc(row.file_timestamp)}</small></p>`).join("")
      : "<p>No local injury rows matched.</p>";
    answerEl.textContent = payload.answer || payload.error || "";
    stampEl.textContent = payload.generated_at ? `Checked ${payload.generated_at}` : "";
    sourcesEl.innerHTML = (payload.sources || []).map((src) => {
      const title = src.title || src.uri || "source";
      return `<li><a href="${esc(safeHref(src.uri))}" target="_blank" rel="noopener noreferrer">${esc(title)}</a> · unverified</li>`;
    }).join("");
    propsBody.innerHTML = (payload.matched_props || []).map((row) =>
      `<tr><td>${esc(row.player)}</td><td>${esc(row.team)}</td><td>${esc(row.prop)}</td><td>${esc(row.line)}</td><td>${esc(row.dir)}</td></tr>`
    ).join("");
  }

  async function ask(question) {
    statusEl.textContent = "Checking local injuries, then Scout.";
    const res = await fetch("/api/scout/ask", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      credentials: "same-origin",
      body: JSON.stringify({ question, sport: sportSel.value || "nba" }),
    });
    const payload = await res.json().catch(() => ({ error: "Scout response was not JSON" }));
    if (res.status === 401) {
      statusEl.textContent = "Sign in on Account to ask Scout.";
      return;
    }
    statusEl.textContent = payload.error || "";
    render(payload);
  }

  document.querySelectorAll("[data-scout-q]").forEach((btn) => {
    btn.addEventListener("click", () => ask(btn.getAttribute("data-scout-q") || ""));
  });
  document.getElementById("scout-form")?.addEventListener("submit", (event) => {
    event.preventDefault();
    const question = document.getElementById("scout-question").value.trim();
    if (question) ask(question);
  });
})();
