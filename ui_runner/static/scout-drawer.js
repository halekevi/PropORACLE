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

  function openDrawer() { drawer.hidden = false; }
  function closeDrawer() { drawer.hidden = true; }
  document.getElementById("scout-open")?.addEventListener("click", openDrawer);
  document.getElementById("scout-open-mobile")?.addEventListener("click", openDrawer);
  document.getElementById("scout-close")?.addEventListener("click", closeDrawer);

  fetch("/api/scout/sports").then((r) => r.json()).then((data) => {
    const sports = data.sports || [];
    sportSel.innerHTML = sports.map((s) => `<option value="${s}">${s.toUpperCase()}</option>`).join("");
    const saved = localStorage.getItem("proporacle-scout-sport");
    if (saved && sports.includes(saved)) sportSel.value = saved;
  }).catch(() => {});

  sportSel.addEventListener("change", () => {
    localStorage.setItem("proporacle-scout-sport", sportSel.value);
  });

  function render(payload) {
    const injuries = payload.local_injuries || [];
    injuriesEl.innerHTML = injuries.length
      ? injuries.map((row) => `<p>${row.player} · ${row.team} · ${row.status} · ${row.detail}<br><small>${row.file} · ${row.file_timestamp}</small></p>`).join("")
      : "<p>No local injury rows matched.</p>";
    answerEl.textContent = payload.answer || payload.error || "";
    stampEl.textContent = payload.generated_at ? `Checked ${payload.generated_at}` : "";
    sourcesEl.innerHTML = (payload.sources || []).map((src) => {
      const title = src.title || src.uri || "source";
      const href = src.uri || "#";
      return `<li><a href="${href}" target="_blank" rel="noopener noreferrer">${title}</a> · unverified</li>`;
    }).join("");
    propsBody.innerHTML = (payload.matched_props || []).map((row) =>
      `<tr><td>${row.player || ""}</td><td>${row.team || ""}</td><td>${row.prop || ""}</td><td>${row.line ?? ""}</td><td>${row.dir || ""}</td></tr>`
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
