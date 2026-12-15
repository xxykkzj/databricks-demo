// Decision Room: runs the agent team (/api/room/run, server-sent events) and animates the flow strip. Replay plays a saved run.
(() => {
  const $ = id => document.getElementById(id);
  const ORDER = ["lead", "data", "docs", "impact", "writer"];
  const REGION_WORDS = { "North": "north", "West": "west", "South": "south", "East & Hills": "east or the hills" };
  const BAND_WORDS = { "0-10 km": "within 10 km of", "10-20 km": "10 to 20 km from", "20+ km": "more than 20 km from" };
  const POLICY_Q = "Where would a battery or EV discount reach the Adelaide homes that are being left behind?";
  let persona = "resident", running = false, replaying = false, edited = false, timerH = null, selected = "writer";
  let answerMd = "", details = {}, agents = {};
  // Show the model this deployment actually uses (Claude on paid workspaces, e.g. Qwen on Free Edition).
  fetch("/api/room/config").then(r => r.json()).then(c => ["lead", "writer"].forEach(a => {
    const el = document.querySelector(`#n-${a} .uses`); if (el && c.agents && c.agents[a]) el.textContent = c.agents[a].uses;
  })).catch(() => {});

  const esc = s => String(s ?? "").replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));
  function md(s) {
    let out = "", list = null;
    const inline = t => esc(t).replace(/\*\*(.+?)\*\*/g, "<b>$1</b>");
    let rows = [];
    const flush = () => { if (!rows.length) return; const body = rows.filter(r => !/^\|?\s*:?-{2,}/.test(r));
      const cells = r => r.replace(/^\||\|$/g, "").split("|").map(c => inline(c.trim()));
      out += `<table class="md"><tr>${cells(body[0]).map(c => `<th>${c}</th>`).join("")}</tr>${body.slice(1).map(r =>
        `<tr>${cells(r).map(c => `<td>${c}</td>`).join("")}</tr>`).join("")}</table>`; rows = []; };
    for (const raw of s.split("\n")) {
      if (raw.trim().startsWith("|")) { if (list) { out += `</${list}>`; list = null; } rows.push(raw.trim()); continue; }
      flush();
      const l = raw.trim(), h = l.match(/^(#{2,3})\s+(.*)/), ul = l.match(/^[-*]\s+(.*)/), ol = l.match(/^\d+[.)]\s+(.*)/);
      if (ul || ol) { const tag = ul ? "ul" : "ol"; if (list !== tag) { if (list) out += `</${list}>`; out += `<${tag}>`; list = tag; }
        out += `<li>${inline((ul || ol)[1])}</li>`; continue; }
      if (list) { out += `</${list}>`; list = null; }
      if (h) out += `<h${h[1].length}>${inline(h[2])}</h${h[1].length}>`; else if (l) out += `<p>${inline(l)}</p>`;
    }
    flush();
    return out + (list ? `</${list}>` : "");
  }
  function table(rows, cols) {
    if (!rows || !rows.length) return "";
    cols = cols || Object.keys(rows[0]);
    const cell = v => esc(typeof v === "number" ? v.toLocaleString("en-AU") : v);
    return `<table><tr>${cols.map(c => `<th>${esc(c.replaceAll("_", " "))}</th>`).join("")}</tr>${rows.slice(0, 12).map(r =>
      `<tr>${(Array.isArray(r) ? r : cols.map(c => r[c])).map(v => `<td>${cell(v)}</td>`).join("")}</tr>`).join("")}</table>`;
  }
  const SKIP = new Set(["inputs", "source", "source_url", "basis", "who_can_use", "price_source_url"]);
  const strip = r => Object.fromEntries(Object.entries(r).filter(([k]) => !SKIP.has(k)));
  function obj(o) { // generic: arrays of objects -> tables, objects -> key/value table
    return Object.entries(o).filter(([k]) => !SKIP.has(k)).map(([k, v]) => {
      if (Array.isArray(v) && v.length && typeof v[0] === "object") v = v.map(strip);
      else if (v && typeof v === "object" && !Array.isArray(v)) v = strip(v);
      const title = `<h4>${esc(k.replaceAll("_", " "))}</h4>`;
      if (Array.isArray(v) && v.length && typeof v[0] === "object") return title + table(v);
      if (Array.isArray(v)) return title + `<ul>${v.map(x => `<li>${esc(x)}</li>`).join("")}</ul>`;
      if (v && typeof v === "object") return title + table([v]);
      return title + `<p>${esc(v)}</p>`;
    }).join("");
  }

  function question() {
    if (persona === "policy") return POLICY_Q;
    const t = $("rTenure").value === "renter" ? "rent" : "own my home";
    return `I ${t} in the ${REGION_WORDS[$("rRegion").value]}, ${BAND_WORDS[$("rBand").value]} the city. Can solar, a battery or an EV work for me, and what's the return?`;
  }
  function setPersona(p) {
    persona = p; edited = false;
    document.querySelectorAll("#personaSeg button").forEach(b => b.setAttribute("aria-pressed", b.dataset.p === p));
    document.querySelectorAll(".res-only").forEach(e => e.hidden = p !== "resident");
    $("rQ").value = question();
  }

  function renderFlow() {
    for (const k of ORDER) {
      const a = agents[k] || { status: "idle" }, n = $("n-" + k);
      n.className = `node ${a.status}` + (selected === k ? " selected" : "");
      n.querySelector(".st").textContent = a.status === "done" ? `✓ ${a.t}s` : a.status === "running" ? "working…" : a.status === "error" ? "error" : "";
      n.querySelector(".sum").textContent = a.summary || "";
    }
    const par = ["data", "docs", "impact"].some(k => agents[k]?.status === "running");
    $("wireL").classList.toggle("live", agents.lead?.status === "done" && par);
    $("wireR").classList.toggle("live", agents.writer?.status === "running");
  }
  function renderDetail() {
    const d = details[selected], el = $("detail");
    $("detailTitle").textContent = selected === "writer" ? "Writer" : ({ lead: "Lead: the plan", data: "Data: Genie agent answers",
      docs: "Policy: quotes from official documents", impact: "Impact: vetted SQL results" })[selected];
    if (!d) { el.innerHTML = `<p class="hint">Click an agent in the strip to see what it did.</p>`; return; }
    if (selected === "lead") el.innerHTML = `<h4>Questions for the Genie agent</h4><ol>${d.questions.map(q => `<li>${esc(q)}</li>`).join("")}</ol>` +
      (d.focus ? `<h4>Focus</h4><p>${esc(d.focus)}</p>` : "");
    else if (selected === "data") el.innerHTML = d.answers.map(a => `<h4>${esc(a.question)}</h4>${md(a.text.replace(/^DESC:.*?\.\s/, ""))}` +
      (a.rows?.length ? table(a.rows, a.columns) : "") + (a.sql ? `<details><summary>SQL Genie ran</summary><pre>${esc(a.sql)}</pre></details>` : "")).join("");
    else if (selected === "docs") el.innerHTML = `<p class="hint">Each quote was checked word for word against the PDF text (gold.policy_facts).</p>` +
      d.quotes.map(q => `<div class="q">“${esc(q.quote)}”<div class="src">${esc(q.title)}, p. ${q.page}${q.counterpoint ? '<span class="tagc">counterpoint</span>' : ""}</div></div>`).join("");
    else if (selected === "impact") el.innerHTML = obj(d.impact);
  }
  function renderAnswer() { $("answer").innerHTML = answerMd ? md(answerMd) : `<p class="hint">The answer appears here as the Writer agent writes it.</p>`; }

  function reset() {
    answerMd = ""; details = {}; agents = {}; selected = "writer";
    renderFlow(); renderDetail(); renderAnswer();
  }
  function handle(e) {
    if (e.type === "agent") {
      agents[e.agent] = { status: e.status, t: e.t, summary: e.summary };
      if (e.detail) { details[e.agent] = e.detail; if (selected === "writer" && e.agent === "impact") selected = "impact"; }
      renderFlow(); renderDetail();
    } else if (e.type === "answer") {
      answerMd += e.delta; renderAnswer(); const s = $("answer").parentElement; s.scrollTop = s.scrollHeight;
    } else if (e.type === "done") stop();
  }
  function start() {
    running = true; ["rGo", "rReplay"].forEach(id => $(id).disabled = true); reset();
    const t0 = Date.now(); clearInterval(timerH);
    timerH = setInterval(() => $("rTimer").textContent = ((Date.now() - t0) / 1000).toFixed(0) + "s", 250);
  }
  function stop() { running = false; clearInterval(timerH); ["rGo", "rReplay"].forEach(id => $(id).disabled = false); }

  function go() {
    if (running) return; start();
    const p = new URLSearchParams({ persona, region: $("rRegion").value, band: $("rBand").value, tenure: $("rTenure").value, q: $("rQ").value });
    const es = new EventSource("/api/room/run?" + p);
    es.onmessage = m => { const e = JSON.parse(m.data); handle(e); if (e.type === "done") es.close(); };
    es.onerror = () => { es.close(); stop(); };
  }
  async function replay() {
    if (running) return; replaying = true;
    const r = await (await fetch(`/api/room/replay?persona=${persona}`)).json();
    if (!r.events?.length) { alert("No saved run for this persona yet."); return; }
    if (r.inputs?.region) { $("rRegion").value = r.inputs.region; $("rBand").value = r.inputs.band; $("rTenure").value = r.inputs.tenure; }
    if (r.inputs?.q) $("rQ").value = r.inputs.q;
    start(); let last = 0;
    for (const e of r.events) {
      const wait = e.type === "answer" ? 14 : Math.min(Math.max(((e.t ?? last) - last) * 1000 * 0.6, 150), 2500);
      await new Promise(res => setTimeout(res, wait)); if (e.t != null) last = e.t; handle(e);
    }
    stop(); replaying = false; $("rTimer").textContent = "replay";
  }

  document.querySelectorAll(".tabs button").forEach(b => b.addEventListener("click", () => {
    document.querySelectorAll(".tabs button").forEach(x => x.setAttribute("aria-selected", x === b));
    const room = b.dataset.tab === "room";
    $("mapMain").hidden = room; $("room").hidden = !room;
    if (!room) window.dispatchEvent(new Event("resize"));  // MapLibre re-measures after being hidden
  }));
  document.querySelectorAll("#personaSeg button").forEach(b => b.addEventListener("click", () => setPersona(b.dataset.p)));
  ["rRegion", "rBand", "rTenure"].forEach(id => $(id).addEventListener("change", () => { if (!edited) $("rQ").value = question(); }));
  $("rQ").addEventListener("input", () => edited = true);
  $("rQ").addEventListener("keydown", e => { if (e.key === "Enter") go(); });
  $("rGo").addEventListener("click", go);
  $("rReplay").addEventListener("click", replay);
  ORDER.forEach(k => $("n-" + k).addEventListener("click", () => { selected = k; renderFlow(); renderDetail(); }));
  setPersona("resident"); reset();
  // Deep links: #room opens this tab; #room/replay/resident or #room/replay/policy plays the saved run (offline backup).
  const m = location.hash.match(/^#room(?:\/replay\/(resident|policy))?/);
  if (m) { document.querySelector('.tabs button[data-tab="room"]').click(); if (m[1]) { setPersona(m[1]); replay(); } }
})();
