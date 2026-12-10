// Sentinel Gateway dashboard: plain JavaScript, no build step, no framework.
// REST gives the full picture every few seconds; Server-Sent Events push
// telemetry, events and alerts in between, so the table reacts instantly.
"use strict";

const $ = (sel) => document.querySelector(sel);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const ago = (ms) => {
  if (!ms) return "never";
  const s = Math.max(0, Math.round((Date.now() - ms) / 1000));
  return s < 60 ? `${s}s ago` : s < 3600 ? `${Math.round(s / 60)}m ago` : `${Math.round(s / 3600)}h ago`;
};
const COLORS = { normal: "#3fb950", warning: "#d29922", alarm: "#f85149", commissioning: "#8b98a5" };

const devices = new Map();

function sparkline(points, state) {
  const w = 220, h = 28, max = Math.max(3.2, ...points);
  if (points.length < 2) return `<svg width="${w}" height="${h}"></svg>`;
  const x = (i) => (i / (points.length - 1)) * w;
  const y = (v) => h - (v / max) * (h - 2) - 1;
  const path = points.map((v, i) => `${i ? "L" : "M"}${x(i).toFixed(1)},${y(v).toFixed(1)}`).join("");
  const warn = y(1).toFixed(1), alarm = y(3).toFixed(1);
  return `<svg width="${w}" height="${h}" role="img" aria-label="health index trend">
    <line x1="0" x2="${w}" y1="${warn}" y2="${warn}" stroke="#d29922" stroke-dasharray="2 3" stroke-width="1"/>
    <line x1="0" x2="${w}" y1="${alarm}" y2="${alarm}" stroke="#f85149" stroke-dasharray="2 3" stroke-width="1"/>
    <path d="${path}" fill="none" stroke="${COLORS[state] || "#58a6ff"}" stroke-width="1.6"/></svg>`;
}

function renderDevices() {
  const rows = [...devices.values()].sort((a, b) => rank(b.state) - rank(a.state) || a.dev.localeCompare(b.dev));
  $("#devices tbody").innerHTML = rows.length ? rows.map((d) => `
    <tr>
      <td><b>${esc(d.dev)}</b></td>
      <td><span class="badge b-${esc(d.state)}">${esc(d.state)}</span></td>
      <td class="b-${esc(d.liveness)}">${esc(d.liveness)}</td>
      <td>${sparkline(d.history || [], d.state)}</td>
      <td class="num">${d.health_index == null ? "-" : d.health_index.toFixed(2)}</td>
      <td class="num">${d.rms == null ? "-" : d.rms.toFixed(4)}</td>
      <td class="num">${d.missing || 0}</td>
      <td>${ago(d.last_seen_ms)}</td>
      <td>${esc(d.ota || "")}</td>
    </tr>`).join("") : `<tr><td colspan="9" class="empty">Waiting for nodes to report...</td></tr>`;
}
const rank = (s) => ({ alarm: 3, warning: 2, normal: 1 }[s] || 0);

function renderCards(o) {
  const s = o.summary;
  const card = (k, v, color) => `<div class="card"><div class="k">${k}</div><div class="v" style="color:${color || "inherit"}">${v}</div></div>`;
  $("#cards").innerHTML = card("Machines", s.devices) + card("Online", s.online, COLORS.normal) +
    card("Warning", s.warning, COLORS.warning) + card("Alarm", s.alarm, COLORS.alarm) +
    card("Offline / silent", s.offline + s.silent, s.offline + s.silent ? COLORS.alarm : null) +
    card("Open alerts", o.alerts_open) + card("Records stored", o.store.raw_rows.toLocaleString()) +
    card("Records lost", o.store.missing_records);
}

function renderAlerts(a) {
  $("#alerts").innerHTML = a.open.length ? a.open.map((x) => `
    <li class="${esc(x.severity)}">${x.acknowledged ? "" : `<button class="secondary" data-ack="${x.id}">Ack</button>`}
      <b>${esc(x.message)}</b><br><small>${esc(x.rule)} &middot; ${x.count}x &middot; since ${ago(x.opened_ms)}${x.acknowledged ? " &middot; acknowledged" : ""}</small></li>`).join("")
    : `<li class="empty" style="border:0">No open alerts. All quiet.</li>`;
}

function renderRollouts(list) {
  $("#rollouts").innerHTML = list.slice(0, 3).map((r) => {
    const c = r.counts, n = r.fleet;
    const seg = (k, color) => `<span style="width:${(100 * c[k]) / n}%;background:${color}" title="${k}: ${c[k]}"></span>`;
    const active = r.state === "running" || r.state === "soaking";
    return `<div class="rollout">
      <b>#${r.id} &rarr; ${esc(r.plan.version)}</b> &middot; <span class="badge b-${r.state === "halted" ? "alarm" : r.state === "completed" ? "normal" : "warning"}">${esc(r.state)}</span>
      &middot; wave ${r.wave}/${r.waves}
      ${active ? `<button class="secondary" style="float:right" data-abort="${r.id}">Abort</button>` : ""}
      <div class="bar">${seg("confirmed", COLORS.normal)}${seg("failed", COLORS.alarm)}${seg("timeout", "#a371f7")}${seg("sent", "#58a6ff")}${seg("downloading", "#58a6ff")}${seg("rebooting", "#58a6ff")}${seg("skipped", "#8b98a5")}</div>
      <small>${c.confirmed} confirmed, ${c.failed + c.timeout} failed, ${c.sent + c.downloading + c.rebooting} in progress, ${c.skipped} skipped, ${c.not_started} waiting
      ${r.reason ? `<br><b style="color:var(--alarm)">${esc(r.reason)}</b>` : ""}</small></div>`;
  }).join("");
}

async function refresh() {
  try {
    const [o, d, a, r] = await Promise.all(["/api/overview", "/api/devices", "/api/alerts", "/api/rollouts"]
      .map((u) => fetch(u).then((x) => x.json())));
    devices.clear();
    d.forEach((x) => devices.set(x.dev, x));
    renderCards(o); renderDevices(); renderAlerts(a); renderRollouts(r);
  } catch (e) { console.warn("refresh failed", e); }
}

function connect() {
  const es = new EventSource("/api/stream");
  es.onopen = () => { $("#live").textContent = "live"; $("#live").className = "pill ok"; };
  es.onerror = () => { $("#live").textContent = "reconnecting"; $("#live").className = "pill"; };
  es.addEventListener("telemetry", (ev) => {
    const t = JSON.parse(ev.data), d = devices.get(t.dev);
    if (!d) return;
    Object.assign(d, { state: t.state, health_index: t.hidx, rms: t.rms, last_seen_ms: Date.now(), liveness: "online" });
    if (t.hidx != null) { d.history = [...(d.history || []), t.hidx].slice(-60); }
    renderDevices();
  });
  es.addEventListener("alert", refresh);
}

document.addEventListener("click", async (e) => {
  const ack = e.target.dataset.ack, abort = e.target.dataset.abort;
  if (ack) { await fetch(`/api/alerts/${ack}/ack`, { method: "POST" }); refresh(); }
  if (abort) { await fetch(`/api/rollouts/${abort}/abort`, { method: "POST" }); refresh(); }
});

$("#rollout-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const f = new FormData(e.target);
  const body = {
    url: f.get("url"), version: f.get("version"),
    waves: String(f.get("waves")).split(",").map(Number),
    max_failure_ratio: Number(f.get("max_failure_ratio")),
    wave_timeout_s: 60, soak_s: 10,
  };
  const res = await fetch("/api/rollouts", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
  if (!res.ok) alert((await res.json()).detail);
  refresh();
});

refresh();
setInterval(refresh, 4000);
// ?nostream=1 disables live push (useful for headless screenshots and kiosks behind strict proxies).
if (new URLSearchParams(location.search).has("nostream")) { $("#live").textContent = "polling"; $("#live").className = "pill ok"; }
else connect();
