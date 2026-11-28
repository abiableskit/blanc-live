"use strict";
const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const EPOCH = Date.UTC(2026, 11, 1);
const hhmm = (t) => t == null ? "–" : new Date(EPOCH + t * 1000).toISOString().slice(11, 16);
const dayOf = (t) => new Date(EPOCH + t * 1000).toISOString().slice(0, 10);
const N = (v, d = 0) => v == null ? "–" : Number(v).toLocaleString("en-GB", { maximumFractionDigits: d, minimumFractionDigits: d });
const PCT = (v) => v == null ? "–" : (v * 100).toFixed(0) + "%";
let REF = null, SNAP = null, current = "live", thruChart = null;

async function api(path, opts) {
  const r = await fetch(path, opts);
  if (!r.ok) { let m = r.statusText; try { m = (await r.json()).detail || m; } catch (e) {} throw new Error(m); }
  return r.json();
}
const post = (path, body) => api(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}) });
function toast(m, ms = 6000) { const t = $("#toast"); t.textContent = m; t.style.display = "block"; clearTimeout(t._h); t._h = setTimeout(() => (t.style.display = "none"), ms); }

document.querySelectorAll("#nav button").forEach((b) => b.addEventListener("click", () => {
  current = b.dataset.s;
  document.querySelectorAll("#nav button").forEach((x) => x.classList.toggle("on", x === b));
  document.querySelectorAll(".section").forEach((x) => x.classList.toggle("on", x.id === "s-" + current));
  loadTab();
}));
function loadTab() {
  const f = { deliv: loadDeliveries, alerts: loadAlerts, health: loadHealth, history: loadHistory }[current];
  if (f) f().catch((e) => toast("Could not load: " + e.message));
}

// ---------------------------------------------------------------- map
const BOX = { latMin: -26.8, latMax: -17.2, lonMin: 22.6, lonMax: 28.9 };
const W = 640, H = 620, PAD = 30;
function xy(lat, lon) {
  const k = Math.cos((22 * Math.PI) / 180);
  const sx = (W - 2 * PAD) / ((BOX.lonMax - BOX.lonMin) * k), sy = (H - 2 * PAD) / (BOX.latMax - BOX.latMin);
  const s = Math.min(sx, sy);
  return [PAD + (lon - BOX.lonMin) * k * s, PAD + (BOX.latMax - lat) * s];
}
const LABEL_OFFSET = { Gaborone: [-7, -6, "end"], "Border post": [7, 14, "start"], Kanye: [-7, 4, "end"], Lobatse: [7, 12, "start"], Serowe: [-7, 4, "end"], Molepolole: [-7, -4, "end"] };
const COLOR = { moving: "#2563eb", at_stop: "#15803d", at_border: "#b7791f", stationary: "#c2410c", loading: "#94a3b8", finished: "#94a3b8" };
function drawBase() {
  const svg = $("#map");
  let g = "";
  const runs = REF.runs || [];
  for (const r of runs) {
    const pts = [r.depot, ...r.stops].map((t) => xy(REF.towns[t].lat, REF.towns[t].lon));
    g += `<polyline points="${pts.map((p) => p.join(",")).join(" ")}" fill="none" stroke="#c7d3e0" stroke-width="2" />`;
  }
  for (const [name, t] of Object.entries(REF.towns)) {
    const [x, y] = xy(t.lat, t.lon);
    g += t.border ? `<rect x="${x - 4}" y="${y - 4}" width="8" height="8" fill="#b7791f" transform="rotate(45 ${x} ${y})"/>` : `<circle cx="${x}" cy="${y}" r="4" fill="#0f2540"/>`;
    const o = LABEL_OFFSET[name] || [7, 4, "start"];
    g += `<text x="${x + o[0]}" y="${y + o[1]}" text-anchor="${o[2]}" font-size="11" fill="#334155" font-family="Inter">${esc(name)}</text>`;
  }
  svg.innerHTML = `<g id="base">${g}</g><g id="trucks"></g>`;
}
function drawTrucks(vehicles) {
  const off = new Set(SNAP.alerts.filter((a) => a.kind === "stationary").map((a) => a.entity));
  $("#trucks").innerHTML = vehicles.filter((v) => v.lat != null).map((v) => {
    const [x, y] = xy(v.lat, v.lon);
    const c = off.has(v.vehicle_id) ? COLOR.stationary : COLOR[v.status] || "#94a3b8";
    return `<g style="transition:transform .9s linear" transform="translate(${x},${y})"><circle r="7" fill="${c}" stroke="#fff" stroke-width="2"/><text x="9" y="-7" font-size="10" font-weight="600" fill="${c}" font-family="Inter">${esc(v.vehicle_id)}</text></g>`;
  }).join("");
}

// ---------------------------------------------------------------- live
function render(s) {
  SNAP = s;
  $("#clock").textContent = `${s.sim_label} · ${s.speed}x`;
  const t = s.totals;
  const kpi = (l, v, n = "", cls = "") => `<div class="card kpi"><div class="l">${l}</div><div class="v ${cls}">${v}</div><div class="n">${n}</div></div>`;
  $("#kpis").innerHTML =
    kpi("Orders today", N(t.orders), `${N(t.open)} still on the road`) +
    kpi("Delivered", N(t.delivered), `${N(t.failed)} failed`) +
    kpi("On time so far", t.delivered ? PCT(t.on_time / t.delivered) : "–", `${N(t.on_time)} of ${N(t.delivered)}`) +
    kpi("Forecast late", N(t.at_risk), "more than 15 min past window", t.at_risk ? "neg" : "") +
    kpi("Open alerts", N(s.alerts.length), "") +
    kpi("Processor lag", N(s.lag) + " events", s.processor_paused ? "processor paused" : `p95 latency ${N(s.last_batch.latency_p95_ms)} ms`, s.lag > 50 ? "neg" : "");
  if (REF) drawTrucks(s.vehicles);
  $("#alerts-live").innerHTML = s.alerts.length ? s.alerts.map(alertCard).join("") : `<p class="muted">No open alerts.</p>`;
  bindNotify($("#alerts-live"));
  const sel = $("#bd-vehicle");
  if (sel.options.length !== s.vehicles.length) sel.innerHTML = s.vehicles.map((v) => `<option>${esc(v.vehicle_id)}</option>`).join("");
  $("#veh-table").innerHTML = `<table><thead><tr><th>Vehicle</th><th>Run</th><th>Status</th><th class="num">Speed</th><th>Next stop</th><th class="num">ETA</th><th>Last ping (event time)</th></tr></thead><tbody>` +
    s.vehicles.map((v) => `<tr><td><b>${esc(v.vehicle_id)}</b></td><td class="small">${esc(v.run_id)} · ${esc(v.depot)} → ${esc((v.stops || []).join(" → "))}</td><td>${esc(v.status)}</td><td class="num">${N(v.speed_kmh)} km/h</td><td>${esc(v.next_stop || "–")}</td><td class="num">${hhmm(v.eta_next)}</td><td>${hhmm(v.last_event_time)}</td></tr>`).join("") + "</tbody></table>";
  if (current === "health") renderHealthKpis(s);
  $("#pause").textContent = s.processor_paused ? "Resume processor" : "Pause processor";
}
function alertCard(a) {
  const kind = { late_risk: "Late delivery risk", stationary: "Possible breakdown", border_delay: "Border delay", late_departure: "Late departure" }[a.kind] || a.kind;
  const btn = a.kind === "late_risk" ? (a.notified_at ? `<span class="pill ok">customer notified ${hhmm(a.notified_at)}</span>` : `<button class="btn sm" data-notify="${esc(a.entity)}">Notify customer</button>`) : "";
  return `<div class="alert ${a.severity === "high" ? "high" : ""}"><div class="k">${kind} · since ${hhmm(a.raised_at)}</div><div>${esc(a.message)}</div><div style="margin-top:6px">${btn}</div></div>`;
}
function bindNotify(root) {
  root.querySelectorAll("[data-notify]").forEach((b) => b.addEventListener("click", async () => {
    b.disabled = true;
    try { const r = await post(`/api/deliveries/${encodeURIComponent(b.dataset.notify)}/notify`); toast("Sent (simulated): " + r.message); }
    catch (e) { toast("Could not notify: " + e.message); b.disabled = false; }
  }));
}

// ---------------------------------------------------------------- deliveries
$("#d-status").addEventListener("change", loadTab);
async function loadDeliveries() {
  const st = $("#d-status").value;
  const rows = await api("/api/deliveries" + (st ? "?status=" + encodeURIComponent(st) : ""));
  $("#deliv-table").innerHTML = `<table><thead><tr><th>Order</th><th>Customer</th><th>Town</th><th>Vehicle</th><th>Window</th><th>Status</th><th class="num">ETA / done</th><th class="num">vs window</th><th></th></tr></thead><tbody>` +
    rows.map((d) => {
      const done = d.status === "Delivered" || d.status === "Failed";
      const r = d.risk_min;
      const rk = r == null ? "–" : (r > 0 ? `<span class="neg">${N(r)} min late</span>` : `${N(-r)} min early`);
      const act = !done && r > 15 ? (d.notified ? `<span class="pill ok">notified</span>` : `<button class="btn sm" data-notify="${esc(d.order_id)}">Notify</button>`) : "";
      return `<tr><td><b>${esc(d.order_id)}</b></td><td>${esc(d.customer)}</td><td>${esc(d.town)}</td><td>${esc(d.vehicle_id)}</td><td class="small">${hhmm(d.promised_start)}–${hhmm(d.promised_end)}</td><td><span class="pill ${esc(d.status)}">${esc(d.status)}</span></td><td class="num">${hhmm(done ? d.status_time : d.eta)}</td><td class="num">${rk}</td><td>${act}</td></tr>`;
    }).join("") + "</tbody></table>";
  bindNotify($("#deliv-table"));
}

// ---------------------------------------------------------------- alerts
async function loadAlerts() {
  const [al, nt] = await Promise.all([api("/api/alerts"), api("/api/notifications")]);
  $("#alert-table").innerHTML = `<table><thead><tr><th>Raised</th><th>Type</th><th>Message</th><th>Status</th></tr></thead><tbody>` +
    al.map((a) => `<tr><td class="small">${dayOf(a.raised_at)} ${hhmm(a.raised_at)}</td><td><span class="pill ${esc(a.severity)}">${esc(a.kind)}</span></td><td>${esc(a.message)}</td><td><span class="pill ${esc(a.status)}">${esc(a.status)}</span>${a.status === "resolved" ? `<div class="small muted">${hhmm(a.updated_at)}</div>` : ""}</td></tr>`).join("") + "</tbody></table>";
  $("#notif").innerHTML = nt.length ? nt.map((n) => `<div class="alert"><div class="k">${esc(n.order_id)} · ${hhmm(n.sent_at)}</div>${esc(n.message)}</div>`).join("") : `<p class="muted">None yet. Use "Notify customer" on a late-risk alert.</p>`;
}

// ---------------------------------------------------------------- health
function renderHealthKpis(s) {
  const kpi = (l, v, n = "") => `<div class="card kpi"><div class="l">${l}</div><div class="v">${v}</div><div class="n">${n}</div></div>`;
  const behind = s.sim_time - s.stream_time;
  $("#hkpis").innerHTML =
    kpi("Log head offset", N(s.log_head)) + kpi("Committed offset", N(s.committed_offset), s.processor_paused ? "processor paused" : "processor running") +
    kpi("Lag", N(s.lag) + " events") + kpi("Stream time", hhmm(s.stream_time), `${N(behind / 60, 1)} min behind the clock`) +
    kpi("Latency p50 / p95", `${N(s.last_batch.latency_p50_ms)} / ${N(s.last_batch.latency_p95_ms)} ms`, "log append to processed") +
    kpi("Events processed", N(s.processed_total));
}
async function loadHealth() {
  if (SNAP) renderHealthKpis(SNAP);
  const m = await api("/api/metrics?hours=4");
  const w = m.windows;
  const cfg = { type: "bar", data: { labels: w.map((x) => x.label), datasets: [
    { label: "GPS pings", data: w.map((x) => x.gps), backgroundColor: "#2563eb", stack: "a" },
    { label: "Order changes", data: w.map((x) => x.orders), backgroundColor: "#14a3a3", stack: "a" },
    { label: "Dock events", data: w.map((x) => x.dock), backgroundColor: "#c9a227", stack: "a" },
    { label: "Late pings dropped", data: w.map((x) => x.late_dropped), backgroundColor: "#c2410c", stack: "a" }] },
    options: { animation: false, scales: { x: { stacked: true }, y: { stacked: true } } } };
  if (typeof Chart !== "undefined") { if (thruChart) thruChart.destroy(); thruChart = new Chart($("#c-thru"), cfg); }
  $("#topics").innerHTML = `<table><tbody>${m.topics.map((t) => `<tr><td>${esc(t.topic)}</td><td class="num">${N(t.n)}</td></tr>`).join("")}</tbody></table>
    <p class="small muted">Pings that arrive more than 10 minutes behind the stream clock are counted as late and left out of the windows. Later pings within that bound still count, but never move a vehicle backwards.</p>`;
}
$("#pause").addEventListener("click", async () => { const r = await post("/api/control/processor", { paused: !SNAP.processor_paused }); toast(r.message); });
$("#replay").addEventListener("click", async () => { $("#replay").disabled = true; try { const r = await post("/api/control/replay"); toast(r.message); } finally { $("#replay").disabled = false; } });
$("#reset").addEventListener("click", async () => { const r = await post("/api/control/reset"); toast(r.message); REF = await api("/api/reference"); drawBase(); });
$("#speed").addEventListener("change", async () => { const r = await post("/api/control/speed", { value: +$("#speed").value }); toast(r.message, 2500); });
$("#bd").addEventListener("click", async () => { const r = await post("/api/control/breakdown", { vehicle_id: $("#bd-vehicle").value, minutes: 75 }); toast(r.message); });

// ---------------------------------------------------------------- history
async function loadHistory() {
  const h = await api("/api/history");
  const tbl = (rows, label) => `<table><thead><tr><th>${label}</th><th class="num">Delivered</th><th class="num">On time</th><th class="num">On-time %</th><th class="num">Avg minutes late (late ones)</th><th class="num">Failed</th></tr></thead><tbody>` +
    rows.map((r) => `<tr><td>${esc(r.key)}</td><td class="num">${N(r.delivered)}</td><td class="num">${N(r.on_time)}</td><td class="num">${PCT(r.on_time_pct)}</td><td class="num">${N(r.avg_late_min)}</td><td class="num">${N(r.failed)}</td></tr>`).join("") + "</tbody></table>";
  $("#h-day").innerHTML = tbl(h.by_day, "Day") + `<p class="small muted">${N(h.events_scanned)} order events scanned.</p>`;
  $("#h-route").innerHTML = tbl(h.by_route, "Route");
}

// ---------------------------------------------------------------- connection
let lastDay = null;
async function onSnap(s) {
  if (s.day !== lastDay) { REF = await api("/api/reference"); drawBase(); lastDay = s.day; }
  render(s);
}
function connect() {
  if (window.EventSource) {
    const es = new EventSource("/api/stream");
    es.onmessage = (m) => { $("#live-dot").classList.remove("off"); onSnap(JSON.parse(m.data)); };
    es.onerror = () => { $("#live-dot").classList.add("off"); };
  } else {
    setInterval(async () => onSnap(await api("/api/live")), 1500);
  }
}
setInterval(() => { if (current !== "live" && current !== "history") loadTab(); }, 5000);
connect();
