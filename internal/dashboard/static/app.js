"use strict";

const $ = (id) => document.getElementById(id);
const state = { summary: null, flights: null, latency: [] };
const COLORS = {
  p50: "#63b3ed",
  p95: "#f6ad55",
  p99: "#fc8181",
  eps: "rgba(79, 209, 197, 0.45)",
  grid: "#1b2430",
  axis: "#6b7c90",
};

function fmt(value, digits = 0) {
  const n = Number(value || 0);
  return n.toLocaleString(undefined, {
    maximumFractionDigits: digits,
    minimumFractionDigits: digits,
  });
}

function text(id, value) {
  const el = $(id);
  if (el) el.textContent = value;
}

function timeShort(value) {
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return "—";
  return d.toLocaleTimeString([], { hour12: false });
}

function timeHM(value) {
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return "";
  return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hour12: false });
}

function setConn(kind, label) {
  const dot = $("conn-dot");
  if (dot) dot.className = "dot " + kind;
  text("conn-label", label);
}

function updateSummary(s) {
  if (!s) return;
  state.summary = s;
  text("kpi-throughput", fmt(s.throughput_eps, 1));
  text("kpi-events", `${fmt(s.events_persisted_5m)} events in 5m`);
  text("kpi-p50", fmt(s.latency_p50_ms, 1));
  text("kpi-p95", fmt(s.latency_p95_ms, 1));
  text("kpi-p99", fmt(s.latency_p99_ms, 1));
  text("kpi-max", `pre-send max ${fmt(s.max_latency_ms, 1)} ms`);
  text("kpi-lag", s.lag_available ? fmt(s.total_lag) : "—");
  text("kpi-dlq", fmt(s.dlq_error_rate_pct, 2));
  text("kpi-dlq-count", `${fmt(s.dlq_events_5m)} dead letters`);
  text("kpi-aircraft", fmt(s.active_aircraft));
  text("foot-updated", "updated " + timeShort(s.updated_at));
}

function updateFlights(f) {
  if (!f) return;
  state.flights = f;
  text("kpi-aircraft", fmt(f.active_aircraft));
  text("kpi-traffic", `airborne ${fmt(f.airborne)} · ground ${fmt(f.on_ground)} · unknown ${fmt(f.unknown)}`);
}

function cell(value, className) {
  const td = document.createElement("td");
  if (className) td.className = className;
  td.textContent = value == null || value === "" ? "—" : String(value);
  return td;
}

function badge(label, kind) {
  const span = document.createElement("span");
  span.className = "badge " + kind;
  span.textContent = label;
  return span;
}

function detailsCell(value) {
  const td = document.createElement("td");
  const details = document.createElement("details");
  const summary = document.createElement("summary");
  summary.textContent = "view";
  const pre = document.createElement("pre");
  pre.textContent = value == null || value === "" ? "—" : String(value);
  details.append(summary, pre);
  td.appendChild(details);
  return td;
}

function emptyRow(colspan, message) {
  const tr = document.createElement("tr");
  tr.className = "empty";
  const td = document.createElement("td");
  td.colSpan = colspan;
  td.textContent = message;
  tr.appendChild(td);
  return tr;
}

function appendReport(body, tr, expanded, event) {
  const key = event.drift_time
    ? [event.drift_time, event.field_path, event.drift_kind, event.expected_type, event.observed_type]
    : [event.topic, event.partition, event.offset];
  tr.dataset.key = JSON.stringify(key);
  tr.querySelector("details").open = expanded.has(tr.dataset.key);
  body.appendChild(tr);
}

function updateDrift(rows) {
  const body = $("drift-body");
  if (!body) return;
  text("drift-count", fmt(rows.length));
  const expanded = new Set(Array.from(body.querySelectorAll("details[open]"), d => d.closest("tr").dataset.key));
  body.replaceChildren();
  if (!rows.length) {
    body.appendChild(emptyRow(6, "waiting for drift alerts"));
    return;
  }
  for (const event of rows) {
    const tr = document.createElement("tr");
    const kind = (event.drift_kind || "unknown").replaceAll("_", " ").toUpperCase();
    const types = `${event.expected_type || "—"} → ${event.observed_type || "—"}`;
    const kindCell = document.createElement("td");
    kindCell.appendChild(badge(kind, event.drift_kind || "unknown"));
    tr.append(
      cell(timeShort(event.drift_time), "time"),
      kindCell,
      cell(event.field_path, "field"),
      cell(types, "types"),
      cell(fmt(event.occurrence_count), "num"),
      detailsCell(event.sample_value)
    );
    appendReport(body, tr, expanded, event);
  }
}

function updateDLQ(rows) {
  const body = $("dlq-body");
  if (!body) return;
  text("dlq-count", fmt(rows.length));
  const expanded = new Set(Array.from(body.querySelectorAll("details[open]"), d => d.closest("tr").dataset.key));
  body.replaceChildren();
  if (!rows.length) {
    body.appendChild(emptyRow(5, "no dead letters"));
    return;
  }
  for (const event of rows) {
    const tr = document.createElement("tr");
    const reason = document.createElement("td");
    reason.appendChild(badge((event.error_category || "unknown").replaceAll("_", " "), event.error_category || "unknown"));
    const message = cell(event.error_message, "msg");
    message.title = event.error_message || "";
    tr.append(
      cell(timeShort(event.failed_at), "time"),
      reason,
      cell(`${event.partition}/${event.offset}`, "field"),
      message,
      detailsCell(event.raw_payload)
    );
    appendReport(body, tr, expanded, event);
  }
}

function drawChart() {
  const canvas = $("chart");
  if (!canvas) return;
  const rect = canvas.getBoundingClientRect();
  if (!rect.width || !rect.height) return;

  const dpr = window.devicePixelRatio || 1;
  canvas.width = Math.round(rect.width * dpr);
  canvas.height = Math.round(rect.height * dpr);
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

  const w = rect.width;
  const h = rect.height;
  ctx.clearRect(0, 0, w, h);

  const points = state.latency.slice(-30);
  const pad = { l: 52, r: 58, t: 16, b: 26 };
  const innerW = w - pad.l - pad.r;
  const innerH = h - pad.t - pad.b;

  ctx.font = "11px ui-monospace, SFMono-Regular, Menlo, monospace";
  if (!points.length) {
    ctx.fillStyle = COLORS.axis;
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    ctx.fillText("waiting for rollup data…", w / 2, h / 2);
    return;
  }

  const maxLat = Math.max(10, ...points.map((p) => Number(p.p99_ms) || 0)) * 1.12;
  const maxEps = Math.max(1, ...points.map((p) => Number(p.events_per_sec) || 0)) * 1.15;
  const xAt = (i) => (points.length === 1 ? pad.l + innerW / 2 : pad.l + (i / (points.length - 1)) * innerW);
  const yLat = (v) => pad.t + innerH - (v / maxLat) * innerH;
  const yEps = (v) => pad.t + innerH - (v / maxEps) * innerH;

  ctx.textBaseline = "middle";
  for (let i = 0; i <= 4; i++) {
    const y = pad.t + (innerH * i) / 4;
    ctx.strokeStyle = COLORS.grid;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(pad.l, y);
    ctx.lineTo(w - pad.r, y);
    ctx.stroke();

    ctx.fillStyle = COLORS.axis;
    ctx.textAlign = "right";
    ctx.fillText((maxLat * (1 - i / 4)).toFixed(0), pad.l - 8, y);
    ctx.textAlign = "left";
    ctx.fillText((maxEps * (1 - i / 4)).toFixed(0), w - pad.r + 8, y);
  }

  ctx.beginPath();
  points.forEach((p, i) => {
    const x = xAt(i);
    const y = yEps(Number(p.events_per_sec) || 0);
    i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
  });
  ctx.lineTo(xAt(points.length - 1), pad.t + innerH);
  ctx.lineTo(xAt(0), pad.t + innerH);
  ctx.closePath();
  ctx.fillStyle = "rgba(79, 209, 197, 0.09)";
  ctx.fill();

  ctx.beginPath();
  points.forEach((p, i) => {
    const x = xAt(i);
    const y = yEps(Number(p.events_per_sec) || 0);
    i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
  });
  ctx.strokeStyle = COLORS.eps;
  ctx.lineWidth = 1;
  ctx.stroke();

  const line = (pick, color, width) => {
    ctx.beginPath();
    points.forEach((p, i) => {
      const x = xAt(i);
      const y = yLat(Number(pick(p)) || 0);
      i ? ctx.lineTo(x, y) : ctx.moveTo(x, y);
    });
    ctx.strokeStyle = color;
    ctx.lineWidth = width;
    ctx.stroke();
  };
  line((p) => p.p50_ms, COLORS.p50, 1.5);
  line((p) => p.p95_ms, COLORS.p95, 1.5);
  line((p) => p.p99_ms, COLORS.p99, 1.7);

  const step = Math.max(1, Math.ceil(points.length / 6));
  ctx.fillStyle = COLORS.axis;
  ctx.textAlign = "center";
  ctx.textBaseline = "top";
  for (let i = 0; i < points.length; i += step) {
    ctx.fillText(timeHM(points[i].minute), xAt(i), h - pad.b + 8);
  }
}

function apply(payload) {
  if (!payload) return;
  if (payload.summary) updateSummary(payload.summary);
  if (payload.flights) updateFlights(payload.flights);
  if (Array.isArray(payload.latency)) {
    state.latency = payload.latency;
    drawChart();
  }
  if (Array.isArray(payload.drift)) updateDrift(payload.drift);
  if (Array.isArray(payload.dlq)) updateDLQ(payload.dlq);
}

async function getJSON(url) {
  const response = await fetch(url, { cache: "no-store" });
  if (!response.ok) throw new Error(`${url}: ${response.status}`);
  return response.json();
}

async function bootstrap() {
  try {
    const [summary, latency, drift, dlq, flights] = await Promise.all([
      getJSON("/api/summary"),
      getJSON("/api/latency?window=15m"),
      getJSON("/api/drift?limit=50"),
      getJSON("/api/dlq?limit=25"),
      getJSON("/api/flights/stats"),
    ]);
    apply({ summary, latency, drift, dlq, flights });
  } catch (err) {
    console.warn("bootstrap failed", err);
  }
}

function connect() {
  const source = new EventSource("/api/stream");
  let lastFrame = 0;
  source.onopen = () => {
    lastFrame = Date.now();
    setConn("down", "waiting");
  };
  setInterval(() => {
    if (source.readyState === EventSource.OPEN && Date.now() - lastFrame > 6000) setConn("down", "stale");
  }, 1000);
  source.onerror = () => setConn("down", "reconnecting");
  source.onmessage = (event) => {
    try {
      apply(JSON.parse(event.data));
      lastFrame = Date.now();
      setConn("live", "live");
    } catch (err) {
      console.warn("bad stream frame", err);
    }
  };
}

function tickClock() {
  text("clock", new Date().toLocaleTimeString([], { hour12: false }));
}

new ResizeObserver(drawChart).observe(document.querySelector(".chart-wrap"));
window.addEventListener("resize", drawChart);
tickClock();
setInterval(tickClock, 1000);
bootstrap();
connect();
