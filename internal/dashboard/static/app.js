"use strict";

const REFRESH_MS = 1000;
const WINDOW_MS = 120_000;
const PAGE = 25;
const MAX_ROWS = 500;
const MARKS = { pending: "○", running: "▶", succeeded: "✓", dead: "✕" };

const $ = (id) => document.getElementById(id);
const fmt = new Intl.NumberFormat("en", { notation: "compact", maximumFractionDigits: 1 });
const full = new Intl.NumberFormat("en");

const samples = []; // {t, ready}
const rows = new Map(); // job id -> {json, tr}
let limit = PAGE;
let hoverX = null;

async function api(path, options) {
  const res = await fetch(path, options);
  const body = res.status === 204 ? null : await res.json();
  if (!res.ok) throw new Error(body.error);
  return body;
}

// Tiles

function renderStats(stats) {
  for (const [state, n] of Object.entries(stats)) {
    $(state).textContent = fmt.format(n);
    $(state).title = full.format(n);
  }
  const now = Date.now();
  samples.push({ t: now, ready: stats.ready });
  while (samples[0].t < now - WINDOW_MS) samples.shift();
  renderChart();
}

// Chart

function svg(name, attrs, text) {
  const el = document.createElementNS("http://www.w3.org/2000/svg", name);
  for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
  if (text !== undefined) el.textContent = text;
  return el;
}

// niceMax rounds up to 1, 2 or 5 times a power of ten, with room for a whole
// number at the half-way gridline.
function niceMax(v) {
  if (v <= 2) return 2;
  const p = 10 ** Math.floor(Math.log10(v));
  return [1, 2, 5, 10].map((m) => m * p).find((m) => m >= v && m % 2 === 0) ?? 10 * p;
}

function renderChart() {
  const el = document.querySelector("#chart svg");
  const { width, height } = el.getBoundingClientRect();
  if (!width || !samples.length) return;
  const left = 40, right = width - 8, top = 8, bottom = height - 20;
  const end = samples.at(-1).t;
  const max = niceMax(Math.max(...samples.map((s) => s.ready)));
  const x = (t) => right - ((end - t) / WINDOW_MS) * (right - left);
  const y = (v) => bottom - (v / max) * (bottom - top);

  const nodes = [];
  for (const v of [0, max / 2, max]) {
    nodes.push(svg("line", { x1: left, x2: right, y1: y(v), y2: y(v), class: v ? "grid" : "axis" }));
    nodes.push(svg("text", { x: left - 6, y: y(v) + 4, "text-anchor": "end" }, fmt.format(v)));
  }
  nodes.push(svg("text", { x: left, y: height - 4 }, "2 min ago"));
  nodes.push(svg("text", { x: right, y: height - 4, "text-anchor": "end" }, "now"));
  nodes.push(svg("path", { class: "line", d: samples.map((s, i) => `${i ? "L" : "M"}${x(s.t)},${y(s.ready)}`).join("") }));

  let at = samples.at(-1);
  const tip = $("tooltip");
  tip.hidden = hoverX === null;
  if (hoverX !== null) {
    at = samples.reduce((a, b) => (Math.abs(x(b.t) - hoverX) < Math.abs(x(a.t) - hoverX) ? b : a));
    nodes.push(svg("line", { x1: x(at.t), x2: x(at.t), y1: top, y2: bottom, class: "axis" }));
    tip.querySelector("strong").textContent = `${full.format(at.ready)} ready`;
    tip.querySelector("span").textContent = new Date(at.t).toLocaleTimeString();
    const room = x(at.t) + 8 + tip.offsetWidth < width;
    tip.style.left = `${room ? x(at.t) + 8 : x(at.t) - 8 - tip.offsetWidth}px`;
  }
  nodes.push(svg("circle", { class: "dot", cx: x(at.t), cy: y(at.ready), r: 4 }));
  el.replaceChildren(...nodes);
}

$("chart").addEventListener("pointermove", (e) => {
  hoverX = e.clientX - $("chart").getBoundingClientRect().left;
  renderChart();
});
$("chart").addEventListener("pointerleave", () => { hoverX = null; renderChart(); });
addEventListener("resize", renderChart);

// Table

function cell(text, className) {
  const td = document.createElement("td");
  td.textContent = text ?? "";
  if (className) td.className = className;
  if (className === "clip") td.title = text ?? "";
  return td;
}

function action(label, job, path, options) {
  const b = document.createElement("button");
  b.textContent = label;
  b.setAttribute("aria-label", `${label} job ${job.id}`);
  b.addEventListener("click", async () => {
    b.disabled = true;
    try {
      await api(path, options);
    } catch (err) {
      setStatus(`${label} failed: ${err.message}`);
    }
    b.disabled = false;
    refresh();
  });
  return b;
}

function stateLabel(job) {
  if (job.state === "pending" && new Date(job.run_at) > Date.now()) {
    return `due ${new Date(job.run_at).toLocaleTimeString()}`;
  }
  return job.state;
}

function renderRow(job) {
  const tr = document.createElement("tr");
  const state = cell("", job.state);
  const mark = document.createElement("span");
  mark.className = "mark";
  mark.setAttribute("aria-hidden", "true");
  mark.textContent = MARKS[job.state];
  state.append(mark, stateLabel(job));
  const actions = cell("", "actions");
  if (job.state === "dead") {
    actions.append(action("Requeue", job, `/v1/jobs/${job.id}/requeue`, { method: "POST" }));
  }
  if (job.state === "dead" || job.state === "pending") {
    actions.append(action("Delete", job, `/v1/jobs/${job.id}`, { method: "DELETE" }));
  }
  tr.append(cell(job.id), cell(job.type), state, cell(`${job.attempt} / ${job.max_attempts}`), cell(job.worker),
    cell(job.payload === null ? "" : JSON.stringify(job.payload), "clip"), cell(job.last_error, "clip"), actions);
  return tr;
}

function renderJobs({ jobs, next_before }) {
  // Keep unchanged rows so that focus and text selection survive a refresh.
  const focused = document.activeElement;
  const seen = new Set();
  const trs = jobs.map((job) => {
    seen.add(job.id);
    const json = JSON.stringify(job) + stateLabel(job);
    let row = rows.get(job.id);
    if (row?.json !== json) rows.set(job.id, (row = { json, tr: renderRow(job) }));
    return row.tr;
  });
  for (const id of rows.keys()) if (!seen.has(id)) rows.delete(id);
  const body = $("jobs");
  if (trs.length !== body.children.length || trs.some((tr, i) => tr !== body.children[i])) {
    body.replaceChildren(...trs);
    if (focused?.isConnected) focused.focus({ preventScroll: true });
  }
  $("empty").hidden = jobs.length > 0;
  $("more").hidden = !next_before || limit >= MAX_ROWS;
}

$("state").addEventListener("change", () => { limit = PAGE; refresh(); });
$("more").addEventListener("click", () => { limit = Math.min(limit + PAGE, MAX_ROWS); refresh(); });

// Refresh loop

let errorUntil = 0;
function setStatus(text) {
  $("status").textContent = text;
  errorUntil = Date.now() + 4000;
}

let latest = 0;
async function refresh() {
  const mine = ++latest;
  try {
    const query = new URLSearchParams({ limit });
    if ($("state").value) query.set("state", $("state").value);
    const [stats, list] = await Promise.all([api("/v1/stats"), api(`/v1/jobs?${query}`)]);
    if (mine !== latest) return; // a newer refresh, perhaps with another filter, is under way
    renderStats(stats);
    renderJobs(list);
    if (Date.now() > errorUntil && $("status").textContent !== "Live") $("status").textContent = "Live";
  } catch (err) {
    setStatus(`Not updating: ${err.message}`);
  }
}

document.addEventListener("visibilitychange", () => { if (!document.hidden) refresh(); });

(async function loop() {
  if (!document.hidden || !samples.length) await refresh(); // idle in background tabs
  setTimeout(loop, REFRESH_MS);
})();
