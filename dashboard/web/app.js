"use strict";

const FAILPOINTS = ["mid_batch", "after_output_put", "after_redis", "after_ckpt_data", "after_ckpt_pointer"];
const $ = (sel) => document.querySelector(sel);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]));
const fmt = (n) => Math.round(n ?? 0).toLocaleString();
const dollars = (micros) => "$" + (micros / 1e6).toFixed(2);

function lagCell(ms) {
  if (ms < 0) return `<td class="num muted">–</td>`;
  const cls = ms > 30000 ? "lag-bad" : ms > 10000 ? "lag-warn" : "";
  return `<td class="num ${cls}">${(ms / 1000).toFixed(1)}s</td>`;
}

let toastTimer;
function toast(text) {
  const t = $("#toast");
  t.textContent = text;
  t.classList.add("show");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => t.classList.remove("show"), 2500);
}

async function post(url, body) {
  const r = await fetch(url, {method: "POST", headers: {"Content-Type": "application/json"},
    body: body === undefined ? undefined : JSON.stringify(body)});
  if (!r.ok) throw new Error((await r.text()) || r.statusText);
  return r;
}

function renderStats(s) {
  const per = s.per_sec, tot = s.totals;
  const inRate = (per.input_impression || 0) + (per.input_click || 0);
  const items = [
    ["records in/s", fmt(inRate)],
    ["billable/s", fmt(per.output_BILLABLE)],
    ["billable total", fmt(tot.output_BILLABLE)],
    ["unjoined total", fmt(tot.output_UNJOINED)],
    ["quarantined total", fmt(tot.output_QUARANTINED_TIMESTAMP)],
    ["p99 latency", s.p99_latency_ms ? (s.p99_latency_ms / 1000).toFixed(2) + "s" : "–"],
    ["fenced", fmt(tot.fenced), tot.fenced > 0],
    ["nondeterminism", fmt(tot.nondeterminism_detected), tot.nondeterminism_detected > 0],
    ["spend gap", fmt(tot.redis_spend_gap), tot.redis_spend_gap > 0],
  ];
  $("#stats").innerHTML = items.map(([k, v, alert]) =>
    `<div class="stat ${alert ? "alert" : ""}"><div class="v">${v}</div><div class="k">${k}</div></div>`).join("");
}

function renderPartitions(parts) {
  $("#partitions tbody").innerHTML = parts.map((p) => `<tr>
    <td>${p.partition}</td>
    <td>${esc(p.owner)}${p.others ? `<div class="zombie">also: ${esc(p.others.join(", "))}</div>` : ""}</td>
    <td class="num">${p.generation || "–"}</td>
    <td class="state-${esc(p.state)}">${esc(p.state)}</td>
    <td class="num">${fmt(p.next_imp_offset)}</td>
    <td class="num">${fmt(p.next_click_offset)}</td>
    ${lagCell(p.imp_lag_ms)}${lagCell(p.click_lag_ms)}
    <td class="num">${fmt(p.impressions_stored)}</td>
    <td class="num">${fmt(p.parked_clicks)}</td>
    <td class="num">${fmt(p.batch_seq)}</td></tr>`).join("") ||
    `<tr><td colspan="11" class="muted">no partitions reported</td></tr>`;
}

// Worker cards keep their DOM (so a half-typed probability survives the
// next frame); only the status line is rewritten.
let workerKey = "";
function renderWorkers(workers) {
  const key = workers.map((w) => w.id).join(",");
  const box = $("#workers");
  if (key !== workerKey) {
    workerKey = key;
    box.innerHTML = workers.map((w) => `<div class="worker" data-id="${esc(w.id)}">
      <div class="head"><span class="name">${esc(w.name)}</span><span class="status muted"></span></div>
      <div class="err"></div>
      <div class="row">
        <button data-act="kill" class="danger">Kill</button>
        <button data-act="pause">Freeze</button>
        <button data-act="unpause">Unfreeze</button>
        <button data-act="start">Start</button>
        <button data-act="drain">Drain</button>
      </div>
      <form class="row fp">
        <select name="name">${FAILPOINTS.map((f) => `<option>${f}</option>`).join("")}</select>
        <label>p <input name="p" type="number" min="0" max="1" step="0.001" value="0.01"></label>
        <button>Arm failpoint</button>
      </form></div>`).join("") || `<p class="muted">no worker containers found</p>`;
  }
  for (const w of workers) {
    const card = box.querySelector(`[data-id="${CSS.escape(w.id)}"]`);
    if (!card) continue;
    const owned = (w.partitions || []).map((p) => p.partition).join(", ");
    card.querySelector(".status").textContent =
      `${w.state}${w.worker_id ? " · " + w.worker_id : ""}${owned ? " · partitions " + owned : ""}`;
    card.querySelector(".err").textContent = w.error || "";
  }
}

$("#workers").addEventListener("click", async (e) => {
  const act = e.target.dataset.act;
  if (!act) return;
  const id = e.target.closest(".worker").dataset.id;
  try {
    await post(`/api/workers/${encodeURIComponent(id)}/${act}`);
    toast(`${act}: sent`);
  } catch (err) { toast(`${act} failed: ${err.message}`); }
});

$("#workers").addEventListener("submit", async (e) => {
  e.preventDefault();
  const f = e.target, id = f.closest(".worker").dataset.id;
  try {
    await post(`/api/workers/${encodeURIComponent(id)}/failpoint`,
      {name: f.name.value, probability: Number(f.p.value)});
    toast(`failpoint ${f.name.value} armed`);
  } catch (err) { toast(`failpoint failed: ${err.message}`); }
});

let campaignKey = "";
function renderCampaigns(cs) {
  $("#campaigns").innerHTML = cs.map((c) => {
    const pct = c.budget_micros > 0 ? Math.min(100, 100 * c.spend_micros / c.budget_micros) : 0;
    const over = c.budget_micros > 0 && c.spend_micros >= c.budget_micros;
    return `<div class="bar"><span>campaign ${c.id}</span>
      <div class="track"><div class="fill ${over ? "over" : ""}" style="width:${pct}%"></div></div>
      <span class="num">${dollars(c.spend_micros)} / ${dollars(c.budget_micros)}</span></div>`;
  }).join("") || `<p class="muted">no budgets in Redis</p>`;
  const key = cs.map((c) => c.id).join(",");
  if (key !== campaignKey) {
    campaignKey = key;
    $("#budget select").innerHTML = cs.map((c) => `<option value="${c.id}">${c.id}</option>`).join("");
  }
}

$("#budget").addEventListener("submit", async (e) => {
  e.preventDefault();
  const f = e.target;
  try {
    await post("/api/budget", {campaign_id: Number(f.campaign.value),
      budget_micros: Math.round(Number(f.dollars.value) * 1e6)});
    toast(`campaign ${f.campaign.value} budget set`);
  } catch (err) { toast(`budget failed: ${err.message}`); }
});

// Knobs: one input per knob; pause_partition is "topic:partition" or empty.
async function loadKnobs() {
  const r = await fetch("/api/knobs");
  if (!r.ok) { $("#knobs").innerHTML = `<span class="muted">generator unavailable</span>`; return; }
  const k = await r.json();
  const pp = k.pause_partition ? `${k.pause_partition.topic}:${k.pause_partition.partition}` : "";
  $("#knobs").innerHTML = Object.entries(k).map(([name, v]) => name === "pause_partition"
    ? `<label>${name} <input name="${name}" value="${esc(pp)}" placeholder="impressions:3"></label>`
    : `<label>${name} <input name="${name}" type="number" step="any" value="${v}"></label>`).join("") +
    `<button>Apply knobs</button>`;
}

$("#knobs").addEventListener("submit", async (e) => {
  e.preventDefault();
  const body = {};
  for (const input of e.target.querySelectorAll("input")) {
    if (input.name === "pause_partition") {
      const [topic, p] = input.value.split(":");
      body.pause_partition = input.value.trim() ? {topic, partition: Number(p)} : null;
    } else {
      body[input.name] = Number(input.value);
    }
  }
  try {
    await post("/api/knobs", body);
    toast("knobs applied");
    loadKnobs();
  } catch (err) { toast(`knobs failed: ${err.message}`); }
});

function renderGenerator(s) {
  const g = s.generator;
  $("#genstats").textContent = s.generator_error ? `unavailable: ${s.generator_error}` : g
    ? `clicks ${fmt(g.clicks)} · suppressed ${fmt(g.suppressed)} · held ${fmt(g.held)}` +
      (g.excluded && g.excluded.length ? ` · excluded campaigns ${g.excluded.join(", ")}` : "")
    : "";
}

function renderEvents(events) {
  $("#events").innerHTML = events.slice().reverse().map((e) =>
    `<li class="${esc(e.kind)}"><span class="t">${esc(e.time)}</span>${esc(e.text)}</li>`).join("");
}

function connect() {
  const es = new EventSource("/api/stream");
  es.onopen = () => { $("#conn").textContent = "live"; $("#conn").className = "pill ok"; };
  es.onerror = () => { $("#conn").textContent = "reconnecting"; $("#conn").className = "pill bad"; };
  es.onmessage = (m) => {
    const s = JSON.parse(m.data);
    $("#run").textContent = `run ${s.run_id}`;
    $("#clock").textContent = s.time;
    renderStats(s);
    renderPartitions(s.partitions || []);
    renderWorkers(s.workers || []);
    renderCampaigns(s.campaigns || []);
    renderGenerator(s);
    renderEvents(s.events || []);
  };
}

connect();
loadKnobs();
