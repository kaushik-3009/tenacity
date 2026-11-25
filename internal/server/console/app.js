// Tenacity console: a client of the server's /v1 API (ADR-0026).
// Everything from the server is rendered with textContent, never as HTML.
"use strict";

const APPROVAL_ACTIVITY = "agent.approval.requested";
const APPROVAL_PREFIX = "approval/";
const LLM_ACTIVITY = "agent.llm";
const KEY_STORE = "tenacity.apiKey";

// ---------- small helpers ----------

function h(tag, attrs, ...kids) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k === "class") el.className = v;
    else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "style") Object.assign(el.style, v);
    else el.setAttribute(k, v === true ? "" : v);
  }
  for (const kid of kids.flat()) {
    if (kid == null || kid === false) continue;
    el.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  }
  return el;
}

function getKey() {
  try { return sessionStorage.getItem(KEY_STORE) || ""; } catch { return ""; }
}
function setKey(k) {
  try { k ? sessionStorage.setItem(KEY_STORE, k) : sessionStorage.removeItem(KEY_STORE); } catch { /* storage blocked */ }
}

class APIError extends Error {
  constructor(status, code, message) { super(message); this.status = status; this.code = code; }
}

async function api(path, opts = {}) {
  const headers = { Accept: "application/json" };
  const key = getKey();
  if (key) headers.Authorization = "Bearer " + key;
  if (opts.body !== undefined) headers["Content-Type"] = "application/json";
  const res = await fetch(path, {
    method: opts.method || "GET",
    headers,
    body: opts.body === undefined ? undefined : JSON.stringify(opts.body),
    cache: "no-store",
  });
  if (res.status === 204) return null;
  const text = await res.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { /* not JSON */ }
  if (!res.ok) {
    throw new APIError(res.status, data && data.code || "http_" + res.status, data && data.message || text || res.statusText);
  }
  return data;
}

const fmtNum = (n) => Number(n || 0).toLocaleString();
function fmtDur(ms) {
  if (ms == null || !isFinite(ms)) return "–";
  if (ms < 1000) return Math.round(ms) + " ms";
  const s = ms / 1000;
  if (s < 60) return (s < 10 ? s.toFixed(1) : Math.round(s)) + " s";
  const m = Math.floor(s / 60), r = Math.round(s % 60);
  if (m < 60) return m + " min " + r + " s";
  const hr = Math.floor(m / 60);
  return hr + " h " + (m % 60) + " min";
}
function fmtAgo(t) {
  const ms = Date.now() - new Date(t).getTime();
  if (ms < 5000) return "just now";
  return fmtDur(ms).replace(/ \d+ s$/, "") + " ago";
}
const fmtTime = (t) => new Date(t).toLocaleString();
const nsToMs = (ns) => (ns || 0) / 1e6;

function pretty(raw) {
  if (raw == null) return "";
  if (typeof raw === "string") return raw;
  return JSON.stringify(raw, null, 2);
}
function brief(raw, max = 120) {
  if (raw == null) return "";
  const s = typeof raw === "string" ? JSON.stringify(raw) : JSON.stringify(raw);
  return s.length > max ? s.slice(0, max - 1) + "…" : s;
}

function badge(status) {
  const known = ["RUNNING", "COMPLETED", "FAILED", "CANCELED", "TERMINATED", "CONTINUED_AS_NEW"].includes(status);
  return h("span", { class: "badge " + (known ? "s-" + status : "s-other") }, status);
}

function errorView(err, retry) {
  if (err instanceof APIError && err.status === 401) {
    return h("div", { class: "panel empty" },
      h("h2", {}, "This server needs an API key"),
      h("p", { class: "muted" }, "It runs with -auth-keys. Create one with ",
        h("code", {}, "tenacity keygen -name me -role client"), " and paste it here."),
      h("button", { class: "btn", onclick: () => openKeyDialog(retry) }, "Enter API key"));
  }
  if (err instanceof APIError && err.status === 403) {
    return h("div", { class: "notice bad" }, "Your key's role may not do this: " + err.message);
  }
  return h("div", { class: "notice bad" }, String(err.message || err));
}

// ---------- shell: health, key dialog, routing ----------

const app = document.getElementById("app");
let stopView = () => {};

async function pollHealth() {
  const el = document.getElementById("health");
  try {
    const r = await fetch("/healthz", { cache: "no-store" });
    el.className = "health " + (r.ok ? "ok" : "down");
    el.lastChild.textContent = r.ok ? "server up" : "server error";
  } catch {
    el.className = "health down";
    el.lastChild.textContent = "unreachable";
  }
}

function openKeyDialog(after) {
  const dlg = document.getElementById("key-dialog");
  const input = document.getElementById("key-input");
  input.value = getKey();
  dlg.onclose = () => {
    if (dlg.returnValue === "save") setKey(input.value.trim());
    if (dlg.returnValue === "clear") setKey("");
    input.value = "";
    updateKeyButton();
    if (dlg.returnValue !== "cancel" && after) after();
  };
  dlg.showModal();
  input.focus();
}
function updateKeyButton() {
  document.getElementById("key-btn").textContent = getKey() ? "API key ✓" : "API key";
}

// every(fn, ms) runs fn now and then every ms until the view changes or fn
// returns STOP (e.g. the server wants a key: polling again cannot help).
const STOP = Symbol("stop");
function every(fn, ms) {
  let alive = true, timer = 0;
  const tick = async () => {
    if (!alive) return;
    let r;
    try { r = await fn(); } finally { if (alive && r !== STOP) timer = setTimeout(tick, ms); }
  };
  tick();
  return () => { alive = false; clearTimeout(timer); };
}
const needsKey = (e) => e instanceof APIError && e.status === 401;

function route() {
  stopView();
  stopView = () => {};
  const hash = location.hash.replace(/^#/, "") || "/";
  const [, page, ...rest] = hash.split("/");
  for (const a of document.querySelectorAll("nav a")) {
    a.classList.toggle("on", a.dataset.nav === (page === "run" || !page ? "runs" : page));
  }
  app.replaceChildren();
  if (page === "run" && rest.length) stopView = runView(decodeURIComponent(rest.join("/")));
  else if (page === "schedules") stopView = schedulesView();
  else if (page === "start") startView();
  else if (page === "system") stopView = systemView();
  else stopView = runsView(new URLSearchParams(hash.split("?")[1] || ""));
}

// ---------- runs list ----------

function runsView(params) {
  let status = params.get("status") || "";
  let filter = "";
  const counts = h("div", { class: "chips" });
  const body = h("div", {});
  const search = h("input", { type: "search", placeholder: "Filter by workflow ID or type", "aria-label": "Filter runs",
    oninput: (e) => { filter = e.target.value.trim().toLowerCase(); render(); } });
  const updated = h("span", { class: "faint" });
  app.append(
    h("div", { class: "row spread", style: { marginBottom: "16px" } },
      h("h1", {}, "Runs"), h("div", { class: "row" }, updated, search)),
    h("div", { style: { marginBottom: "12px" } }, counts),
    h("div", { class: "panel", style: { padding: "0" } }, body));

  let runs = [], err = null;
  function chips() {
    const by = { "": runs.length };
    for (const r of runs) by[r.status] = (by[r.status] || 0) + 1;
    counts.replaceChildren(...[["", "All"], ["RUNNING", "Running"], ["COMPLETED", "Completed"], ["FAILED", "Failed"], ["CANCELED", "Canceled"], ["TERMINATED", "Terminated"], ["CONTINUED_AS_NEW", "Continued"]]
      .map(([s, label]) => h("button", {
        class: "chip" + (s === status ? " on" : ""), type: "button",
        onclick: () => { status = s; location.hash = s ? "#/?status=" + s : "#/"; },
      }, label, s === status || !status ? h("b", {}, by[s] || 0) : null)));
  }
  function render() {
    chips();
    if (err) { body.replaceChildren(h("div", { style: { padding: "16px" } }, errorView(err, route))); return; }
    const shown = runs.filter((r) => !filter || r.workflow_id.toLowerCase().includes(filter) ||
      r.workflow_type.toLowerCase().includes(filter));
    if (!shown.length) {
      body.replaceChildren(h("div", { class: "empty" }, runs.length ? "No runs match the filter." : [
        "No runs yet. Start one from the ", h("a", { href: "#/start" }, "Start"), " page or with ",
        h("code", {}, "tenacity start -type Greeting -input '\"Ada\"'"), "."]));
      return;
    }
    body.replaceChildren(h("div", { class: "table-wrap" }, h("table", {},
      h("thead", {}, h("tr", {}, h("th", {}, "Workflow ID"), h("th", {}, "Type"), h("th", {}, "Status"),
        h("th", { class: "hide-sm" }, "Queue"), h("th", { class: "num hide-sm" }, "Events"),
        h("th", {}, "Started"), h("th", { class: "num" }, "Duration"))),
      h("tbody", {}, shown.map((r) => {
        const end = r.closed_at ? new Date(r.closed_at) : new Date();
        const open = () => { location.hash = "#/run/" + encodeURIComponent(r.workflow_id); };
        return h("tr", { class: "click", tabindex: "0", onclick: open, onkeydown: (e) => { if (e.key === "Enter") open(); } },
          h("td", {}, h("a", { href: "#/run/" + encodeURIComponent(r.workflow_id), class: "mono" }, r.workflow_id)),
          h("td", {}, r.workflow_type), h("td", {}, badge(r.status)),
          h("td", { class: "hide-sm mono" }, r.task_queue),
          h("td", { class: "num hide-sm" }, fmtNum(r.next_event_id - 1)),
          h("td", { title: fmtTime(r.created_at) }, fmtAgo(r.created_at)),
          h("td", { class: "num" }, fmtDur(end - new Date(r.created_at)), r.closed_at ? "" : " …"));
      })))));
  }
  return every(async () => {
    try {
      const q = status ? "?status=" + encodeURIComponent(status) + "&limit=200" : "?limit=200";
      runs = (await api("/v1/workflows" + q)).runs || [];
      err = null;
      updated.textContent = "updated " + new Date().toLocaleTimeString();
    } catch (e) { err = e; }
    render();
    if (needsKey(err)) return STOP;
  }, 3000);
}

// ---------- run detail ----------

// summarize turns a history into activities, timers, signals, approvals and
// LLM usage for the views below.
function summarize(events, run) {
  const acts = new Map(), timers = new Map(), children = new Map(), signals = [], approvals = [], answered = new Map();
  const llm = { calls: 0, input: 0, output: 0, unknown: 0 };
  const t0 = events.length ? new Date(events[0].time).getTime() : Date.now();
  for (const ev of events) {
    const t = new Date(ev.time).getTime() - t0;
    switch (ev.type) {
      case "ActivityScheduled": {
        acts.set(ev.seq, { seq: ev.seq, name: ev.activity_name, start: t, end: null, state: "open", fails: [], attempts: 1, key: ev.idempotency_key });
        if (ev.activity_name === APPROVAL_ACTIVITY) {
          approvals.push({ req: ev.input || {}, at: t, time: ev.time });
        }
        break;
      }
      case "ActivityAttemptFailed": {
        const a = acts.get(ev.seq);
        if (a) { a.fails.push({ t, msg: ev.failure && ev.failure.message }); a.attempts = Math.max(a.attempts, (ev.attempt || 1) + 1); }
        break;
      }
      case "ActivityCompleted":
      case "ActivityFailed": {
        const a = acts.get(ev.seq);
        if (a) { a.end = t; a.state = ev.type === "ActivityCompleted" ? "done" : "failed"; a.attempts = ev.attempt || a.attempts; }
        if (a && a.name === LLM_ACTIVITY) {
          llm.calls++;
          const u = ev.type === "ActivityCompleted" && ev.result && ev.result.usage;
          if (u) { llm.input += u.input_tokens || 0; llm.output += u.output_tokens || 0; } else llm.unknown++;
        }
        break;
      }
      case "TimerStarted": timers.set(ev.seq, { seq: ev.seq, start: t, end: null, dur: nsToMs(ev.timer_duration) }); break;
      case "TimerFired": { const tm = timers.get(ev.seq); if (tm) tm.end = t; break; }
      case "SignalReceived":
        signals.push({ t, name: ev.signal_name, payload: ev.input });
        if ((ev.signal_name || "").startsWith(APPROVAL_PREFIX)) answered.set(ev.signal_name.slice(APPROVAL_PREFIX.length), ev.input || {});
        break;
      case "ChildWorkflowScheduled":
        children.set(ev.seq, { seq: ev.seq, id: ev.child_workflow_id, type: ev.workflow_type, start: t, end: null, state: "starting", run: "" });
        break;
      case "ChildWorkflowStarted": { const c = children.get(ev.seq); if (c && c.state === "starting") { c.state = "open"; c.run = ev.child_run_id; } break; }
      case "ChildWorkflowCompleted":
      case "ChildWorkflowFailed": {
        const c = children.get(ev.seq);
        if (c) {
          c.end = t; c.run = ev.child_run_id || c.run;
          c.state = ev.type === "ChildWorkflowCompleted" ? "done" : (ev.child_status || "not started").toLowerCase().replace(/_/g, " ");
          c.failed = ev.type === "ChildWorkflowFailed";
        }
        break;
      }
    }
  }
  const closed = run && run.status !== "RUNNING";
  const now = closed && run.closed_at ? new Date(run.closed_at).getTime() - t0 : Date.now() - t0;
  const pending = closed ? [] : approvals.filter((a) => {
    if (answered.has(a.req.id)) return false;
    const timeout = nsToMs(a.req.timeout);
    return !timeout || a.at + timeout > now;
  });
  const first = events[0] || {}, last = events[events.length - 1] || {};
  const lineage = { parent: first.parent || null, from: first.continued_from_run_id || "", schedule: first.schedule_id || "",
    next: last.type === "WorkflowContinuedAsNew" ? last.new_run_id : "" };
  return { acts: [...acts.values()], timers: [...timers.values()], children: [...children.values()], lineage,
    signals, approvals, answered, pending, llm, t0, now };
}

function runView(id) {
  const head = h("div", {});
  const left = h("div", { class: "stack" });
  const right = h("div", { class: "stack" });
  app.append(
    h("div", { style: { marginBottom: "6px" } }, h("a", { href: "#/" }, "← Runs")),
    head, h("div", { class: "grid2", style: { marginTop: "16px" } }, left, right));

  const open = new Set(); // expanded event IDs
  let last = null;        // {run, events} from the latest poll
  let lastSig = "";
  let sidePanels = null;  // the right column, rebuilt only when the run changes

  function render(rebuildSide) {
    const { run, events } = last;
    const s = summarize(events, run);
    renderHead(run, s);
    left.replaceChildren(timelinePanel(s, run), eventsPanel(events, s.t0));
    if (rebuildSide || !sidePanels) {
      // Rebuilt only on new events, so a half-typed signal or note survives polling.
      sidePanels = [
        s.pending.length ? approvalsPanel(id, s.pending) : null,
        outcomePanel(run),
        relatedPanel(s),
        s.llm.calls ? llmPanel(s.llm) : null,
        run.status === "RUNNING" ? signalPanel(id) : null,
        run.status === "RUNNING" ? stopPanel(id, events) : null,
        detailsPanel(run),
      ].filter(Boolean);
      right.replaceChildren(...sidePanels);
    }
  }

  const stop = every(async () => {
    let run, hist;
    try {
      [run, hist] = await Promise.all([api("/v1/workflows/" + encodeURIComponent(id)),
        api("/v1/workflows/" + encodeURIComponent(id) + "/history")]);
    } catch (e) {
      head.replaceChildren(h("h1", { class: "mono" }, id));
      left.replaceChildren(errorView(e, route));
      right.replaceChildren();
      lastSig = "";
      return needsKey(e) ? STOP : undefined;
    }
    last = { run, events: hist.events || [] };
    const sig = run.status + ":" + last.events.length;
    if (sig !== lastSig) {
      lastSig = sig;
      render(true);
    } else if (run.status === "RUNNING") {
      render(false); // open bars and "so far" durations keep moving
    }
    if (run.status !== "RUNNING") stop();
  }, 2000);

  function renderHead(run, s) {
    const dur = (run.closed_at ? new Date(run.closed_at) : new Date()) - new Date(run.created_at);
    head.replaceChildren(
      h("div", { class: "row" }, h("h1", { class: "mono" }, run.workflow_id), badge(run.status),
        s.pending.length ? h("span", { class: "badge s-WAITING" }, "WAITING FOR APPROVAL") : null),
      h("div", { class: "row muted", style: { marginTop: "6px" } },
        h("span", {}, run.workflow_type), h("span", { class: "faint" }, "·"),
        h("span", {}, s.acts.length + " activities"), h("span", { class: "faint" }, "·"),
        h("span", {}, fmtDur(dur) + (run.closed_at ? "" : " so far")), h("span", { class: "faint" }, "·"),
        h("span", { title: fmtTime(run.created_at) }, "started " + fmtAgo(run.created_at))));
  }

  function timelinePanel(s, run) {
    const span = Math.max(s.now, 1);
    const pct = (t) => Math.min(100, Math.max(0, (t / span) * 100)) + "%";
    const rows = [];
    for (const a of s.acts) {
      const end = a.end == null ? s.now : a.end;
      const cls = "tl-bar " + (a.state === "failed" ? "failed" : a.state === "open" ? "open" : a.name === LLM_ACTIVITY ? "llm" : "");
      const title = `${a.name} #${a.seq}: ${fmtDur(end - a.start)}, ${a.attempts} attempt${a.attempts > 1 ? "s" : ""}` +
        (a.state === "open" ? " (running)" : "") + (a.fails.length ? "\nfailed attempts: " + a.fails.map((f) => f.msg).join("; ") : "");
      rows.push(h("div", { class: "tl-row" },
        h("div", { class: "tl-label", title }, a.name, h("span", { class: "faint" }, " #" + a.seq), a.attempts > 1 ? h("span", { class: "err" }, " ×" + a.attempts) : null),
        h("div", { class: "tl-track", title },
          h("div", { class: cls, style: { left: pct(a.start), width: `calc(${pct(end - a.start)} + 0px)` } }),
          a.fails.map((f) => h("div", { class: "tl-mark", style: { left: pct(f.t) }, title: "attempt failed: " + (f.msg || "") })))));
    }
    for (const tm of s.timers) {
      const end = tm.end == null ? Math.min(s.now, tm.start + tm.dur) : tm.end;
      rows.push(h("div", { class: "tl-row" },
        h("div", { class: "tl-label" }, "timer", h("span", { class: "faint" }, " #" + tm.seq)),
        h("div", { class: "tl-track", title: "timer " + fmtDur(tm.dur) + (tm.end == null ? " (pending)" : "") },
          h("div", { class: "tl-bar timer" + (tm.end == null ? " open" : ""), style: { left: pct(tm.start), width: pct(end - tm.start) } }))));
    }
    for (const c of s.children) {
      const end = c.end == null ? s.now : c.end;
      const title = `child ${c.type} ${c.id}: ${c.state}, ${fmtDur(end - c.start)}`;
      rows.push(h("div", { class: "tl-row" },
        h("div", { class: "tl-label", title }, h("a", { href: "#/run/" + encodeURIComponent(c.id) }, c.type), h("span", { class: "faint" }, " #" + c.seq)),
        h("div", { class: "tl-track", title },
          h("div", { class: "tl-bar child" + (c.failed ? " failed" : c.end == null ? " open" : ""), style: { left: pct(c.start), width: pct(end - c.start) } }))));
    }
    if (s.signals.length) {
      rows.push(h("div", { class: "tl-row" }, h("div", { class: "tl-label" }, "signals"),
        h("div", { class: "tl-track" }, s.signals.map((sg) =>
          h("div", { class: "tl-sig", style: { left: pct(sg.t) }, title: sg.name + " " + brief(sg.payload) })))));
    }
    return h("section", { class: "panel" },
      h("div", { class: "row spread" }, h("h2", {}, "Timeline"),
        h("div", { class: "legend" },
          h("span", {}, h("i", { style: { background: "var(--ok)" } }), "activity"),
          h("span", {}, h("i", { style: { background: "var(--accent)" } }), "model call"),
          s.children.length ? h("span", {}, h("i", { style: { background: "var(--run)" } }), "child workflow") : null,
          h("span", {}, h("i", { style: { background: "var(--bad)" } }), "failed attempt"),
          h("span", {}, h("i", { style: { background: "var(--warn)" } }), "timer, signal"))),
      rows.length ? h("div", { class: "tl" }, rows,
        h("div", { class: "tl-axis" }, h("span", {}, "0"), h("span", {}, fmtDur(span / 2)), h("span", {}, fmtDur(span))))
        : h("p", { class: "muted" }, "No activities yet."));
  }

  function eventsPanel(events, t0) {
    const rows = [];
    for (const ev of events) {
      const isOpen = open.has(ev.id);
      rows.push(h("tr", { class: "click", onclick: () => { isOpen ? open.delete(ev.id) : open.add(ev.id); render(false); } },
        h("td", { class: "num faint" }, ev.id),
        h("td", { class: "num faint mono", title: fmtTime(ev.time) }, "+" + fmtDur(new Date(ev.time).getTime() - t0)),
        h("td", {}, h("span", { class: "ev-type t-" + ev.type }, ev.type)),
        h("td", { class: "ev-detail" }, eventDetail(ev))));
      if (isOpen) rows.push(h("tr", { class: "ev-raw" }, h("td", { colspan: "4" }, h("pre", { class: "json" }, pretty(ev)))));
    }
    return h("section", { class: "panel", style: { padding: "16px 0 0" } },
      h("div", { class: "row spread", style: { padding: "0 16px" } },
        h("h2", {}, "Event log ", h("span", { class: "faint" }, "(" + events.length + ")")),
        h("span", { class: "faint" }, "click an event for its JSON")),
      h("div", { class: "table-wrap" }, h("table", {}, h("tbody", {}, rows))));
  }

  return stop;
}

function eventDetail(ev) {
  switch (ev.type) {
    case "WorkflowStarted": return `${ev.workflow_type} on ${ev.task_queue}, input ${brief(ev.input)}`;
    case "WorkflowTaskCompleted": return ev.worker_id ? "by " + ev.worker_id : "";
    case "ActivityScheduled": return `${ev.activity_name} #${ev.seq} ${brief(ev.input, 90)}`;
    case "ActivityAttemptFailed": return `${ev.activity_name || ""} #${ev.seq} attempt ${ev.attempt}: ${ev.failure ? ev.failure.message : ""}`;
    case "ActivityCompleted": {
      if (ev.activity_name === LLM_ACTIVITY && ev.result && ev.result.usage) {
        const u = ev.result.usage;
        return `#${ev.seq} model call: ${fmtNum(u.input_tokens)} in + ${fmtNum(u.output_tokens)} out tokens` + (ev.attempt > 1 ? `, attempt ${ev.attempt}` : "");
      }
      return `#${ev.seq}${ev.attempt > 1 ? " attempt " + ev.attempt : ""} → ${brief(ev.result, 100)}`;
    }
    case "ActivityFailed": return `#${ev.seq} after ${ev.attempt} attempt(s): ${ev.failure ? ev.failure.message : ""}`;
    case "TimerStarted": return `#${ev.seq} ${fmtDur(nsToMs(ev.timer_duration))}`;
    case "TimerFired": return `#${ev.seq}`;
    case "SignalReceived": return `${ev.signal_name} ${brief(ev.input, 90)}`;
    case "MarkerRecorded": {
      const name = ev.marker_name || "";
      if (name.startsWith("version/") && ev.input && typeof ev.input.version === "number")
        return `change ${name.slice(8)} → version ${ev.input.version}`;
      return `${name} ${brief(ev.input, 90)}`;
    }
    case "WorkflowCompleted": return "result " + brief(ev.result, 100);
    case "WorkflowFailed": return ev.failure ? ev.failure.message : "";
    case "WorkflowCancelRequested": return "reason: " + (ev.failure ? ev.failure.message : "");
    case "WorkflowTerminated": return "reason: " + (ev.failure ? ev.failure.message : "");
    case "WorkflowContinuedAsNew": return `next run ${(ev.new_run_id || "").slice(0, 8)}…, input ${brief(ev.input, 80)}`;
    case "ChildWorkflowScheduled": return `${ev.workflow_type} #${ev.seq} as ${ev.child_workflow_id} ${brief(ev.input, 60)}`;
    case "ChildWorkflowStarted": return `#${ev.seq} ${ev.child_workflow_id} started`;
    case "ChildWorkflowCompleted": return `#${ev.seq} ${ev.child_workflow_id} → ${brief(ev.result, 80)}`;
    case "ChildWorkflowFailed": return `#${ev.seq} ${ev.child_workflow_id} ${ev.child_status || "did not start"}: ${ev.failure ? ev.failure.message : ""}`;
  }
  return "";
}

// relatedPanel links the run's parent, the runs it continues and was
// continued by, its schedule and its children (ADR-0030).
function relatedPanel(s) {
  const L = s.lineage, rows = [];
  const runLink = (id) => h("a", { class: "mono", href: "#/run/" + encodeURIComponent(id) }, id);
  if (L.parent) rows.push(h("dt", {}, "Parent"), h("dd", {}, runLink(L.parent.workflow_id), h("span", { class: "faint" }, " step #" + L.parent.seq)));
  if (L.schedule) rows.push(h("dt", {}, "Schedule"), h("dd", {}, h("a", { class: "mono", href: "#/schedules" }, L.schedule)));
  if (L.from) rows.push(h("dt", {}, "Continues run"), h("dd", { class: "mono" }, L.from));
  if (L.next) rows.push(h("dt", {}, "Continued by run"), h("dd", { class: "mono" }, L.next));
  for (const c of s.children) {
    rows.push(h("dt", {}, "Child #" + c.seq), h("dd", {}, runLink(c.id), " ",
      h("span", { class: c.failed ? "err" : "faint" }, c.type + ", " + c.state)));
  }
  if (!rows.length) return null;
  return h("section", { class: "panel" }, h("h2", {}, "Related runs"), h("dl", { class: "kv" }, rows));
}

function approvalsPanel(id, pending) {
  return h("section", { class: "panel" }, h("h2", {}, "Waiting for approval"),
    pending.map((a) => {
      const note = h("input", { type: "text", placeholder: "Note (optional)", style: { flex: "1", minWidth: "120px" }, "aria-label": "Note" });
      const msg = h("div", { class: "err" });
      const decide = async (approved, btn) => {
        btn.disabled = true;
        try {
          await api("/v1/workflows/" + encodeURIComponent(id) + "/signal", { method: "POST", body: {
            name: APPROVAL_PREFIX + a.req.id, payload: { approved, by: "console", note: note.value.trim() || undefined } } });
          msg.className = "muted"; msg.textContent = approved ? "Approved." : "Rejected.";
        } catch (e) { msg.className = "err"; msg.textContent = e.message; btn.disabled = false; }
      };
      const timeout = nsToMs(a.req.timeout);
      return h("div", { class: "approval" },
        h("div", { class: "summary" }, a.req.summary || a.req.id),
        a.req.details ? h("pre", { class: "json", style: { marginBottom: "8px" } }, pretty(a.req.details)) : null,
        h("div", { class: "faint", style: { fontSize: "12px", marginBottom: "8px" } }, "request " + a.req.id + ", asked " + fmtAgo(a.time) +
          (timeout ? ", times out after " + fmtDur(timeout) : "")),
        h("div", { class: "row" }, note,
          h("button", { class: "btn good small", type: "button", onclick: (e) => decide(true, e.target) }, "Approve"),
          h("button", { class: "btn danger small", type: "button", onclick: (e) => decide(false, e.target) }, "Reject")),
        msg);
    }));
}

function outcomePanel(run) {
  if (run.status === "COMPLETED") return h("section", { class: "panel" }, h("h2", {}, "Result"), h("pre", { class: "json" }, pretty(run.result)));
  if (run.status === "FAILED") return h("section", { class: "panel" }, h("h2", { class: "err" }, "Failure"),
    h("pre", { class: "json" }, pretty(run.failure)));
  if (run.status === "CANCELED" || run.status === "TERMINATED") return h("section", { class: "panel" },
    h("h2", {}, run.status === "CANCELED" ? "Canceled" : "Terminated"),
    h("p", { class: "muted" }, run.status === "CANCELED" ? "The workflow stopped after a cancel request." : "An operator closed the run; no workflow code ran after that."),
    h("pre", { class: "json" }, pretty(run.failure)));
  if (run.status === "CONTINUED_AS_NEW") return h("section", { class: "panel" }, h("h2", {}, "Continued as new"),
    h("p", { class: "muted", style: { marginBottom: 0 } }, "This run closed and handed over to a new run of the same workflow ID with fresh history. ",
      "Opening ", h("a", { href: "#/run/" + encodeURIComponent(run.workflow_id) }, run.workflow_id), " shows the latest run."));
  if (run.last_task_failure) return h("section", { class: "panel" }, h("h2", { class: "err" }, "Last workflow task failed"),
    h("p", { class: "muted" }, "The workflow code failed on its last attempt (often a determinism error after a deploy). It is retried."),
    h("pre", { class: "json" }, pretty(run.last_task_failure)));
  return null;
}

function llmPanel(llm) {
  return h("section", { class: "panel" }, h("h2", {}, "Model usage"),
    h("div", { class: "stats" },
      h("div", { class: "stat" }, h("b", {}, fmtNum(llm.calls)), h("span", {}, "calls")),
      h("div", { class: "stat" }, h("b", {}, fmtNum(llm.input)), h("span", {}, "input tokens")),
      h("div", { class: "stat" }, h("b", {}, fmtNum(llm.output)), h("span", {}, "output tokens"))),
    llm.unknown ? h("p", { class: "muted", style: { marginBottom: "0" } }, llm.unknown + " call(s) failed or had an unknown outcome.") : null);
}

function signalPanel(id) {
  const name = h("input", { type: "text", placeholder: "signal name", "aria-label": "Signal name" });
  const payload = h("textarea", { placeholder: "payload JSON (optional)", "aria-label": "Signal payload" });
  const msg = h("div", { class: "muted", style: { fontSize: "12.5px" } });
  return h("section", { class: "panel" }, h("h2", {}, "Send a signal"),
    h("div", { class: "stack" }, name, payload,
      h("div", { class: "row spread" }, msg, h("button", { class: "btn small", type: "button", onclick: async (e) => {
        let body;
        try { body = payload.value.trim() ? JSON.parse(payload.value) : undefined; }
        catch { msg.className = "err"; msg.textContent = "Payload is not valid JSON."; return; }
        if (!name.value.trim()) { msg.className = "err"; msg.textContent = "Name the signal."; return; }
        e.target.disabled = true;
        try {
          await api("/v1/workflows/" + encodeURIComponent(id) + "/signal", { method: "POST", body: { name: name.value.trim(), payload: body } });
          msg.className = "muted"; msg.textContent = "Sent.";
        } catch (err) { msg.className = "err"; msg.textContent = err.message; }
        e.target.disabled = false;
      } }, "Send"))));
}

// stopPanel cancels (the workflow decides how to stop) or terminates (closed
// at once, no workflow code runs) the run (ADR-0029).
function stopPanel(id, events) {
  const asked = events.some((ev) => ev.type === "WorkflowCancelRequested");
  const reason = h("input", { type: "text", placeholder: "reason (recorded in history)", "aria-label": "Reason" });
  const msg = h("div", { class: "muted", style: { fontSize: "12.5px" } });
  async function send(what, btn) {
    if (what === "terminate" && !confirm("Terminate " + id + "? It closes at once; its workflow code does not run again.")) return;
    btn.disabled = true;
    try {
      await api("/v1/workflows/" + encodeURIComponent(id) + "/" + what, { method: "POST", body: { reason: reason.value.trim() } });
      msg.className = "muted"; msg.textContent = what === "cancel" ? "Cancel requested." : "Terminated.";
    } catch (err) { msg.className = "err"; msg.textContent = err.message; btn.disabled = false; }
  }
  return h("section", { class: "panel" }, h("h2", {}, "Stop this run"),
    h("p", { class: "muted", style: { fontSize: "12.5px", marginTop: 0 } }, asked
      ? "Cancel was requested; the workflow is stopping. Terminate closes it at once."
      : "Cancel asks the workflow to stop and lets it clean up. Terminate closes it at once."),
    h("div", { class: "stack" }, reason,
      h("div", { class: "row spread" }, msg, h("div", { class: "row" },
        asked ? null : h("button", { class: "btn small", type: "button", onclick: (e) => send("cancel", e.target) }, "Cancel"),
        h("button", { class: "btn danger small", type: "button", onclick: (e) => send("terminate", e.target) }, "Terminate")))));
}

function detailsPanel(run) {
  return h("section", { class: "panel" }, h("h2", {}, "Details"),
    h("dl", { class: "kv" },
      h("dt", {}, "Run ID"), h("dd", { class: "mono" }, run.run_id),
      h("dt", {}, "Type"), h("dd", {}, run.workflow_type),
      h("dt", {}, "Queue"), h("dd", { class: "mono" }, run.task_queue),
      h("dt", {}, "Tenant"), h("dd", {}, run.tenant || "default"),
      h("dt", {}, "Started"), h("dd", {}, fmtTime(run.created_at)),
      h("dt", {}, "Closed"), h("dd", {}, run.closed_at ? fmtTime(run.closed_at) : "–")),
    h("p", { class: "muted", style: { fontSize: "12.5px", margin: "12px 0 0" } }, "Step through it locally: ",
      h("code", {}, "tenacity replay " + run.workflow_id)));
}

// ---------- start ----------

function startView() {
  const type = h("input", { type: "text", placeholder: "Greeting", required: true });
  const id = h("input", { type: "text", placeholder: "generated if empty" });
  const queue = h("input", { type: "text", value: "default" });
  const input = h("textarea", { placeholder: '"Ada"' });
  const msg = h("div", {});
  const form = h("form", { class: "panel stack", style: { maxWidth: "560px" }, onsubmit: async (e) => {
    e.preventDefault();
    let inp;
    try { inp = input.value.trim() ? JSON.parse(input.value) : null; }
    catch { msg.replaceChildren(h("div", { class: "notice bad" }, "Input is not valid JSON (a string needs quotes).")); return; }
    const wid = id.value.trim() || type.value.trim().toLowerCase() + "-" + Date.now();
    try {
      await api("/v1/workflows", { method: "POST", body: { workflow_id: wid, workflow_type: type.value.trim(), task_queue: queue.value.trim() || "default", input: inp } });
      location.hash = "#/run/" + encodeURIComponent(wid);
    } catch (err) { msg.replaceChildren(errorView(err, () => {})); }
  } },
    h("label", { class: "field" }, "Workflow type", type),
    h("label", { class: "field" }, "Workflow ID", id),
    h("label", { class: "field" }, "Task queue", queue),
    h("label", { class: "field" }, "Input (JSON)", input),
    h("div", { class: "row end" }, h("button", { class: "btn", type: "submit" }, "Start")), msg);
  app.append(h("h1", { style: { marginBottom: "16px" } }, "Start a workflow"), form,
    h("p", { class: "muted", style: { maxWidth: "560px" } }, "A worker on the queue must host the type. ",
      h("code", {}, "tenacity dev"), " runs Greeting, Flaky, FanOut, Reminder, GreetAll (child workflows) and Countdown (continue-as-new)."));
  type.focus();
}

// ---------- schedules (ADR-0030) ----------

function specText(spec) {
  if (spec.cron) return "cron " + spec.cron;
  return "every " + fmtDur(nsToMs(spec.every));
}

// parseEvery turns "90s", "15m", "2h" or "1h30m" into nanoseconds.
function parseEvery(s) {
  const m = s.trim().match(/^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$/);
  if (!s.trim() || !m) return null;
  const sec = (+(m[1] || 0)) * 3600 + (+(m[2] || 0)) * 60 + (+(m[3] || 0));
  return sec > 0 ? sec * 1e9 : null;
}

function schedulesView() {
  const body = h("div", { class: "panel", style: { padding: "0" } });
  const id = h("input", { type: "text", placeholder: "nightly-report", required: true });
  const type = h("input", { type: "text", placeholder: "Greeting", required: true });
  const when = h("input", { type: "text", placeholder: "0 9 * * 1-5   or   every 15m", required: true });
  const queue = h("input", { type: "text", value: "default" });
  const input = h("textarea", { placeholder: '"Ada"' });
  const overlap = h("select", {}, h("option", { value: "skip" }, "skip if the last run is still open"), h("option", { value: "allow" }, "start anyway"));
  const msg = h("div", {});
  const form = h("form", { class: "panel stack", onsubmit: async (e) => {
    e.preventDefault();
    let inp;
    try { inp = input.value.trim() ? JSON.parse(input.value) : null; }
    catch { msg.replaceChildren(h("div", { class: "notice bad" }, "Input is not valid JSON (a string needs quotes).")); return; }
    const w = when.value.trim();
    const spec = {};
    if (/^every\s+/i.test(w)) {
      const ns = parseEvery(w.replace(/^every\s+/i, ""));
      if (!ns) { msg.replaceChildren(h("div", { class: "notice bad" }, "Write an interval like every 90s, every 15m or every 1h30m.")); return; }
      spec.every = ns;
    } else spec.cron = w;
    try {
      await api("/v1/schedules", { method: "POST", body: { schedule_id: id.value.trim(), workflow_type: type.value.trim(),
        task_queue: queue.value.trim() || "default", input: inp, overlap: overlap.value, spec } });
      msg.replaceChildren(h("div", { class: "notice" }, "Created " + id.value.trim() + "."));
      id.value = "";
      refresh();
    } catch (err) { msg.replaceChildren(errorView(err, () => {})); }
  } },
    h("h2", {}, "New schedule"),
    h("label", { class: "field" }, "Schedule ID", id),
    h("label", { class: "field" }, "Workflow type", type),
    h("label", { class: "field" }, "When (cron in UTC, or every …)", when),
    h("label", { class: "field" }, "Task queue", queue),
    h("label", { class: "field" }, "Input (JSON)", input),
    h("label", { class: "field" }, "If the last run is still open", overlap),
    h("div", { class: "row end" }, h("button", { class: "btn", type: "submit" }, "Create")), msg);
  app.append(h("h1", { style: { marginBottom: "16px" } }, "Schedules"),
    h("div", { class: "grid2" }, body, form));

  async function act(sc, what, btn) {
    if (what === "delete" && !confirm("Delete schedule " + sc.schedule_id + "? Runs it started are kept.")) return;
    btn.disabled = true;
    try {
      const r = await api("/v1/schedules/" + encodeURIComponent(sc.schedule_id) + (what === "delete" ? "" : "/" + what),
        { method: what === "delete" ? "DELETE" : "POST" });
      if (what === "trigger" && r && r.workflow_id) { location.hash = "#/run/" + encodeURIComponent(r.workflow_id); return; }
    } catch (err) { alert(err.message); }
    refresh();
  }

  let list = [], err = null;
  function render() {
    if (err) { body.replaceChildren(h("div", { style: { padding: "16px" } }, errorView(err, route))); return; }
    if (!list.length) { body.replaceChildren(h("div", { class: "empty" }, "No schedules yet.")); return; }
    body.replaceChildren(h("div", { class: "table-wrap" }, h("table", {},
      h("thead", {}, h("tr", {}, h("th", {}, "Schedule"), h("th", {}, "When"), h("th", {}, "Next fire"),
        h("th", { class: "num" }, "Fires"), h("th", { class: "num" }, "Skipped"), h("th", {}, "Last run"), h("th", {}, ""))),
      h("tbody", {}, list.map((sc) => h("tr", {},
        h("td", {}, h("div", { class: "mono" }, sc.schedule_id), h("div", { class: "faint" }, sc.workflow_type + " on " + sc.task_queue)),
        h("td", { class: "mono" }, specText(sc.spec)),
        h("td", {}, sc.paused ? h("span", { class: "badge s-other" }, "PAUSED")
          : sc.next_fire_at ? h("span", { title: fmtTime(sc.next_fire_at) }, fmtTime(sc.next_fire_at)) : "–"),
        h("td", { class: "num" }, fmtNum(sc.fires)), h("td", { class: "num" }, fmtNum(sc.skips)),
        h("td", {}, sc.last_workflow_id ? h("a", { class: "mono", href: "#/run/" + encodeURIComponent(sc.last_workflow_id) }, sc.last_workflow_id) : "–"),
        h("td", {}, h("div", { class: "row end" },
          h("button", { class: "btn ghost small", type: "button", onclick: (e) => act(sc, sc.paused ? "unpause" : "pause", e.target) }, sc.paused ? "Resume" : "Pause"),
          h("button", { class: "btn ghost small", type: "button", onclick: (e) => act(sc, "trigger", e.target) }, "Run now"),
          h("button", { class: "btn danger small", type: "button", onclick: (e) => act(sc, "delete", e.target) }, "Delete")))))))));
  }
  async function refresh() {
    try { list = (await api("/v1/schedules")).schedules || []; err = null; } catch (e) { err = e; }
    render();
    return needsKey(err) ? STOP : undefined;
  }
  return every(refresh, 5000);
}

// ---------- system ----------

function systemView() {
  const body = h("div", { class: "stack" });
  app.append(h("h1", { style: { marginBottom: "16px" } }, "System"), body);
  return every(async () => {
    let stats, leases;
    try { [stats, leases] = await Promise.all([api("/v1/admin/store"), api("/v1/admin/leases")]); }
    catch (e) {
      body.replaceChildren(e instanceof APIError && e.status === 403
        ? h("div", { class: "notice" }, "System views need an admin key.") : errorView(e, route));
      return needsKey(e) || (e instanceof APIError && e.status === 403) ? STOP : undefined;
    }
    const shards = stats.shards || [];
    const sticky = stats.sticky || {};
    body.replaceChildren(
      h("section", { class: "panel" }, h("h2", {}, "Shards"),
        h("div", { class: "table-wrap" }, h("table", {},
          h("thead", {}, h("tr", {}, Object.keys(shards[0] || { shard: 0 }).map((k) => h("th", { class: "num" }, k.replace(/_/g, " "))))),
          h("tbody", {}, shards.map((sh) => h("tr", {}, Object.values(sh).map((v) =>
            h("td", { class: "num" }, typeof v === "object" ? brief(v, 60) : fmtNum(v))))))))),
      h("section", { class: "panel" }, h("h2", {}, "Sticky caches"),
        h("div", { class: "stats" }, Object.entries(sticky).map(([k, v]) =>
          h("div", { class: "stat" }, h("b", {}, fmtNum(v)), h("span", {}, k.replace(/_/g, " ")))))),
      h("section", { class: "panel" }, h("h2", {}, "Leased tasks ", h("span", { class: "faint" }, "(" + (leases || []).length + ")")),
        (leases || []).length ? h("div", { class: "table-wrap" }, h("table", {},
          h("thead", {}, h("tr", {}, ["kind", "workflow", "seq", "attempt", "owner", "expires"].map((k) => h("th", {}, k)))),
          h("tbody", {}, leases.map((l) => h("tr", {},
            h("td", {}, l.kind), h("td", {}, h("a", { class: "mono", href: "#/run/" + encodeURIComponent(l.workflow_id) }, l.workflow_id)),
            h("td", { class: "num" }, l.seq || ""), h("td", { class: "num" }, l.attempt), h("td", { class: "mono" }, l.lease_owner),
            h("td", {}, fmtDur(new Date(l.lease_expires_at) - Date.now())))))))
          : h("p", { class: "muted" }, "No tasks are leased right now.")),
      h("section", { class: "panel" }, h("h2", {}, "Transactions by operation"),
        h("pre", { class: "json" }, pretty(stats.txs_by_op))));
  }, 3000);
}

// ---------- start ----------

document.getElementById("key-btn").addEventListener("click", () => openKeyDialog(route));
updateKeyButton();
window.addEventListener("hashchange", route);
pollHealth();
setInterval(pollHealth, 5000);
route();
