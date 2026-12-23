// The dashboard's pages. Each view returns { el, stop } and keeps itself
// current while it is open: a workflow run through its stream of events, the
// others by polling the API.

import {
  api, get, stream, followEvents, h, s, toast, poll, session,
  plain, shortID, ago, took, when, span, statusEl, lampOf, terminalTask, terminalWorkflow,
} from "./core.js";
import * as mimic from "./mimic.js";
import * as register from "./register.js";
import * as fork from "./fork.js";
import * as sandbox from "./sandbox.js";

// --- building blocks ------------------------------------------------------------

export function page(plate, title, actions, ...body) {
  return h("div", {},
    h("div", { class: "head" },
      h("div", {}, h("div", { class: "plate" }, plate), h("h1", {}, title)),
      actions && h("div", { class: "actions" }, actions)),
    body);
}

export function panel(plate, ...body) {
  return h("section", { class: "panel" }, plate && h("span", { class: "plate" }, plate), body);
}

export function table(columns, rows, { empty = "Nothing here yet.", onRow } = {}) {
  const head = h("tr", {}, columns.map((c) => h("th", { class: c.num ? "num" : null, scope: "col" }, c.label)));
  const body = rows.length
    ? rows.map((r) => h("tr", {
        class: onRow ? "link" : null,
        tabindex: onRow ? "0" : null,
        onclick: onRow ? () => onRow(r) : null,
        onkeydown: onRow ? (e) => { if (e.key === "Enter") onRow(r); } : null,
      }, columns.map((c) => h("td", { class: c.num ? "num" : c.cls || null }, c.cell(r)))))
    : [h("tr", {}, h("td", { colspan: columns.length, class: "empty" }, empty))];
  return h("div", { class: "table-wrap" }, h("table", {}, h("thead", {}, head), h("tbody", {}, body)));
}

// replace swaps a placeholder's content for fresh content.
export function replace(slot, ...content) {
  slot.replaceChildren(...content.flat().filter(Boolean));
}

const go = (path) => () => { location.hash = "#" + path; };

export function button(label, onclick, cls = "") {
  const b = h("button", { class: "btn " + cls, type: "button" }, label);
  b.addEventListener("click", async () => {
    b.disabled = true;
    try {
      await onclick();
    } catch (err) {
      toast(err.message);
    } finally {
      b.disabled = false;
    }
  });
  return b;
}

const errorNote = (err) => h("div", { class: "empty" }, err.status === 403 ? "Needs an admin API key." : err.message);

function commandOf(t) {
  if (t.type === "http" && t.spec) return `${t.spec.method || "GET"} ${t.spec.url}`;
  if (t.type === "container" && t.spec) return `${t.spec.image} ${(t.spec.command || []).join(" ")}`;
  return t.command;
}

function finishedAt(t) {
  return t.completed_at || t.failed_at || t.cancelled_at;
}

// --- overview --------------------------------------------------------------------

const STRIP = [
  ["COMPLETED", "green", "Completed"],
  ["FAILED", "red", "Failed"],
  ["STARTED", "amber", "Running"],
  ["QUEUED", "", "Waiting"],
  ["CANCELLED", "", "Cancelled"],
];

function stripChart(points) {
  const minutes = 60;
  const now = new Date();
  now.setSeconds(0, 0);
  const start = now.getTime() - (minutes - 1) * 60000;
  const buckets = Array.from({ length: minutes }, () => ({}));
  for (const p of points) {
    const i = Math.round((new Date(p.minute).getTime() - start) / 60000);
    if (i >= 0 && i < minutes) buckets[i][p.status] = (buckets[i][p.status] || 0) + p.count;
  }
  const max = Math.max(1, ...buckets.map((b) => Object.values(b).reduce((a, n) => a + n, 0)));
  const W = 600, H = 116, bw = W / minutes;
  const bars = [];
  buckets.forEach((b, i) => {
    let y = H;
    for (const [st, color] of STRIP) {
      const n = b[st] || 0;
      if (!n) continue;
      const bh = Math.max(1, (n / max) * (H - 6));
      y -= bh;
      bars.push(s("rect", { class: `bulb ${color}`, x: i * bw + 0.5, y, width: Math.max(1, bw - 1.5), height: bh, rx: 1 }));
    }
  });
  const svg = s("svg", { viewBox: `0 0 ${W} ${H + 16}`, preserveAspectRatio: "none", role: "img",
      "aria-label": "Tasks submitted per minute over the last hour, by outcome" },
    s("line", { x1: 0, x2: W, y1: H + 0.5, y2: H + 0.5, stroke: "currentColor", "stroke-opacity": 0.2 }),
    bars);
  const legend = h("div", { class: "legend" },
    STRIP.map(([, color, label]) => h("span", {}, h("span", { class: `lamp ${color}` }), label)),
    h("span", { class: "faint" }, `peak ${max}/min · bars are minutes of submission, coloured by how those tasks ended up`));
  return h("div", { class: "strip" }, svg, legend);
}

function tile(label, value, lamp, sub) {
  return h("div", { class: "tile" },
    h("div", { class: "row" }, h("span", { class: `lamp ${lamp || ""}` }), h("span", { class: "plate" }, label)),
    h("div", { class: "value" }, value, sub && h("small", {}, " " + sub)));
}

export function overview() {
  const board = h("div", { class: "board" });
  const strip = h("div", {});
  const queues = h("div", {});
  const failures = h("div", {});
  const flows = h("div", {});
  const el = page("Overview", "What is running now", null,
    board,
    panel("Last hour", strip),
    h("div", { class: "grid cols-overview" },
      panel("Queues", queues),
      h("div", { class: "stack narrow" }, panel("Recent failures", failures), panel("Active workflows", flows))));

  const stopFast = poll(async () => {
    const [timeline, qs] = await Promise.all([get("/stats/timeline"), get("/queues")]);
    const ready = qs.reduce((a, q) => a + q.queued, 0);
    const running = qs.reduce((a, q) => a + q.running, 0);
    const hour = (st) => timeline.filter((p) => p.status === st).reduce((a, p) => a + p.count, 0);
    const tiles = [
      tile("Waiting", ready, ready ? "amber" : ""),
      tile("Running", running, running ? "amber live" : ""),
      tile("Completed", hour("COMPLETED"), "green", "last hour"),
      tile("Failed", hour("FAILED"), hour("FAILED") ? "red" : "", "last hour"),
    ];
    if (session.admin) {
      try {
        const [workers, cluster] = await Promise.all([get("/workers"), get("/cluster")]);
        const healthy = workers.filter((w) => w.status === "healthy");
        const slots = healthy.reduce((a, w) => a + w.slots, 0);
        tiles.push(tile("Workers", healthy.length, healthy.length ? "green" : "red", `${slots} slots`));
        tiles.push(tile("Leader epoch", cluster.leader ? cluster.leader.epoch : "none",
          cluster.leader ? "blue" : "red", `· ${cluster.coordinators.length} coordinators`));
      } catch { /* not fatal for the overview */ }
    }
    replace(board, tiles);
    replace(strip, stripChart(timeline));
    replace(queues, table([
      { label: "Queue", cell: (q) => h("span", { class: "mono" }, q.name) },
      { label: "State", cell: (q) => q.paused ? h("span", { class: "status" }, h("span", { class: "lamp red" }), "PAUSED") : h("span", { class: "status" }, h("span", { class: "lamp green" }), "OPEN") },
      { label: "Waiting", num: true, cell: (q) => q.queued },
      { label: "Running", num: true, cell: (q) => q.running + (q.concurrency_limit ? ` / ${q.concurrency_limit}` : "") },
      { label: "", cell: (q) => button(q.paused ? "Resume" : "Pause", async () => {
          await api("PUT", "/queues/" + encodeURIComponent(q.name), {
            concurrency_limit: q.concurrency_limit, rate_limit: q.rate_limit,
            rate_period_seconds: q.rate_period_seconds, paused: !q.paused,
          });
          toast(`Queue ${q.name} ${q.paused ? "resumed" : "paused"}`);
          stopFast.now();
        }, "small") },
    ], qs, { empty: "No queues yet. Tasks go to the default queue." }));
  }, 4000);

  const stopSlow = poll(async () => {
    const [failed, running, undoing] = await Promise.all([
      get("/tasks?status=FAILED&limit=6"), get("/workflows?status=RUNNING&limit=6"), get("/workflows?status=COMPENSATING&limit=6"),
    ]);
    replace(failures, table([
      { label: "Task", cell: (t) => h("div", { class: "two-line" }, h("span", { class: "mono" }, shortID(t.id)), h("span", { class: "cmd" }, commandOf(t))) },
      { label: "Why it failed", cls: "cmd", cell: (t) => h("span", { class: "mono" }, t.error_message || "") },
      { label: "When", cell: (t) => h("span", { class: "faint" }, ago(t.failed_at)) },
    ], failed, { empty: "No failures. Good.", onRow: (t) => go("/tasks/" + t.id)() }));
    replace(flows, table([
      { label: "Run", cell: (w) => h("span", { class: "mono" }, shortID(w.id)) },
      { label: "Workflow", cell: (w) => w.workflow },
      { label: "Status", cell: (w) => statusEl(w.status) },
      { label: "Started", cell: (w) => h("span", { class: "faint" }, ago(w.created_at)) },
    ], [...undoing, ...running], { empty: "No workflow is running.", onRow: (w) => go("/workflows/" + w.id)() }));
  }, 8000);

  return { el, stop: () => { stopFast(); stopSlow(); } };
}

// --- tasks -----------------------------------------------------------------------

const TASK_STATUSES = ["", "QUEUED", "STARTED", "COMPLETED", "FAILED", "CANCELLED"];

export function tasks(_, query) {
  const status = h("select", { "aria-label": "Status" }, TASK_STATUSES.map((st) =>
    h("option", { value: st, selected: st === (query.get("status") || "") }, st ? lampOf(st).label : "Any status")));
  const queue = h("input", { placeholder: "Queue", value: query.get("queue") || "", "aria-label": "Queue", style: "min-width:120px" });
  const search = h("input", { placeholder: "Task ID or part of the command", value: query.get("q") || "", "aria-label": "Search", type: "search" });
  const list = h("div", {});
  const more = h("div", { style: "margin-top:12px" });
  let rows = [];
  let paged = false;

  const params = (extra = {}) => {
    const p = new URLSearchParams({ limit: "50" });
    if (status.value) p.set("status", status.value);
    if (queue.value.trim()) p.set("queue", queue.value.trim());
    if (search.value.trim()) p.set("q", search.value.trim());
    for (const [k, v] of Object.entries(extra)) p.set(k, v);
    return p;
  };
  const draw = () => {
    replace(list, table([
      { label: "Task", cell: (t) => h("span", { class: "mono" }, shortID(t.id)) },
      { label: "Status", cell: (t) => statusEl(t.status) },
      { label: "Command", cls: "cmd", cell: (t) => commandOf(t) },
      { label: "Queue", cell: (t) => h("span", { class: "mono soft" }, t.queue) },
      { label: "Attempt", num: true, cell: (t) => t.attempt || "–" },
      { label: "Took", num: true, cell: (t) => took(t.started_at, finishedAt(t)) },
      { label: "Submitted", cell: (t) => h("span", { class: "faint" }, ago(t.created_at)) },
    ], rows, { empty: "No tasks match.", onRow: (t) => go("/tasks/" + t.id)() }));
    replace(more, rows.length >= 50 ? button("Load older", async () => {
      const older = await get("/tasks?" + params({ before: rows[rows.length - 1].created_at }));
      rows = rows.concat(older);
      paged = true;
      draw();
    }) : null);
  };
  const load = async () => {
    if (paged) return; // don't jump the list while someone pages back
    rows = await get("/tasks?" + params());
    draw();
  };
  const apply = () => {
    const p = params();
    p.delete("limit");
    history.replaceState(null, "", "#/tasks" + (p.toString() ? "?" + p : ""));
    paged = false;
    load();
  };
  status.addEventListener("change", apply);
  queue.addEventListener("change", apply);
  search.addEventListener("keydown", (e) => {
    if (e.key !== "Enter") return;
    const v = search.value.trim();
    if (/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(v)) go("/tasks/" + v)();
    else apply();
  });

  const el = page("Tasks", "Tasks", null,
    h("div", { class: "filters" }, search, status, queue),
    panel(null, list, more));
  return { el, stop: poll(load, 5000) };
}

// --- task detail --------------------------------------------------------------------

export function task([id]) {
  const head = h("div", { class: "faint" }, "Loading…");
  const body = h("div", { class: "stack" });
  const explainEl = h("div", {});
  const consoleEl = h("pre", { class: "console", "aria-live": "polite" });
  const attemptsEl = h("div", {});
  let following = null; // AbortController for the live log
  let current = null;

  const follow = () => {
    following = new AbortController();
    consoleEl.textContent = "";
    stream(`/tasks/${id}/logs?follow=true`, (chunk) => {
      const atBottom = consoleEl.scrollTop + consoleEl.clientHeight >= consoleEl.scrollHeight - 8;
      for (const part of chunk.split(/(\n--- attempt \d+ ---\n)/)) {
        if (/^\n--- attempt \d+ ---\n$/.test(part)) consoleEl.append(h("span", { class: "sep" }, part));
        else if (part) consoleEl.append(plain(part));
      }
      if (atBottom) consoleEl.scrollTop = consoleEl.scrollHeight;
    }, following.signal).catch(() => {}).finally(() => { following = null; });
  };

  const draw = (t) => {
    const actions = [];
    if (!terminalTask(t.status)) {
      actions.push(button("Cancel task", async () => {
        await api("POST", `/tasks/${t.id}/cancel`);
        toast("Task cancelled");
        refresh();
      }, "danger"));
    }
    if (t.status === "FAILED" && !t.workflow_id) {
      actions.push(button("Requeue", async () => {
        await api("POST", `/tasks/${t.id}/requeue`);
        toast("Task requeued with fresh retries");
        refresh();
      }, "primary"));
    }
    replace(head, h("div", { class: "head" },
      h("div", {}, h("div", { class: "plate" }, "Task"),
        h("h1", {}, statusEl(t.status), " ", h("span", { class: "mono" }, t.id))),
      h("div", { class: "actions" }, actions)));

    const facts = [
      t.type !== "sandbox" && ["Command", h("code", { class: "mono" }, commandOf(t))],
      ["Type", t.type], ["Queue", t.queue],
      ["Attempt", `${t.attempt || 0}` + (t.max_retries ? ` · retries ${t.retry_count}/${t.max_retries}` : "")],
      ["Worker", t.worker_id ?? "–"],
      ["Submitted", when(t.created_at)],
      ["Started", when(t.started_at)],
      ["Finished", when(finishedAt(t))],
      ["Took", took(t.started_at, finishedAt(t))],
      ["Priority", t.priority], ["Timeout", span(t.timeout_seconds)],
      t.workflow_id && ["Workflow", h("a", { href: "#/workflows/" + t.workflow_id, class: "mono" }, shortID(t.workflow_id))],
      t.trace_id && ["Trace", h("span", { class: "mono" }, t.trace_id)],
      t.idempotency_key && ["Idempotency key", h("span", { class: "mono" }, t.idempotency_key)],
      t.llm_usage && ["Model", `${t.llm_usage.model || "–"} · ${t.llm_usage.input_tokens + t.llm_usage.output_tokens} tokens` +
        (t.llm_usage.cost_usd ? ` · $${t.llm_usage.cost_usd.toFixed(4)}` : "")],
    ].filter(Boolean);
    const outputs = Object.entries(t.outputs || {});
    replace(body,
      t.error_message && h("div", { class: "banner red" }, h("span", { class: "lamp red" }),
        h("div", {}, h("span", { class: "title" }, t.status === "FAILED" ? "Failed" : "Last attempt failed"), h("span", { class: "mono" }, t.error_message))),
      t.status === "FAILED" && explainEl,
      panel("Details", h("dl", { class: "facts" }, facts.map(([k, v]) => h("div", { class: k === "Command" ? "wide" : null }, h("dt", {}, k), h("dd", {}, v))))),
      t.type === "sandbox" && panel("Program", sandbox.program(t)),
      outputs.length > 0 && panel("Outputs", h("div", { class: "outputs" }, outputs.map(([k, v]) => h("code", {}, `${k}=${v.length > 600 ? v.slice(0, 600) + "…" : v}`)))),
      panel("Output", consoleEl),
      t.sandbox && panel("Sandbox", sandbox.result(t)),
      panel("Attempts", attemptsEl));
  };

  const loadAttempts = async () => {
    const list = await get(`/tasks/${id}/attempts`);
    replace(attemptsEl, table([
      { label: "#", num: true, cell: (a) => a.attempt },
      { label: "Status", cell: (a) => statusEl(a.status) },
      { label: "Worker", cell: (a) => h("span", { class: "mono soft" }, a.worker_id ?? "–") },
      { label: "Started", cell: (a) => h("span", { class: "faint" }, when(a.started_at)) },
      { label: "Took", num: true, cell: (a) => took(a.started_at, a.finished_at) },
      { label: "Reason", cls: "cmd", cell: (a) => h("span", { class: "mono" }, a.error || "") },
    ], list.slice().reverse(), { empty: "Not dispatched yet." }));
  };

  // The assistant's reading of a failure: what class it is, the likely cause
  // and what to try. It appears on its own when the namespace has ai_assist
  // on; the button asks for it.
  const loadExplanation = async () => {
    let e = null;
    try {
      e = await get(`/tasks/${id}/explanation`);
    } catch (err) {
      if (err.status !== 404) throw err;
    }
    const ask = button(e ? "Explain again" : "Explain this failure", async () => {
      try {
        e = await api("POST", `/tasks/${id}/explain`);
      } catch (err) {
        if (err.status === 403) throw new Error("AI assist is off for this namespace. An admin can turn it on: conductorctl namespace set NAME -ai-assist");
        throw err;
      }
      await loadExplanation();
    }, e ? "small" : "primary");
    if (!e) return replace(explainEl, panel("What happened", h("div", { class: "actions-row" }, ask,
      h("span", { class: "faint" }, "Sends the redacted error and output to the configured model."))));
    const label = { transient: "Probably transient: a retry may work", permanent: "Permanent: retrying won't help",
      needs_attention: "Needs a person to fix the environment", unknown: "Unclear" }[e.class] || e.class;
    const color = { transient: "amber", permanent: "red", needs_attention: "violet" }[e.class] || "";
    replace(explainEl, panel("What happened",
      h("div", { class: "banner " + (color === "amber" ? "violet" : color || "violet") },
        h("span", { class: `lamp ${color}` }),
        h("div", {}, h("span", { class: "title" }, label),
          e.cause && h("div", {}, e.cause),
          e.fix && h("div", { style: "margin-top:6px" }, h("strong", {}, "Try: "), e.fix))),
      h("div", { class: "actions-row" }, ask,
        h("span", { class: "faint" }, `${Math.round(e.confidence * 100)}% sure · classified by ${e.source}` +
          (e.model ? ` · written by ${e.model}` : "") + ` · ${ago(e.created_at)}. A suggestion, not a diagnosis.`))));
  };

  const refresh = async () => {
    const t = await get("/tasks/" + id);
    const changed = !current || current.status !== t.status || current.attempt !== t.attempt;
    current = t;
    if (changed) {
      draw(t);
      if (t.status === "FAILED") loadExplanation().catch(() => {});
      await loadAttempts();
      if (terminalTask(t.status) && !following) consoleEl.textContent = plain(t.output || "");
      else if (!following) follow();
    }
  };

  const el = h("div", {}, head, body);
  const stop = poll(refresh, 2000);
  return { el, stop: () => { stop(); following?.abort(); } };
}

// --- workflows -----------------------------------------------------------------------

export function workflows(_, query) {
  const status = h("select", { "aria-label": "Status" }, ["", "RUNNING", "COMPENSATING", "COMPLETED", "FAILED", "CANCELLED"].map((st) =>
    h("option", { value: st, selected: st === (query.get("status") || "") }, st ? lampOf(st).label : "Any status")));
  const list = h("div", {});
  const load = async () => {
    const p = new URLSearchParams({ limit: "100" });
    if (status.value) p.set("status", status.value);
    const rows = await get("/workflows?" + p);
    replace(list, table([
      { label: "Run", cell: (w) => h("span", { class: "mono" }, shortID(w.id)) },
      { label: "Workflow", cell: (w) => w.workflow + (w.version ? ` v${w.version}` : "") },
      { label: "Status", cell: (w) => statusEl(w.status) },
      { label: "Error", cls: "cmd", cell: (w) => h("span", { class: "soft" }, w.error_message || "") },
      { label: "Took", num: true, cell: (w) => terminalWorkflow(w.status) ? took(w.created_at, w.updated_at) : "–" },
      { label: "Started", cell: (w) => h("span", { class: "faint" }, ago(w.created_at)) },
    ], rows, { empty: "No workflow runs yet.", onRow: (w) => go("/workflows/" + w.id)() }));
  };
  status.addEventListener("change", () => {
    history.replaceState(null, "", "#/workflows" + (status.value ? "?status=" + status.value : ""));
    load();
  });
  const el = page("Workflows", "Workflow runs", null, h("div", { class: "filters" }, status), panel(null, list));
  return { el, stop: poll(load, 5000) };
}

// --- workflow run: the mimic diagram ----------------------------------------------------

export function workflow([id]) {
  const head = h("div", { class: "faint" }, "Loading…");
  const lineage = h("div", {});
  const banner = h("div", {});
  const code = h("div", {}); // who has the run, if it is a function's
  const earlier = h("p", { class: "mimic-more", hidden: true });
  const board = h("div", { class: "mimic" });
  const stepPanel = h("div", {});
  const stepsTable = h("div", {});
  let selected = null;
  let picked = false; // by hand
  let current = null; // the run as it is
  let run = null; // the run as shown: as it is, or as it was at a moment
  let entry = null; // the entry of the history that made that moment
  let ending = null; // the finished run as its history tells it
  let stepTask = null; // the selected step's task, for its output
  let said = new Map(); // what each task wrote while we listened, latest last
  const live = h("span", { class: "live-sign" });
  const map = mimic.create((name) => {
    picked = true;
    select(name);
  });
  const tape = register.create(id, (then, e) => {
    entry = then ? e : null;
    board.classList.toggle("past", !!then);
    draw(then || current);
  });
  board.append(earlier, h("div", { class: "mimic-map" }, map.el), tape.el, h("div", { class: "mimic-foot" }, mimic.key(), register.key(), live));

  const pickDefault = (steps) =>
    steps.find((st) => st.status === "FAILED" || st.status === "COMPENSATION_FAILED")?.name ||
    steps.find((st) => st.status === "RUNNING" || st.status === "COMPENSATING")?.name ||
    (steps[0]?.kind ? steps[steps.length - 1] : steps[0])?.name; // of a function, where it is

  const waitPanel = (st) => {
    const w = st.wait;
    if (!w) return null;
    const comment = h("input", { type: "text", placeholder: "Comment (optional)", "aria-label": "Comment" });
    const data = h("input", { type: "text", placeholder: '{"key": "value"} (optional)', "aria-label": "Signal data" });
    const decide = (verb) => async () => {
      await api("POST", `/workflows/${run.id}/steps/${encodeURIComponent(st.name)}/${verb}`, { comment: comment.value });
      toast(verb === "approve" ? "Approved" : "Rejected");
    };
    if (w.kind === "sleep") {
      return w.waiting && w.deadline && h("div", { class: "wait" }, h("span", { class: "plate" }, "Sleeping"),
        h("div", {}, entry ? `Until ${when(w.deadline)}` : `Wakes up ${ago(w.deadline)}, on ${when(w.deadline)}. No process is held meanwhile.`));
    }
    return h("div", { class: "wait" },
      h("span", { class: "plate" }, (w.waiting ? "Waiting for " : "") + (w.kind === "approval" ? "approval" : "signal")),
      sandbox.question(w.message || ""),
      w.waiting && w.deadline && h("div", { class: "faint" }, "Decides itself " + ago(w.deadline)),
      w.waiting && entry && h("div", { class: "faint" }, "It was still waiting then."),
      w.waiting && !entry && w.kind === "approval" && h("div", { class: "actions-row" }, comment,
        button("Approve", decide("approve"), "primary"), button("Reject", decide("reject"), "danger")),
      w.waiting && !entry && w.kind === "signal" && h("div", { class: "actions-row" }, data,
        button("Send signal", async () => {
          let payload = {};
          if (data.value.trim()) {
            try { payload = JSON.parse(data.value); } catch { throw new Error("The data must be a JSON object."); }
          }
          await api("POST", `/workflows/${run.id}/signals/${encodeURIComponent(w.message)}`, payload);
          toast("Signal sent");
        }, "primary")),
      !w.waiting && w.decided_by && h("div", { class: "faint" }, "Decided by " + w.decided_by));
  };

  const agentEl = h("div", {});
  let agentFor = null; // the step and turn it was loaded for
  let agentNow = null;
  const loadAgent = async (st) => {
    const a = await get("/agent-runs/" + st.agent_run_id);
    if (selected !== st.name) return;
    agentNow = a;
    const call = (c) => {
      const code = c.name === "run_code" && sandbox.codeOf(c.arguments);
      return code ? [h("pre", {}, `→ ${c.name}, ${code.language}:`), sandbox.source(code.code)]
        : h("pre", {}, `→ ${c.name}(${c.arguments})`.slice(0, 1500));
    };
    replace(agentEl, h("div", { style: "margin-top:14px" },
      h("span", { class: "plate" }, `Agent · turn ${a.turn} · ${a.tool_calls} tool calls · ${a.llm_spend.tokens} tokens` +
        (a.llm_spend.cost_usd ? ` · $${a.llm_spend.cost_usd.toFixed(4)}` : "")),
      a.error && h("div", { class: "banner red", style: "margin-top:8px" }, h("span", { class: "lamp red" }), h("div", { class: "mono" }, a.error)),
      h("div", { class: "transcript" }, (a.messages || []).filter((m) => m.role !== "system").map((m) =>
        h("div", { class: "turn " + m.role }, h("span", { class: "who" }, m.role === "tool" ? "tool result" : m.role),
          m.content && h("pre", {}, m.content.slice(0, 1500)), (m.tool_calls || []).map(call)))),
      speechEl,
      table([
        { label: "Turn", num: true, cell: (c) => c.turn },
        { label: "Call", cell: (c) => c.role === "llm" ? "model" : c.role === "list" ? "tools of " + c.tool_call_id : "tool " + (c.tool_call_id || "") },
        { label: "Status", cell: (c) => statusEl(c.status) },
        { label: "Tries", num: true, cell: (c) => c.attempt },
        { label: "Task", cell: (c) => h("a", { class: "mono", href: "#/tasks/" + c.task_id }, shortID(c.task_id)) },
      ], a.tasks || [])));
    drawOutput();
  };

  // What the selected step writes, while it does. An agent's words join its
  // conversation; anything else has a console, for a list one per item that
  // wrote lately.
  const outputEl = h("div", {});
  const programEl = h("div", {}); // of a step that ran in a sandbox
  const speechEl = h("div", { class: "transcript" });
  const consoles = new Map();
  const wrote = (st) => [...said.values()].filter((o) => o.step === st.name);
  const drawOutput = () => {
    const st = run?.steps.find((x) => x.name === selected);
    if (!st) return;
    // The history doesn't have what a step wrote bit by bit. It is shown from
    // the moment the step had ended.
    if (entry && !st.ended_at) {
      consoles.clear();
      return replace(outputEl);
    }
    const ran = stepTask && stepTask.id === st.task_id && stepTask.type === "sandbox" && stepTask;
    if (!ran) replace(programEl);
    else if (programEl.dataset.task !== ran.id || !programEl.firstChild) {
      programEl.dataset.task = ran.id;
      replace(programEl, h("div", { style: "margin-top:14px" }, h("span", { class: "plate" }, "Program"), sandbox.program(ran), ran.sandbox && sandbox.result(ran)));
    }
    const running = lampOf(st.status).live;
    const speech = [];
    if (agentNow && agentNow.id === st.agent_run_id && agentNow.status === "RUNNING") {
      const role = agentNow.phase === "act" ? "tool" : "llm";
      for (const o of wrote(st)) if (o.turn === agentNow.turn && o.role === role && !o.undo) speech.push(o);
    }
    replace(speechEl, speech.map((o) =>
      h("div", { class: "turn writing " + (o.role === "llm" ? "assistant" : "tool") },
        h("span", { class: "who" }, o.role === "llm" ? "assistant, writing" : "tool, running"), h("pre", {}, o.text))));

    let shown = wrote(st).filter((o) => !o.role).slice(-4);
    if (!st.items) shown = shown.slice(-1); // the latest attempt, or the undo
    if (!shown.length && stepTask && stepTask.id === st.task_id && stepTask.output) shown = [{ task_id: stepTask.id, attempt: stepTask.attempt, text: stepTask.output }];
    const keys = new Set(shown.map((o) => o.task_id + o.attempt));
    for (const [k, c] of consoles) {
      if (keys.has(k)) continue;
      c.el.remove();
      consoles.delete(k);
    }
    for (const o of shown) {
      const k = o.task_id + o.attempt;
      let c = consoles.get(k);
      if (!c) {
        const title = (o.undo ? "Undo output" : "Output") + (o.item !== undefined ? ` · item ${o.item}` : "") + (o.attempt > 1 ? ` · attempt ${o.attempt}` : "");
        const pre = h("pre", { class: "console", tabindex: "0" });
        c = { pre, el: h("div", { style: "margin-top:14px" }, h("span", { class: "plate" }, title), pre) };
        consoles.set(k, c);
        outputEl.append(c.el);
      }
      // Follow the output's end, unless somebody scrolled up to read.
      const atEnd = c.pre.scrollHeight - c.pre.scrollTop - c.pre.clientHeight < 40;
      c.pre.textContent = plain(o.text);
      c.pre.classList.toggle("writing", running);
      if (atEnd) c.pre.scrollTop = c.pre.scrollHeight;
    }
  };

  // The items of a step with for_each, as a grid of lamps.
  const itemsEl = h("div", {});
  let itemsFor = null; // the step and state they were loaded for
  const loadItems = async (st) => {
    const seq = entry?.seq;
    const wanted = itemsFor;
    const items = await get(`/workflows/${run.id}/steps/${encodeURIComponent(st.name)}/items` + (seq ? "?at=" + seq : ""));
    if (itemsFor !== wanted) return;
    const about = (it) => `${it.index}: ${typeof it.value === "string" ? it.value : JSON.stringify(it.value)} · ${lampOf(it.status).label}` +
      (it.error ? "\n" + it.error : "");
    const failed = items.filter((it) => it.error && it.status !== "CANCELLED").slice(0, 5);
    replace(itemsEl, h("div", { style: "margin-top:14px" },
      h("span", { class: "plate" }, `Items · ${items.length}`),
      h("div", { class: "items" }, items.map((it) => {
        const lamp = lampOf(it.status);
        const attrs = { class: `item ${lamp.color}${lamp.live ? " live" : ""}`, title: about(it), "aria-label": about(it) };
        return it.task_id ? h("a", { ...attrs, href: "#/tasks/" + it.task_id }) : h("span", attrs);
      })),
      failed.map((it) => h("div", { class: "mono soft" }, about(it)))));
  };

  // drawStep shows the selected step. It only redraws one that changed: a
  // comment somebody is typing must survive the news from other steps.
  let drawn = "";
  const drawStep = () => {
    const st = run.steps.find((x) => x.name === selected);
    if (!st) return replace(stepPanel);
    const state = [JSON.stringify(st), entry?.seq, terminalWorkflow(current.status)].join();
    if (state === drawn) return;
    drawn = state;
    // An agent's conversation is only there as it is now.
    const agentState = !entry && st.agent_run_id && [st.name, st.status, JSON.stringify(st.agent)].join();
    if (agentState && agentFor !== agentState) {
      if (!agentFor?.startsWith(st.name + ",")) replace(agentEl);
      agentFor = agentState;
      loadAgent(st).catch(() => {});
    } else if (!agentState) {
      agentFor = agentNow = null;
      replace(agentEl);
    }
    const itemsNow = st.items && st.name + JSON.stringify(st.items) + (entry?.step === st.name ? entry.seq : "");
    if (itemsNow !== itemsFor) {
      if (!st.items || !itemsFor?.startsWith(st.name + "{")) replace(itemsEl);
      itemsFor = itemsNow;
      if (st.items) loadItems(st).catch(() => {});
    }
    const facts = [
      ["Status", statusEl(st.status)],
      st.depends_on?.length && ["After", h("span", { class: "mono" }, st.depends_on.join(", "))],
      st.task_id && ["Task", h("a", { class: "mono", href: "#/tasks/" + st.task_id }, shortID(st.task_id))],
      st.inherited_from && ["Result of", h("a", { class: "mono", href: "#/workflows/" + st.inherited_from }, "run " + shortID(st.inherited_from))],
      st.attempt > 1 && ["Attempt", st.attempt],
      st.retry_at && st.status === "RUNNING" && ["Tries again", when(st.retry_at)],
      st.started_at && ["Took", took(st.started_at, st.ended_at || run.updated_at) + (st.ended_at ? "" : " so far")],
      entry && st.agent && ["Agent", `Turn ${st.agent.turn}, ${st.agent.phase === "act" ? "calling tools" : "thinking"}`],
      st.compensation_task_id && ["Undo task", h("span", {},
        h("a", { class: "mono", href: "#/tasks/" + st.compensation_task_id }, shortID(st.compensation_task_id)), " ",
        statusEl(st.compensation_task_status))],
    ].filter(Boolean);
    const outputs = Object.entries(st.outputs || {});
    replace(stepPanel, panel(entry ? "Step, as it was" : "Step",
      h("div", { class: "step-panel" },
        h("div", { class: "step-head" }, h("h3", {}, st.name),
          terminalWorkflow(current.status) && button("Fork from here", () => fork.open(current, st.name), "small")),
        st.error && h("div", { class: "banner red" }, h("span", { class: "lamp red" }),
          h("div", {}, h("span", { class: "title" }, st.status === "FAILED" ? "Why it failed" : "The last failure"), h("span", { class: "mono" }, st.error))),
        st.call && h("pre", { class: "call" }, st.call),
        h("dl", { class: "facts" }, facts.map(([k, v]) => h("div", {}, h("dt", {}, k), h("dd", {}, v)))),
        waitPanel(st),
        attempts(st),
        agentEl,
        itemsEl,
        outputs.length > 0 && h("div", { style: "margin-top:14px" }, h("span", { class: "plate" }, "Outputs"),
          h("div", { class: "outputs", style: "margin-top:8px" }, outputs.map(([k, v]) => h("code", {}, `${k}=${v.length > 600 ? v.slice(0, 600) + "…" : v}`)))),
        st.kind && resultOf(st),
        programEl,
        outputEl)));
    drawOutput();
  };

  // resultOf shows what a function got back, as JSON.
  const resultOf = (x) => {
    if (x.result === undefined && !x.result_bytes) return null;
    const text = x.result === undefined ? `${x.result_bytes} bytes, too large to show here` : JSON.stringify(x.result, null, 2);
    return h("div", { style: "margin-top:14px" }, h("span", { class: "plate" }, "Result"), h("pre", { class: "console", tabindex: "0" }, text));
  };

  // drawCode says who has a run that is a function's. When nobody does, that
  // is what somebody has to know: which program to start.
  const drawCode = (w) => {
    const c = w.code;
    if (!c) return replace(code);
    const which = h("span", { class: "mono" }, `${c.app} v${c.version}`);
    const turn = `turn ${c.turn}`;
    if (c.state === "queued") {
      return replace(code, h("div", { class: "banner amber" }, h("span", { class: "lamp amber" }),
        h("div", {}, h("span", { class: "title" }, "Waits for a process"),
          h("div", {}, "It goes on as soon as a process that serves ", which, " has a slot free."))));
    }
    const state = { running: `a process is at it, ${turn}`, waiting: `holds no process while it waits, after ${turn}` }[c.state] ||
      `took ${c.turn} ${c.turn === 1 ? "turn" : "turns"}`;
    replace(code, h("div", { class: "lineage" }, h("div", {}, h("span", { class: "plate" }, "Code"), which, h("span", { class: "soft" }, state)),
      (c.result !== undefined || c.result_bytes > 0) && h("div", {}, h("span", { class: "plate" }, "Returned"),
        h("span", { class: "mono returned" }, c.result === undefined ? `${c.result_bytes} bytes` : JSON.stringify(c.result)))));
  };

  // attempts lists a step's tries, once there was more to it than one that
  // went well.
  const attempts = (st) => {
    const list = st.attempts || [];
    if (list.length < 2 && !list.some((a) => a.error)) return null;
    return h("div", { style: "margin-top:14px" }, h("span", { class: "plate" }, "Attempts"),
      h("ol", { class: "attempts" }, list.map((a) => h("li", {},
        h("span", { class: "mono" }, "#" + a.attempt), statusEl(a.status),
        h("span", { class: "faint" }, [a.worker_id && "worker " + a.worker_id, a.ended_at && a.started_at && took(a.started_at, a.ended_at)].filter(Boolean).join(" · ")),
        a.error && h("div", { class: "mono soft" }, a.error)))));
  };

  const select = async (name) => {
    selected = name;
    drawBoard();
    drawStep();
    await loadOutput();
  };

  // loadOutput fetches the task of a step that has ended: for its program, and
  // for its output if that was before we listened.
  const loadOutput = async () => {
    const st = run.steps.find((x) => x.name === selected);
    if (!st?.task_id || st.task_id === stepTask?.id || lampOf(st.status).live) return;
    try {
      stepTask = await get("/tasks/" + st.task_id);
      drawOutput();
    } catch { /* the step panel works without it */ }
  };

  const drawBoard = () => {
    const drawn = run.code ? mimic.lastOf(run.steps) : run.steps;
    earlier.hidden = drawn.length === run.steps.length;
    earlier.textContent = `${run.steps.length - drawn.length} earlier steps are in the list below.`;
    map.update(drawn, selected, (st) => (entry ? "" : wrote(st).pop()?.text || ""), !!run.code);
  };

  const diagnose = (w) => {
    const failed = w.steps.filter((st) => st.status === "FAILED");
    const undone = w.steps.filter((st) => st.status === "COMPENSATED").map((st) => st.name);
    const undoing = w.steps.filter((st) => st.status === "COMPENSATING").map((st) => st.name);
    const stuck = w.steps.filter((st) => st.status === "COMPENSATION_FAILED").map((st) => st.name);
    // A step that failed halfway through a list has undone, or not, its items.
    for (const st of w.steps.filter((x) => x.items && x.status !== "COMPENSATED")) {
      const some = (n) => `${n} item${n === 1 ? "" : "s"} of ${st.name}`;
      if (st.items.COMPENSATED) undone.push(some(st.items.COMPENSATED));
      if (st.items.COMPENSATING) undoing.push(some(st.items.COMPENSATING));
      if (st.items.COMPENSATION_FAILED) stuck.push(some(st.items.COMPENSATION_FAILED));
    }
    if (w.status === "COMPLETED" || w.status === "RUNNING") return null;
    const lines = [];
    // A function may have caught the failure of a step, and failed of another.
    if (!w.code) for (const st of failed) lines.push(h("div", {}, "Step ", h("strong", { class: "mono" }, st.name), " failed: ", h("span", { class: "mono" }, st.error || w.error_message || "no error recorded")));
    if ((!failed.length || w.code) && w.error_message) lines.push(h("div", { class: "mono" }, w.error_message));
    if (undone.length) lines.push(h("div", {}, "Undone (compensated): ", h("span", { class: "mono" }, undone.join(", "))));
    if (undoing.length) lines.push(h("div", {}, "Undoing now: ", h("span", { class: "mono" }, undoing.join(", "))));
    if (stuck.length) lines.push(h("div", {}, "Undo failed, needs a person: ", h("strong", { class: "mono" }, stuck.join(", "))));
    if (!undone.length && !undoing.length && !stuck.length && w.status !== "CANCELLED") lines.push(h("div", { class: "soft" }, "Nothing had to be undone."));
    const color = stuck.length || failed.length || (w.code && w.status === "FAILED") ? "red" : "violet";
    const title = { FAILED: "This run failed", COMPENSATING: "This run is being undone", CANCELLED: "This run was cancelled" }[w.status] || w.status;
    return h("div", { class: "banner " + color }, h("span", { class: `lamp ${color}${w.status === "COMPENSATING" ? " live" : ""}` }),
      h("div", {}, h("span", { class: "title" }, title), lines));
  };

  // show takes in a new state of the run. While somebody looks at the past,
  // the diagram stays there; only the page's head goes along.
  const show = (w) => {
    current = w;
    head.className = ""; // it has loaded
    replace(head, h("div", { class: "head" },
      h("div", {}, h("div", { class: "plate" }, "Workflow run · " + w.workflow + (w.version ? ` v${w.version}` : "")),
        h("h1", {}, statusEl(w.status), " ", h("span", { class: "mono" }, w.id)),
        w.llm_spend && h("div", { class: "faint", style: "margin-top:6px" },
          `Model spend: ${w.llm_spend.tokens} tokens` + (w.llm_spend.cost_usd ? ` · $${w.llm_spend.cost_usd.toFixed(4)}` : ""))),
      h("div", { class: "actions" },
        terminalWorkflow(w.status) && button("Fork…", () => fork.open(w, selected)),
        !terminalWorkflow(w.status) && button("Cancel run", async () => {
          await api("POST", `/workflows/${w.id}/cancel`);
          toast(w.code ? "Cancelling: the steps that have an undo will be undone" : "Cancelling: completed steps will be undone");
        }, "danger"))));
    replace(lineage, kin(w));
    replace(banner, diagnose(w));
    drawCode(w);
    if (!entry) draw(w);
    tape.read().then(() => { if (terminalWorkflow(w.status)) recall(); });
  };

  // kin links a fork with its original, both ways.
  const kin = (w) => {
    const link = (run) => h("a", { class: "mono", href: "#/workflows/" + run }, shortID(run));
    const origin = w.forked_from;
    const rows = [];
    if (origin) rows.push(h("div", {}, h("span", { class: "plate" }, "Forked from"),
      origin.deleted ? h("span", { class: "mono faint" }, shortID(origin.id) + ", since deleted") : link(origin.id),
      h("span", { class: "soft" }, "at step ", h("span", { class: "mono" }, origin.step))));
    if (w.forks?.length) rows.push(h("div", {}, h("span", { class: "plate" }, w.forks.length === 1 ? "Fork" : "Forks"),
      w.forks.map((f) => h("span", { class: "fork" }, link(f.id), h("span", { class: "soft" }, "at ", h("span", { class: "mono" }, f.step)), statusEl(f.status)))));
    return rows.length > 0 && h("div", { class: "lineage" }, rows);
  };

  // recall adds to a finished run what only its history has: the attempts and
  // the times of its steps.
  const recall = async () => {
    if (ending) return;
    try {
      ending = await tape.last();
    } catch { return; /* it has no history */ }
    if (!entry) draw(current);
  };
  const recalled = (w) => {
    if (w !== current || !ending) return w;
    const told = new Map(ending.steps.map((st) => [st.name, st]));
    return { ...w, steps: w.steps.map((st) => {
      const { attempts, started_at, ended_at } = told.get(st.name) || {};
      return { ...st, attempts, started_at, ended_at };
    }) };
  };

  // draw shows the run, as it is or was. Until somebody picks a step, the
  // panel goes along with the run, and on the tape with what is happening.
  const draw = (state) => {
    const w = recalled(state);
    run = w;
    if (!picked) selected = entry?.step || pickDefault(w.steps);
    if (!selected || !w.steps.some((st) => st.name === selected)) selected = pickDefault(w.steps);
    select(selected);
    if (w.code) return replace(stepsTable, functionSteps(w.steps));
    replace(stepsTable, table([
      { label: "Step", cell: (st) => h("span", { class: "mono" }, st.name) },
      { label: "Status", cell: (st) => statusEl(st.status) },
      { label: "Task", cell: (st) => st.task_id ? h("a", { class: "mono", href: "#/tasks/" + st.task_id }, shortID(st.task_id)) : "–" },
      { label: "Undo", cell: (st) => st.compensation_task_id ? statusEl(st.compensation_task_status) : "–" },
      { label: "Error", cls: "cmd", cell: (st) => h("span", { class: "mono soft" }, st.error || "") },
    ], w.steps));
  };

  // functionSteps lists what a function did, the latest first.
  const functionSteps = (steps) => {
    const rows = steps.slice(-500).reverse();
    return [table([
      { label: "Step", cell: (st) => h("span", { class: "mono" }, st.name) },
      { label: "Status", cell: (st) => statusEl(st.status) },
      { label: "Call", cls: "cmd", cell: (st) => h("span", { class: "mono soft" }, st.call || "") },
      { label: "Result", cls: "cmd", cell: (st) => h("span", { class: "mono soft" }, st.error || (st.result === undefined ? "" : JSON.stringify(st.result))) },
    ], rows, { empty: "The function hasn't come to a step yet.", onRow: (st) => { picked = true; select(st.name); } }),
      steps.length > rows.length && h("p", { class: "faint" }, `The last ${rows.length} of ${steps.length} steps.`)];
  };

  const hear = (o) => {
    const key = o.task_id + o.attempt;
    const before = said.get(key);
    said.delete(key); // to the end: it spoke last
    said.set(key, { ...o, text: ((before?.text || "") + o.text).slice(-100000) });
    drawBoard();
    if (o.step === selected) drawOutput();
  };

  const el = h("div", {}, head, lineage, code, banner, board, h("div", { class: "grid cols-2", style: "margin-top:16px" }, stepPanel, panel("All steps", stepsTable)));
  const unfollow = followEvents(`/workflows/${id}/events`, {
    onOpen: () => { said = new Map(); }, // running tasks are told from their start
    onEvent: (name, data) => {
      if (name === "output") hear(data);
      if (name !== "run") return false;
      show(data);
      const over = terminalWorkflow(data.status);
      if (over) replace(live);
      return over;
    },
    onState: (up) => replace(live, h("span", { class: "lamp " + (up ? "green live" : "amber") }), up ? "LIVE" : "RECONNECTING"),
    fallback: async () => show(await get("/workflows/" + id)),
  });
  get("/workflows/" + id).then((w) => current || show(w)).catch((err) => replace(head, errorNote(err)));
  return { el, stop: () => { unfollow(); tape.stop(); } };
}

// --- workers, schedules, dead letter ------------------------------------------------------

export function workers() {
  const list = h("div", {});
  const load = async () => {
    let rows;
    try {
      rows = await get("/workers");
    } catch (err) {
      return replace(list, errorNote(err));
    }
    replace(list, table([
      { label: "Worker", cell: (w) => h("span", { class: "mono" }, w.id) },
      { label: "Status", cell: (w) => statusEl(w.status) },
      { label: "Address", cell: (w) => h("span", { class: "mono soft" }, w.address) },
      { label: "Busy", num: true, cell: (w) => `${w.running} / ${w.slots}` },
      { label: "Labels", cls: "cmd", cell: (w) => h("span", { class: "mono soft" }, Object.entries(w.labels || {}).map(([k, v]) => `${k}=${v}`).join(" ")) },
      { label: "Last seen", cell: (w) => h("span", { class: "faint" }, ago(w.last_seen)) },
    ], rows, { empty: "No worker has checked in during the last five minutes." }));
  };
  return { el: page("Workers", "Workers", null, panel(null, list)), stop: poll(load, 5000) };
}

function targetOf(sch) {
  const t = sch.target || {};
  if (t.workflow) return "workflow " + t.workflow.name;
  if (t.task) return t.task.command || t.task.type || "task";
  return "–";
}

export function schedules() {
  const list = h("div", {});
  const act = (sch, action, done) => button(action[0].toUpperCase() + action.slice(1), async () => {
    await api("POST", `/schedules/${encodeURIComponent(sch.name)}/${action}`);
    toast(done);
    load();
  }, "small");
  const load = async () => {
    const rows = await get("/schedules");
    replace(list, table([
      { label: "Schedule", cell: (x) => h("span", { class: "mono" }, x.name) },
      { label: "State", cell: (x) => x.enabled ? h("span", { class: "status" }, h("span", { class: "lamp green" }), "ON") : h("span", { class: "status" }, h("span", { class: "lamp" }), "PAUSED") },
      { label: "When", cell: (x) => h("span", { class: "mono" }, x.cron + (x.timezone && x.timezone !== "UTC" ? ` (${x.timezone})` : "")) },
      { label: "Runs", cls: "cmd", cell: (x) => targetOf(x) },
      { label: "Next", cell: (x) => h("span", { class: "faint" }, x.enabled ? ago(x.next_run_at) : "–") },
      { label: "Last", cell: (x) => x.last_error ? h("span", { class: "status", title: x.last_error }, h("span", { class: "lamp red" }), "ERROR") : h("span", { class: "faint" }, ago(x.last_run_at)) },
      { label: "", cell: (x) => h("div", { class: "actions" },
          x.enabled ? act(x, "pause", "Schedule paused") : act(x, "resume", "Schedule resumed"),
          x.enabled && act(x, "trigger", "Run started")) },
    ], rows, { empty: "No schedules. Create one with conductorctl schedule create." }));
  };
  return { el: page("Schedules", "Schedules", null, panel(null, list)), stop: poll(load, 5000) };
}

export function deadLetter() {
  const list = h("div", {});
  const load = async () => {
    const rows = await get("/dead-letter?limit=200");
    replace(list, table([
      { label: "Task", cell: (t) => h("a", { class: "mono", href: "#/tasks/" + t.id }, shortID(t.id)) },
      { label: "Command", cls: "cmd", cell: (t) => commandOf(t) },
      { label: "Why it failed", cls: "cmd", cell: (t) => h("span", { class: "mono soft" }, t.error_message || "") },
      { label: "Attempts", num: true, cell: (t) => t.attempt },
      { label: "Failed", cell: (t) => h("span", { class: "faint" }, ago(t.failed_at)) },
      { label: "", cell: (t) => button("Requeue", async () => {
          await api("POST", `/tasks/${t.id}/requeue`);
          toast("Task requeued with fresh retries");
          load();
        }, "small") },
    ], rows, { empty: "Nothing failed for good. Tasks land here after their last retry." }));
  };
  return {
    el: page("Dead letter", "Failed for good", null,
      h("p", { class: "soft", style: "margin:-8px 0 16px" }, "Tasks that used up their retries. Requeue one once the cause is fixed; workflow steps are handled by their run's compensation instead."),
      panel(null, list)),
    stop: poll(load, 6000),
  };
}
