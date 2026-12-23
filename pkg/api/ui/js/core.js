// Shared pieces: the API client, a DOM builder, formatting, and the mapping
// from Conductor's statuses to signal lamps.
//
// Everything that comes from the API is inserted as text, never as HTML, and
// characters that hide or rearrange text are made visible.

const KEY = "conductor.key";
const NS = "conductor.namespace";

// --- session -----------------------------------------------------------------

export const session = {
  key: sessionStorage.getItem(KEY) || localStorage.getItem(KEY) || "",
  namespace: sessionStorage.getItem(NS) || "",
  admin: false,
  keyNamespace: "default",
};

export function saveKey(key, remember) {
  session.key = key;
  sessionStorage.setItem(KEY, key);
  if (remember) localStorage.setItem(KEY, key);
}

export function setNamespace(ns) {
  session.namespace = ns;
  sessionStorage.setItem(NS, ns);
}

export function signOut() {
  sessionStorage.removeItem(KEY);
  sessionStorage.removeItem(NS);
  localStorage.removeItem(KEY);
  session.key = "";
  session.namespace = "";
  location.hash = "#/";
  location.reload();
}

// --- API -------------------------------------------------------------------------

export class APIError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

function headers(extra = {}) {
  const h = { Authorization: "Bearer " + session.key, ...extra };
  if (session.namespace) h["X-Conductor-Namespace"] = session.namespace;
  return h;
}

export async function api(method, path, body) {
  const opts = { method, headers: headers() };
  if (typeof body === "string") {
    // Raw text, e.g. a YAML definition.
    opts.headers["Content-Type"] = "application/yaml";
    opts.body = body;
  } else if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const res = await fetch("/v1" + path, opts);
  if (res.status === 401) {
    signOut();
    throw new APIError(401, "Your API key was rejected. Sign in again.");
  }
  const text = await res.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = null;
  }
  if (!res.ok) throw new APIError(res.status, (data && data.error) || text || res.statusText);
  return data;
}

export const get = (path) => api("GET", path);

// download saves what the API returns as a file, whatever its type.
export async function download(path, name) {
  const res = await fetch("/v1" + path, { headers: headers() });
  if (!res.ok) throw new APIError(res.status, await res.text());
  const url = URL.createObjectURL(new Blob([await res.arrayBuffer()], { type: "application/octet-stream" }));
  h("a", { href: url, download: name }).click();
  setTimeout(() => URL.revokeObjectURL(url), 10000);
}

// stream reads a plain-text endpoint as it arrives, calling onChunk with each
// piece. It resolves when the server ends the response or signal aborts.
export async function stream(path, onChunk, signal) {
  const res = await fetch("/v1" + path, { headers: headers(), signal });
  if (!res.ok) throw new APIError(res.status, await res.text());
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    onChunk(decoder.decode(value, { stream: true }));
  }
}

// events reads a stream of server-sent events, calling onEvent with each
// one's name and data. onSign is called whenever anything arrives, also the
// comments that keep a quiet stream open. (EventSource can't send the key.)
export async function events(path, onEvent, onSign, signal) {
  let rest = "";
  await stream(path, (chunk) => {
    onSign();
    const parts = (rest + chunk).split("\n\n");
    rest = parts.pop();
    for (const part of parts) {
      let name = "";
      let data = "";
      for (const line of part.split("\n")) {
        if (line.startsWith("event: ")) name = line.slice(7);
        else if (line.startsWith("data: ")) data += line.slice(6);
      }
      if (data) onEvent(name, JSON.parse(data));
    }
  }, signal);
}

// followEvents keeps a stream of events open while the view is: it connects
// again when the stream breaks, and lets go of it while the tab is hidden.
// onEvent returns true when there is nothing more to come. onState is told
// when the stream goes up or down. fallback runs when nothing arrives for a while, e.g.
// behind a proxy that holds streams back.
export function followEvents(path, { onOpen, onEvent, onState, fallback }) {
  let stopped = false;
  let current = null; // the connection's AbortController
  let heard = 0; // when something last arrived
  let failures = 0;
  let up = null;
  let timer = 0;
  const connect = async () => {
    clearTimeout(timer);
    if (stopped || current || document.hidden) return;
    const mine = (current = new AbortController());
    let opened = false;
    let gone = false;
    try {
      await events(path, (name, data) => {
        if (!opened) onOpen();
        opened = true;
        failures = 0;
        if (!up) onState((up = true));
        if (onEvent(name, data)) stop();
      }, () => { heard = Date.now(); }, mine.signal);
    } catch (err) {
      gone = err.status >= 400 && err.status < 500;
      if (!mine.signal.aborted && !gone) console.warn(err);
    }
    if (stopped || mine.signal.aborted) return; // let go of on purpose
    current = null;
    onState((up = false));
    if (gone) return; // no such run, or signed out
    timer = setTimeout(connect, Math.min(250 * 2 ** failures++, 5000));
  };
  const seen = () => {
    if (document.hidden) {
      current?.abort();
      current = null;
    } else connect();
  };
  const watchdog = setInterval(() => {
    if (!document.hidden && Date.now() - heard > 20000) fallback().catch(() => {});
  }, 5000);
  const stop = () => {
    stopped = true;
    clearTimeout(timer);
    clearInterval(watchdog);
    document.removeEventListener("visibilitychange", seen);
    current?.abort();
  };
  document.addEventListener("visibilitychange", seen);
  connect();
  return stop;
}

// --- DOM -----------------------------------------------------------------------------

// h builds an element. Attributes starting with "on" become listeners;
// children may be strings (inserted as text), nodes, arrays, or null.
export function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "class") el.className = v;
    // Through the CSSOM: the page's CSP blocks inline style attributes.
    else if (k === "style") el.style.cssText = v;
    else el.setAttribute(k, v === true ? "" : v);
  }
  append(el, children);
  return el;
}

function append(el, children) {
  for (const c of children) {
    if (c === null || c === undefined || c === false) continue;
    if (Array.isArray(c)) append(el, c);
    else el.append(c instanceof Node ? c : plain(String(c)));
  }
}

// plain makes text show what is in it. Programs and models write much of what
// is shown here, and could hide a part of it or turn its order around, say in
// code that a person is asked to approve. Colors for terminals are dropped;
// a joiner is part of many emoji.
export function plain(text) {
  return text.replace(/\r\n/g, "\n").replace(/\x1b\[[0-9;:]*m/g, "")
    .replace(/(?![\n\t\u200d])[\p{Cc}\p{Cf}\u2028\u2029]/gu, (c) =>
      [...Array(c.length).keys()].map((i) => "\\u" + c.charCodeAt(i).toString(16).padStart(4, "0")).join(""));
}

const SVG = "http://www.w3.org/2000/svg";
export function s(tag, attrs, ...children) {
  const el = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, v);
  }
  for (const c of children.flat()) {
    if (c === null || c === undefined || c === false) continue;
    el.append(c instanceof Node ? c : plain(String(c)));
  }
  return el;
}

export function toast(message) {
  const el = h("div", { class: "toast", role: "status" }, message);
  document.body.append(el);
  setTimeout(() => el.remove(), 3200);
}

// --- formatting ------------------------------------------------------------------------

export const shortID = (id) => (id ? id.slice(0, 8) : "");

export function ago(iso) {
  if (!iso) return "–";
  const secs = (Date.now() - new Date(iso).getTime()) / 1000;
  if (secs < 0) return "in " + span(-secs);
  return span(secs) + " ago";
}

export function span(secs) {
  if (secs < 1) return Math.round(secs * 1000) + " ms";
  if (secs < 60) return (secs < 10 ? secs.toFixed(1) : Math.round(secs)) + " s";
  if (secs < 3600) return Math.floor(secs / 60) + " m " + Math.round(secs % 60) + " s";
  if (secs < 86400) return Math.floor(secs / 3600) + " h " + Math.floor((secs % 3600) / 60) + " m";
  return Math.floor(secs / 86400) + " d";
}

export function took(from, to) {
  if (!from || !to) return "–";
  return span((new Date(to) - new Date(from)) / 1000);
}

export const when = (iso) => (iso ? new Date(iso).toLocaleString() : "–");

// --- statuses as lamps -----------------------------------------------------------------

const LAMPS = {
  COMPLETED: ["green", "Completed"],
  STARTED: ["amber", "Running", true],
  RUNNING: ["amber", "Running", true],
  DISPATCHED: ["amber", "Dispatched", true],
  QUEUED: ["", "Queued"],
  PENDING: ["", "Pending"],
  FAILED: ["red", "Failed"],
  CANCELLED: ["", "Cancelled"],
  SKIPPED: ["", "Skipped"],
  COMPENSATING: ["violet", "Undoing", true],
  COMPENSATED: ["violet", "Undone"],
  COMPENSATION_FAILED: ["red", "Undo failed"],
  healthy: ["green", "Healthy"],
  draining: ["amber", "Draining"],
  unhealthy: ["red", "Unhealthy"],
};

export function lampOf(status) {
  const [color, label, live] = LAMPS[status] || ["", status || "–"];
  return { color, label, live: !!live };
}

export function statusEl(status) {
  const l = lampOf(status);
  return h("span", { class: "status" }, h("span", { class: `lamp ${l.color}${l.live ? " live" : ""}`, "aria-hidden": "true" }), l.label.toUpperCase());
}

// --- polling -----------------------------------------------------------------------------------

// poll runs fn now and then every ms while the view is open (and the tab is
// visible). It returns a stop function; stop.now() runs fn at once, e.g.
// right after an action changed what fn shows.
export function poll(fn, ms) {
  let stopped = false;
  let timer;
  const tick = async () => {
    if (stopped) return;
    if (!document.hidden) {
      try {
        await fn();
      } catch (err) {
        if (err.status !== 401) console.warn(err);
      }
    }
    if (!stopped) timer = setTimeout(tick, ms);
  };
  tick();
  const stop = () => {
    stopped = true;
    clearTimeout(timer);
  };
  stop.now = () => fn().catch(() => {});
  return stop;
}

export function terminalTask(status) {
  return status === "COMPLETED" || status === "FAILED" || status === "CANCELLED";
}

export function terminalWorkflow(status) {
  return status === "COMPLETED" || status === "FAILED" || status === "CANCELLED";
}
