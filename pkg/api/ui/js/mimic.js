// The mimic diagram: a workflow run drawn the way a signal box draws its
// railway. Steps are track sections with a signal lamp; dependencies are
// track. A route lights green as steps complete and red where it stopped;
// compensation runs back along the route as a moving violet line. While a step
// runs, the last words it wrote pass by under its section.

import { s, lampOf } from "./core.js";

const W = 176; // section width
const H = 56;
const COL = 92; // gap between columns
const ROW = 26; // gap between rows, with room for a line of output
const PAD = 14;

// layout places each step in a column by its dependency depth, keeping
// definition order within a column.
export function layout(steps) {
  const byName = new Map(steps.map((st) => [st.name, st]));
  const depth = new Map();
  const visit = (name, seen = new Set()) => {
    if (depth.has(name)) return depth.get(name);
    if (seen.has(name)) return 0; // a cycle can't happen in a valid definition
    seen.add(name);
    const deps = (byName.get(name)?.depends_on || []).filter((d) => byName.has(d));
    const d = deps.length ? 1 + Math.max(...deps.map((x) => visit(x, seen))) : 0;
    depth.set(name, d);
    return d;
  };
  steps.forEach((st) => visit(st.name));

  const cols = [];
  for (const st of steps) {
    const d = depth.get(st.name);
    (cols[d] ||= []).push(st);
  }
  const tallest = Math.max(1, ...cols.map((c) => c.length));
  const height = tallest * H + (tallest - 1) * ROW;
  const pos = new Map();
  cols.forEach((col, i) => {
    const colHeight = col.length * H + (col.length - 1) * ROW;
    col.forEach((st, j) => {
      pos.set(st.name, {
        x: PAD + i * (W + COL),
        y: PAD + (height - colHeight) / 2 + j * (H + ROW),
      });
    });
  });
  return { pos, width: PAD * 2 + cols.length * W + (cols.length - 1) * COL, height: PAD * 2 + 8 + height };
}

// trackPath joins two sections: straight out, a diagonal, straight in.
function trackPath(a, b) {
  const x1 = a.x + W;
  const y1 = a.y + H / 2;
  const x2 = b.x;
  const y2 = b.y + H / 2;
  if (y1 === y2) return `M${x1} ${y1} H${x2}`;
  const room = x2 - x1 - 36;
  const run = Math.min(Math.abs(y2 - y1), room);
  const xb = x2 - 18;
  return `M${x1} ${y1} H${xb - run} L${xb} ${y2} H${x2}`;
}

const TRAVELLED = new Set(["COMPLETED", "COMPENSATING", "COMPENSATED", "COMPENSATION_FAILED"]);
const UNDOING = new Set(["COMPENSATING", "COMPENSATED", "COMPENSATION_FAILED"]);

// create makes a diagram. Its update draws a run's steps: the first time from
// nothing, then by changing what is there, so that lamps and track can move
// from one state to the next and the focus stays where it is. selected names
// the highlighted step; words gives a running step's latest output, for the
// line under it. onSelect is called with a step's name when its section is
// clicked or activated.
export function create(onSelect) {
  const el = s("svg", { role: "group", "aria-label": "Workflow steps" });
  let shape = null; // the steps and tracks el was drawn for
  let sections = new Map();
  let tracks = [];

  const draw = (steps) => {
    const { pos, width, height } = layout(steps);
    for (const [k, v] of Object.entries({ width, height, viewBox: `0 0 ${width} ${height}` })) el.setAttribute(k, v);
    tracks = [];
    sections = new Map(steps.map((st) => [st.name, section(st, pos.get(st.name), onSelect)]));
    for (const st of steps) {
      for (const dep of st.depends_on || []) {
        if (pos.has(dep)) tracks.push(track(dep, st.name, trackPath(pos.get(dep), pos.get(st.name))));
      }
    }
    el.replaceChildren(...tracks.map((t) => t.el), ...[...sections.values()].map((x) => x.el));
  };

  const update = (steps, selected, words = () => "") => {
    const now = JSON.stringify(steps.map((st) => [st.name, st.depends_on]));
    const fresh = now !== shape;
    if (fresh) draw(steps);
    shape = now;
    const byName = new Map(steps.map((st) => [st.name, st]));
    for (const t of tracks) t.update(byName.get(t.from), byName.get(t.to));
    for (const st of steps) sections.get(st.name).update(st, st.name === selected, words(st), !fresh);
  };
  return { el, update };
}

// track is the line from one section to the next. A second line lies on top
// of it and grows along it when the route is set; a third runs back when the
// steps are undone.
function track(from, to, d) {
  const set = s("path", { class: "route", d, pathLength: 100 });
  const back = s("path", { class: "reverse", d });
  return {
    from,
    to,
    el: s("g", {}, s("path", { class: "track", d }), set, back),
    update(a, b) {
      let state = "";
      if (b.status === "FAILED") state = " stop";
      else if (TRAVELLED.has(a.status) && b.status !== "PENDING" && b.status !== "SKIPPED") state = " set";
      set.setAttribute("class", "route" + state);
      const undoing = UNDOING.has(a.status) && (UNDOING.has(b.status) || b.status === "FAILED" || b.status === "CANCELLED");
      back.setAttribute("class", "reverse" + (undoing ? "" : " off"));
    },
  };
}

function section(st, p, onSelect) {
  const cx = p.x + 20;
  const cy = p.y + H / 2;
  const select = () => onSelect(st.name);
  const title = s("title", {});
  const halo = s("circle", { cx, cy, r: 12 });
  const bulb = s("circle", { cx, cy, r: 6.5 });
  const sub = s("text", { class: "sub", x: p.x + 38, y: cy + 13 });
  const items = s("g", {});
  const said = s("text", { class: "said", x: p.x + 2, y: p.y + H + 14 });
  const label = st.name.length > 16 ? st.name.slice(0, 15) + "…" : st.name;
  const el = s(
    "g",
    {
      tabindex: "0",
      role: "button",
      onclick: select,
      onkeydown: (e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          select();
        }
      },
    },
    title,
    s("rect", { x: p.x, y: p.y, width: W, height: H, rx: 5 }),
    halo,
    bulb,
    s("text", { x: p.x + 38, y: cy - 4 }, label.toUpperCase()),
    sub,
    items,
    said,
  );
  let status = null;
  return {
    el,
    update(now, selected, words, moving) {
      const lamp = lampOf(now.status);
      // A fork's inherited steps are done, but not by this run.
      const label = now.inherited_from ? "Kept" : lamp.label;
      el.setAttribute("class", "section" + (selected ? " sel" : "") + (now.inherited_from ? " kept" : ""));
      el.setAttribute("aria-label", `Step ${now.name}: ${label}` + (selected ? ", selected" : ""));
      title.textContent = `${now.name} · ${label}`;
      halo.setAttribute("class", `halo ${lamp.color || "off"}`);
      bulb.setAttribute("class", `bulb ${lamp.color}${lamp.live ? " live" : ""}`);
      sub.textContent = (agent(now) || label + progress(now)).toUpperCase();
      items.replaceChildren(...(now.items ? bar(p, now.items) : []));
      said.textContent = lamp.live ? lastWords(words) : "";
      if (moving && now.status !== status && lamp.color) {
        const ring = s("circle", { class: `ring ${lamp.color}`, cx, cy, r: 7 });
        el.append(ring);
        setTimeout(() => ring.remove(), 900);
      }
      status = now.status;
    },
  };
}

// What a running agent is at.
function agent(st) {
  if (!st.agent || st.status !== "RUNNING") return "";
  return `Turn ${st.agent.turn} ${st.agent.phase === "act" ? "tools" : "thinking"}`;
}

// The end of the last line a step wrote, as much as fits under its section.
function lastWords(text) {
  const line = text.trimEnd().split("\n").pop().trimStart();
  const max = 28;
  return line.length > max ? "…" + line.slice(1 - max) : line;
}

// A step with for_each shows how many of its items have ended, as a number
// and as a bar along its lower edge.
function progress(st) {
  if (!st.items) return "";
  const { total, ended } = tally(st.items);
  return ` ${ended}/${total}`;
}

function tally(items) {
  const total = Object.values(items).reduce((a, n) => a + n, 0);
  return { total, ended: total - (items.PENDING || 0) - (items.RUNNING || 0) };
}

const BAR = ["COMPLETED", "COMPENSATED", "COMPENSATING", "FAILED", "COMPENSATION_FAILED", "RUNNING"];

function bar(p, items) {
  const { total } = tally(items);
  let x = p.x + 4;
  return BAR.filter((status) => items[status]).map((status) => {
    const width = ((W - 8) * items[status]) / total;
    const part = s("rect", { class: `part ${lampOf(status).color}`, x, y: p.y + H - 6, width, height: 3 });
    x += width;
    return part;
  });
}

export function key() {
  const item = (cls) => s("svg", { width: 12, height: 12, "aria-hidden": "true" }, s("circle", { class: `bulb ${cls}`, cx: 6, cy: 6, r: 5 }));
  const row = (cls, label) => {
    const span = document.createElement("span");
    span.append(item(cls), label);
    return span;
  };
  const el = document.createElement("div");
  el.className = "mimic-key";
  el.append(row("green", "DONE"), row("amber", "RUNNING"), row("red", "FAILED"), row("violet", "UNDONE (COMPENSATED)"), row("", "NOT RUN"));
  return el;
}
