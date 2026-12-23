// The mimic diagram: a workflow run drawn the way a signal box draws its
// railway. Steps are track sections with a signal lamp; dependencies are
// track. A route lights green as steps complete and red where it stopped;
// compensation runs back along the route as a moving violet line. While a step
// runs, the last words it wrote pass by under its section.
//
// A workflow that is code has no graph beforehand. Its steps are one line of
// track, in the order in which the function came to them, that is laid as it
// goes and turns to a new row where the board ends.

import { s, lampOf, plain } from "./core.js";

const W = 176; // section width
const H = 56;
const COL = 92; // gap between columns
const ROW = 26; // gap between rows, with room for a line of output
const PAD = 14;

const LINE = { gap: 44, row: 50, pad: 24, shown: 60, block: 20 };

// layoutLine places the steps of a function in rows of so many columns.
function layoutLine(steps, columns) {
  const pos = new Map(steps.map((st, i) => [st.name, {
    x: LINE.pad + (i % columns) * (W + LINE.gap),
    y: PAD + Math.floor(i / columns) * (H + LINE.row),
  }]));
  const rows = Math.ceil(steps.length / columns);
  return { pos, width: LINE.pad * 2 + columns * W + (columns - 1) * LINE.gap, height: PAD * 2 + 8 + rows * H + (rows - 1) * LINE.row };
}

// lastOf is the part of a long line that is drawn. It moves on by a block of
// steps at a time, so that the board isn't laid anew with each of them.
export function lastOf(steps) {
  const over = steps.length - LINE.shown;
  return over > 0 ? steps.slice(Math.ceil(over / LINE.block) * LINE.block) : steps;
}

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
  if (x2 <= x1) { // on to the next row of a line
    const between = a.y + H + LINE.row - 16;
    return `M${x1} ${y1} H${x1 + 14} V${between} H${x2 - 14} V${y2} H${x2}`;
  }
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
// clicked or activated. With line, the steps are those of a function.
export function create(onSelect) {
  const rails = s("g", {});
  const boxes = s("g", {});
  const el = s("svg", { role: "group", "aria-label": "Workflow steps" }, rails, boxes);
  let shape = null; // the steps and tracks el was drawn for
  let names = []; // of the line that is drawn
  let sections = new Map();
  let tracks = [];

  const size = ({ width, height }) => {
    for (const [k, v] of Object.entries({ width, height, viewBox: `0 0 ${width} ${height}` })) el.setAttribute(k, v);
  };

  const draw = (steps) => {
    const { pos, width, height } = layout(steps);
    size({ width, height });
    tracks = [];
    sections = new Map(steps.map((st) => [st.name, section(st, pos.get(st.name), onSelect)]));
    for (const st of steps) {
      for (const dep of st.depends_on || []) {
        if (pos.has(dep)) tracks.push(track(dep, st.name, trackPath(pos.get(dep), pos.get(st.name))));
      }
    }
    rails.replaceChildren(...tracks.map((t) => t.el));
    boxes.replaceChildren(...[...sections.values()].map((x) => x.el));
  };

  // extend lays the line on to the steps that are new. Only if what is there
  // isn't its beginning, as when somebody goes back in time, it starts over.
  const extend = (steps, columns) => {
    const goesOn = shape === "line " + columns && names.length <= steps.length && names.every((name, i) => name === steps[i].name);
    if (!goesOn) {
      names = [];
      sections = new Map();
      tracks = [];
      rails.replaceChildren();
      boxes.replaceChildren();
    }
    shape = "line " + columns;
    const { pos, width, height } = layoutLine(steps, columns);
    size({ width, height });
    for (const st of steps.slice(names.length)) {
      const before = names[names.length - 1];
      const box = section(st, pos.get(st.name), onSelect);
      sections.set(st.name, box);
      boxes.append(box.el);
      names.push(st.name);
      if (!before) continue;
      const rail = track(before, st.name, trackPath(pos.get(before), pos.get(st.name)));
      tracks.push(rail);
      rails.append(rail.el);
      if (goesOn) {
        box.el.classList.add("laid");
        rail.el.getBoundingClientRect(); // so that the route is seen to grow
      }
    }
    return goesOn;
  };

  const update = (steps, selected, words = () => "", line = false) => {
    let moving = true;
    if (line) {
      const room = (el.parentElement?.clientWidth || 1000) - LINE.pad * 2 + LINE.gap;
      moving = extend(steps, Math.max(1, Math.floor(room / (W + LINE.gap))));
    } else {
      const now = JSON.stringify(steps.map((st) => [st.name, st.depends_on]));
      moving = now === shape;
      if (!moving) draw(steps);
      shape = now;
    }
    const byName = new Map(steps.map((st) => [st.name, st]));
    for (const t of tracks) t.update(byName.get(t.from), byName.get(t.to), line);
    for (const st of steps) sections.get(st.name).update(st, st.name === selected, words(st), moving);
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
    update(a, b, line) {
      let state = line ? " set" : ""; // the function got there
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
      const label = now.inherited_from ? "Kept" : waits(now) || lamp.label;
      el.classList.add("section");
      el.classList.toggle("sel", selected);
      el.classList.toggle("kept", !!now.inherited_from);
      el.setAttribute("aria-label", `Step ${now.name}: ${label}` + (selected ? ", selected" : ""));
      title.textContent = `${now.name} · ${label}`;
      halo.setAttribute("class", `halo ${lamp.color || "off"}`);
      bulb.setAttribute("class", `bulb ${lamp.color}${lamp.live ? " live" : ""}`);
      sub.textContent = (agent(now) || label + progress(now)).toUpperCase();
      items.replaceChildren(...(now.items ? bar(p, now.items) : []));
      said.textContent = lamp.live ? lastWords(plain(words)) : "";
      if (moving && now.status !== status && lamp.color) {
        const ring = s("circle", { class: `ring ${lamp.color}`, cx, cy, r: 7 });
        el.append(ring);
        setTimeout(() => ring.remove(), 900);
      }
      status = now.status;
    },
  };
}

// What there is to say of a step of a function besides its status.
function waits(st) {
  if (st.kind && st.status === "COMPLETED" && st.attempt > 1) return `Done, attempt ${st.attempt}`;
  if (!st.kind || st.status !== "RUNNING") return "";
  if (st.kind === "sleep") return "Sleeping";
  if (st.wait?.waiting) return "Waiting";
  if (st.retry_at) return "Tries again";
  return st.attempt > 1 ? `Attempt ${st.attempt}` : "";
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
