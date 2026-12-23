// The train register: a signal box writes down every movement, in order. Here
// it is a tape under the diagram with an entry for every change of the run.
// Moving the needle back shows the run as it was; at the end of the tape is
// the present, which a live run keeps moving.
//
// The tape is drawn by entry and not by time: a run that waits a day for an
// approval would otherwise have all its work in one dot. Long waits have
// their length written on them instead.
//
// What the run was like is the server's to say. It replays the history up to
// an entry, the same way for every client; this file only asks for it.

import { get, h, s, span } from "./core.js";

const PAGE = 1000; // entries read at once
const KEPT = 400; // moments kept, for going back and forth
const PLAYED = 150; // steps a long run is played in, at most

// kindOf says which mark an entry gets on the tape, if any.
function kindOf(e) {
  if (e.event.endsWith("failed")) return "fail";
  if (e.event.endsWith(".retrying")) return "retry";
  if (e.event.endsWith("compensating") || e.event.endsWith("compensated")) return "undo";
  return "";
}

const MARKS = { fail: "failure", retry: "retry", undo: "undo" };
const LAMP = { fail: "red", retry: "amber", undo: "violet" };

const glyph = (d) => s("svg", { viewBox: "0 0 16 16", width: 14, height: 14, "aria-hidden": "true" }, s("path", { d, fill: "currentColor" }));
const PLAY = "M4 2.5v11l9-5.5z";
const PAUSE = "M4 3h3v10H4zM9 3h3v10H9z";
const BACK = "M11 3v10L4 8z";
const ON = "M5 3v10l7-5z";

// create makes the register of a run. onMoment is called with the run as it
// was and the entry that made it so, or with nothing for the present.
export function create(runID, onMoment) {
  let entries = [];
  let at = null; // the entry looked at, by index; null is the present
  let playing = 0; // the timer that turns the next page
  let stopped = false;

  const tape = s("svg", { class: "tape", height: 46, "aria-hidden": "true" });
  const future = h("div", { class: "tape-future" });
  const needle = h("div", { class: "tape-needle" });
  const tip = h("div", { class: "tape-tip", hidden: true });
  const slider = h("input", { type: "range", min: "0", max: "0", step: "1", value: "0", "aria-label": "Moment of the run" });
  const control = (label, d, act) => {
    const b = h("button", { type: "button", class: "tape-btn", "aria-label": label, title: label }, glyph(d));
    b.addEventListener("click", act);
    return b;
  };
  const play = control("Play", PLAY, () => (playing ? pause() : start()));
  const now = h("button", { type: "button", class: "tape-now", title: "Back to the present (End)" }, "BACK TO NOW");
  now.addEventListener("click", () => { pause(); move(entries.length - 1); play.focus(); });
  const readout = h("div", { class: "tape-readout" });
  const spoken = h("div", { class: "sr-only", role: "status" });
  const line = h("div", { class: "tape-line" }, tape, future, needle, slider, tip);
  const el = h("section", { class: "register", "aria-label": "History of the run", hidden: true },
    line,
    h("div", { class: "tape-row" },
      h("div", { class: "tape-controls" }, control("Back one entry (←)", BACK, () => { pause(); step(-1, true); }), play, control("On one entry (→)", ON, () => { pause(); step(1, true); })),
      readout, now),
    spoken);

  // --- the tape ---

  const times = []; // of each entry since the first, in seconds, never falling
  const where = (i) => (entries.length < 2 ? 100 : (100 * i) / (entries.length - 1));
  const pct = (x) => x.toFixed(3) + "%";

  const drawTape = () => {
    const n = entries.length;
    const parts = [];
    // The track, in the colour of what the run was doing.
    const bounds = [0];
    entries.forEach((e, i) => { if (e.event.startsWith("run.") && e.event !== "run.cancel_requested" && i > 0) bounds.push(i); });
    bounds.forEach((from, b) => {
      const to = bounds[b + 1] ?? n - 1;
      const kind = entries[from].status === "COMPENSATING" ? "undoing" : entries[from].status === "FAILED" ? "failed" : "going";
      parts.push(s("line", { class: "tape-track " + kind, x1: pct(where(from)), x2: pct(where(to)), y1: 25, y2: 25 }));
    });
    if (n <= 240) entries.forEach((_, i) => parts.push(s("line", { class: "tape-tick", x1: pct(where(i)), x2: pct(where(i)), y1: 22, y2: 28 })));
    const width = tape.clientWidth;
    const labels = []; // where they are, in pixels: the longest wait first
    for (const [i, secs] of waits()) {
      const mid = (where(i - 1) + where(i)) / 2;
      parts.push(s("line", { class: "tape-wait", x1: pct(where(i - 1)), x2: pct(where(i)), y1: 25, y2: 25 }));
      const x = (mid / 100) * width;
      if (labels.some((other) => Math.abs(other - x) < 44)) continue;
      labels.push(x);
      parts.push(s("text", { class: "tape-waited", x: pct(mid), y: 42 }, span(secs)));
    }
    // One mark per pixel is enough, however many items failed at once.
    const seen = new Set();
    entries.forEach((e, i) => {
      const kind = kindOf(e);
      const x = where(i);
      const key = kind + Math.round(x * 8);
      if (!kind || seen.has(key)) return;
      seen.add(key);
      parts.push(s("svg", { x: pct(x), overflow: "visible", class: "tape-mark " + kind }, mark(kind)));
    });
    tape.replaceChildren(...parts);
  };

  // waits finds the longest pauses of the run, the ones worth pointing out.
  const waits = () => {
    const total = times[times.length - 1];
    if (entries.length > 120) return [];
    return times.map((t, i) => [i, i ? t - times[i - 1] : 0])
      .filter(([, secs]) => secs >= 1 && secs >= total * 0.12)
      .sort((a, b) => b[1] - a[1]).slice(0, 3);
  };

  // --- moving ---

  const index = () => at ?? entries.length - 1;

  const move = (i, speak = false) => {
    if (!entries.length) return;
    const last = entries.length - 1;
    const present = at === null;
    at = i >= last ? null : Math.max(0, i);
    if (at === null) {
      pause();
      wanted = null;
      if (!present) onMoment(null);
    } else load();
    draw();
    if (speak) spoken.textContent = describe(index());
  };
  const step = (by, speak) => move(index() + by, speak);

  // jump goes to the next mark in a direction, or to the end.
  const jump = (by) => {
    let i = index() + by;
    while (i > 0 && i < entries.length - 1 && !kindOf(entries[i])) i += by;
    move(i, true);
  };

  const since = (i) => `+${span(times[i])}`;
  const describe = (i) => {
    const e = entries[i];
    return `${i + 1} of ${entries.length}, ${since(i)}: ${e.text}` + (at === null ? ", the present" : "");
  };

  const draw = () => {
    const i = index();
    const e = entries[i];
    const x = pct(where(i));
    slider.max = String(entries.length - 1);
    slider.value = String(i);
    slider.setAttribute("aria-valuetext", describe(i));
    needle.style.left = x;
    future.style.left = x;
    future.hidden = at === null;
    needle.classList.toggle("present", at === null);
    now.hidden = at === null;
    const kind = kindOf(e);
    readout.replaceChildren(
      h("span", { class: "tape-when", title: new Date(e.at).toLocaleString() }, `#${e.seq}`, h("span", {}, since(i))),
      h("span", { class: "lamp " + (LAMP[kind] || "") }),
      h("span", { class: "tape-what" }, e.text));
    readout.title = e.text;
  };

  // load shows the entry that is looked at. While the needle is dragged there
  // is no use in every moment it passes, only in the one where it is when the
  // last answer has come.
  const moments = new Map();
  let wanted = null;
  let loading = false;
  const moment = (e) => {
    if (!moments.has(e.seq)) {
      if (moments.size >= KEPT) moments.delete(moments.keys().next().value);
      const answer = get(`/workflows/${runID}/history/${e.seq}`);
      answer.catch(() => moments.delete(e.seq));
      moments.set(e.seq, answer);
    }
    return moments.get(e.seq);
  };
  const load = async () => {
    wanted = entries[at];
    if (loading) return;
    loading = true;
    try {
      while (wanted && !stopped) {
        const e = wanted;
        const run = await moment(e);
        if (wanted === e) wanted = null;
        if (at !== null && !stopped) onMoment(run, e);
      }
    } catch (err) {
      wanted = null;
      if (at !== null) readout.replaceChildren(h("span", { class: "lamp red" }), h("span", { class: "tape-what" }, "This moment didn't load: " + err.message));
    } finally {
      loading = false;
    }
  };

  // --- playing ---

  const start = () => {
    if (!entries.length) return;
    if (at === null) move(0);
    play.replaceChildren(glyph(PAUSE));
    play.setAttribute("aria-label", "Pause");
    play.title = "Pause (space)";
    turn();
  };
  const pause = () => {
    clearTimeout(playing);
    playing = 0;
    play.replaceChildren(glyph(PLAY));
    play.setAttribute("aria-label", "Play");
    play.title = "Play (space)";
  };
  // turn goes on after a pause that tells short waits from long ones, without
  // taking as long as they did. A long run skips entries, but none with a mark.
  const turn = () => {
    const from = index();
    const most = Math.max(1, Math.ceil(entries.length / PLAYED));
    let next = from + 1;
    while (next < from + most && next < entries.length - 1 && !kindOf(entries[next])) next++;
    const gap = Math.max(0, (times[next] ?? 0) - times[from]);
    playing = setTimeout(async () => {
      await moment(entries[next]).catch(() => {});
      if (!playing) return;
      move(next);
      if (kindOf(entries[next])) spoken.textContent = entries[next].text;
      if (at !== null) turn();
    }, Math.min(1100, 170 + 260 * Math.log1p(gap)));
  };

  // --- reading the history ---

  let reading = false;
  let again = false;
  // read gets what is new. Calls while it does are one more round.
  const read = async () => {
    if (reading) { again = true; return; }
    reading = true;
    try {
      do {
        again = false;
        let page = await readOn();
        // An entry can be committed after one with a higher number. The total
        // tells that one was missed.
        if (page && entries.length < page.total) {
          entries = [];
          page = await readOn();
        }
        if (page && !stopped) tell(page.recording);
      } while (again && !stopped);
    } finally {
      reading = false;
    }
  };
  const readOn = async () => {
    const held = at === null ? null : entries[at].seq;
    let all = entries;
    let page;
    do {
      const after = all.length ? all[all.length - 1].seq : 0;
      page = await get(`/workflows/${runID}/history?after=${after}&limit=${PAGE}`);
      all = all.concat(page.entries);
    } while (page.entries.length === PAGE && !stopped);
    entries = all;
    if (held !== null) at = Math.max(0, entries.findIndex((e) => e.seq === held));
    return page;
  };

  const tell = (recording) => {
    el.hidden = false;
    if (!entries.length) {
      if (recording === "none") el.replaceChildren(h("p", { class: "tape-none" }, "No history: this run had finished before Conductor began to record it. A fork of it will have one."));
      return;
    }
    // The times are when transactions began: of two at once, the later entry
    // can have the earlier one.
    times.length = 0;
    const first = Date.parse(entries[0].at);
    for (const e of entries) times.push(Math.max(times[times.length - 1] ?? 0, (Date.parse(e.at) - first) / 1000));
    drawTape();
    draw();
  };

  // --- hands ---

  slider.addEventListener("input", () => { pause(); move(Number(slider.value)); });
  line.addEventListener("pointermove", (ev) => {
    if (ev.pointerType === "touch" || !entries.length) return;
    const box = tape.getBoundingClientRect();
    const x = Math.min(1, Math.max(0, (ev.clientX - box.left) / box.width));
    const i = Math.round(x * (entries.length - 1));
    tip.hidden = false;
    tip.textContent = `#${entries[i].seq}  ${since(i)}  ${entries[i].text}`;
    tip.style.left = pct(where(i));
    // It hangs from its middle, or from its side at the ends of the tape.
    tip.style.setProperty("--hang", `${-100 * x}%`);
  });
  line.addEventListener("pointerleave", () => { tip.hidden = true; });

  // The arrows work anywhere on the page, but where they mean something else.
  const busy = (t) => t !== slider && t.closest?.("input, select, textarea, dialog, .console, .table-wrap");
  const onKey = (ev) => {
    if (!entries.length || ev.ctrlKey || ev.altKey || ev.metaKey || busy(ev.target)) return;
    const arrow = { ArrowLeft: -1, ArrowRight: 1 }[ev.key];
    if (arrow) {
      pause();
      if (ev.shiftKey) jump(arrow);
      else step(arrow, ev.target !== slider);
    } else if (ev.key === " " && ev.target === slider) {
      if (playing) pause();
      else start();
    } else return;
    ev.preventDefault();
  };
  document.addEventListener("keydown", onKey);
  const resized = new ResizeObserver(() => { if (times.length) drawTape(); });
  resized.observe(tape);

  return {
    el,
    read: () => read().catch((err) => console.warn(err)),
    past: () => at !== null,
    // last is the end of the tape as a moment, which has what the present
    // doesn't tell: every step's attempts.
    last: () => (entries.length ? moment(entries[entries.length - 1]) : Promise.reject(new Error("no history"))),
    stop: () => {
      stopped = true;
      clearTimeout(playing);
      document.removeEventListener("keydown", onKey);
      resized.disconnect();
    },
  };
}

// mark draws a kind: a red diamond over the track where something failed, an
// amber turn where it was tried again, and a violet drop under it where work
// was undone. They differ in shape and place, not only in colour.
function mark(kind) {
  if (kind === "fail") return s("path", { d: "M0 3l5 5-5 5-5-5z" });
  if (kind === "retry") return s("path", { d: "M3.4 6A4 4 0 1 0 4 9.4", fill: "none" });
  return s("path", { d: "M-4 33h8l-4 7z" });
}

// key explains the marks, for the foot of the board.
export function key() {
  return h("div", { class: "tape-key" }, Object.entries(MARKS).map(([kind, label]) =>
    h("span", {}, s("svg", { width: 12, height: 16, viewBox: kind === "undo" ? "-6 29 12 16" : "-6 0 12 16", class: "tape-mark " + kind, "aria-hidden": "true" }, mark(kind)), label.toUpperCase())));
}
