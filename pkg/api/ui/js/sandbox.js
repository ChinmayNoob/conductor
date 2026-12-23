// What ran in a sandbox: the program, why it ended, the limits it had and the
// files it left. All of it was written by a program or a model.

import { download, h, plain, span, shortID } from "./core.js";
import { button, table } from "./views.js";

const STOPPED = {
  timeout: (l) => `it ran longer than ${l.timeout_seconds} s`,
  memory: (l) => `it used more than ${size(l.memory_bytes)} of memory`,
  output: (l) => `it printed more than ${size(l.output_bytes)}`,
};

export function size(n) {
  if (n < 1024) return n + " bytes";
  return n < 1 << 20 ? +(n / 1024).toFixed(1) + " KB" : +(n / (1 << 20)).toFixed(1) + " MB";
}

export const source = (code) => h("pre", { class: "source", tabindex: "0" }, code);

// question shows what a person is asked, which may be a whole program.
export const question = (text) => h("div", { class: "question" + (text.trim().includes("\n") ? " lines" : "") }, text);

// codeOf reads the arguments a model gave to run_code, if they make sense.
export function codeOf(args) {
  try {
    const { code, language } = JSON.parse(args);
    if (typeof code === "string") return { code, language: String(language || "python") };
  } catch { /* it is shown as it is */ }
  return null;
}

// program shows what a sandbox task was given.
export function program(t) {
  const spec = t.spec || {};
  const files = Object.entries(spec.files || {});
  return h("div", { class: "sandbox" },
    h("div", {}, h("span", { class: "faint" }, spec.language || "python", spec.image && ", in " + spec.image), source(spec.code || "")),
    (files.length > 0 || spec.files_from) && h("div", {}, h("span", { class: "plate" }, "Files it began with"),
      h("div", { class: "outputs", style: "margin-top:8px" },
        spec.files_from && h("span", {}, "those of task ", h("a", { class: "mono", href: "#/tasks/" + encodeURIComponent(spec.files_from) }, shortID(spec.files_from))),
        files.map(([path, content]) => h("code", {}, `${path} (${size(new Blob([content]).size)})`)))));
}

// result shows what became of the program.
export function result(t) {
  const r = t.sandbox;
  const l = r.limits;
  const facts = [
    r.stopped ? ["Stopped", l && STOPPED[r.stopped] ? STOPPED[r.stopped](l) : r.stopped, "wider"] : ["Exit status", r.exit_code],
    ["The program took", span(r.duration_ms / 1000)],
    ["Runtime", r.runtime === "runsc" ? "gVisor, a kernel of its own" : r.runtime ? `${r.runtime}, on the host's kernel` : "–"],
    ["Network", "none"],
    l && ["Limits", `${size(l.memory_bytes)} memory · ${l.cpus} CPU · ${l.processes} processes · ${size(l.disk_bytes)} disk · ${size(l.output_bytes)} output · ${l.timeout_seconds} s`, "wider"],
  ].filter(Boolean);
  return h("div", { class: "sandbox" },
    h("dl", { class: "facts" }, facts.map(([k, v, cls]) => h("div", { class: cls }, h("dt", {}, k), h("dd", {}, v)))),
    r.files?.length > 0 && table([
      { label: "File it left", cell: (f) => h("span", { class: "mono" }, f.path) },
      { label: "Size", num: true, cell: (f) => size(f.size) },
      { label: "", cell: (f) => button("Download", () => download(`/tasks/${t.id}/file?path=${encodeURIComponent(f.path)}`, plain(f.path.split("/").pop())), "small") },
    ], r.files),
    r.not_kept?.length > 0 && table([
      { label: "Not kept", cell: (f) => h("span", { class: "mono" }, f.path) },
      { label: "Why", cell: (f) => f.why },
    ], r.not_kept));
}
