// The dialog that branches a new run off from a finished one.

import { api, get, h, toast } from "./core.js";

// open asks where to fork the run, with which version and inputs, and goes to
// the new run once there is one. The server decides which steps keep their
// results, and says why if it can't be done.
export async function open(run, step) {
  const latest = await get("/workflow-definitions/" + encodeURIComponent(run.workflow)).then((d) => d.version, () => run.version);
  const inputs = Object.entries(run.input && typeof run.input === "object" ? run.input : {});

  const from = h("select", { id: "fork-from" }, run.steps.map((st) => h("option", { value: st.name, selected: st.name === step }, st.name)));
  const versions = [];
  for (let v = latest; v > 0 && versions.length < 50; v--) versions.push(v);
  if (run.version && !versions.includes(run.version)) versions.push(run.version);
  const version = h("select", { id: "fork-version" }, versions.map((v) => h("option", { value: v, selected: v === run.version },
    `v${v}` + (v === run.version ? " – as the original" : v === latest ? " – the latest" : ""))));
  const fields = inputs.map(([name, value]) => {
    const was = typeof value === "string" ? value : JSON.stringify(value);
    const field = h("input", { type: "text", id: "fork-input-" + name, value: was, autocomplete: "off", spellcheck: "false" });
    const label = h("label", { for: field.id }, name);
    field.addEventListener("input", () => label.classList.toggle("changed", field.value !== was));
    return { name, was, field, label };
  });
  const error = h("p", { class: "error", role: "alert", hidden: true });
  const go = h("button", { class: "btn primary", type: "submit" }, "Start the fork");

  const dialog = h("dialog", { class: "sheet", "aria-labelledby": "fork-title" },
    h("form", { method: "dialog" },
      h("span", { class: "plate" }, "New run from an old one"),
      h("h2", { id: "fork-title" }, "Fork ", h("span", { class: "mono" }, run.id.slice(0, 8))),
      h("p", { class: "soft" }, run.code
        ? "The function starts over, and gets the results that this run recorded until it comes to the step you choose. From there on everything is done anew. Results that were undone don't count, nor does what follows them. This run stays as it is, whatever becomes of the fork."
        : "The step you choose and everything after it run anew. The other steps that had completed keep their results, unless they were undone. This run stays as it is, whatever becomes of the fork."),
      h("div", { class: "sheet-fields" },
        h("label", { for: "fork-from" }, "From step"), from,
        h("label", { for: "fork-version" }, "Definition"), version,
        fields.map((f) => [f.label, f.field])),
      error,
      h("div", { class: "actions" },
        h("button", { class: "btn", type: "button", onclick: () => dialog.close() }, "Cancel"), go)));

  dialog.querySelector("form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    go.disabled = true;
    error.hidden = true;
    const changed = Object.fromEntries(fields.filter((f) => f.field.value !== f.was).map((f) => [f.name, f.field.value]));
    try {
      const fork = await api("POST", `/workflows/${run.id}/fork`, { from_step: from.value, version: Number(version.value) || 0, input: changed });
      dialog.close();
      toast("Forked from " + from.value);
      location.hash = "#/workflows/" + fork.id;
    } catch (err) {
      error.textContent = err.message;
      error.hidden = false;
      go.disabled = false;
    }
  });
  dialog.addEventListener("close", () => dialog.remove());
  document.body.append(dialog);
  dialog.showModal();
}
