package workflow

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestMCPStepResolvesArguments(t *testing.T) {
	d, err := Parse([]byte(`
name: file-issue
inputs: {title: {required: true}, votes: {default: "3"}}
steps:
  - name: file
    type: mcp
    mcp:
      url: https://mcp.example.com/mcp?team=ops
      headers: {Authorization: "Bearer $TRACKER_TOKEN"}
      tool: create_issue
      arguments:
        title: "${{ inputs.title }}"
        meta: {votes: "${{ inputs.votes }}", tags: [bug, "from ${{ workflow.id }}"]}
        urgent: true
`))
	if err != nil {
		t.Fatal(err)
	}
	spec, err := d.StepTask("file", Context{WorkflowID: "w1", Inputs: map[string]string{"title": "$HOME & ${{ inputs.votes }}", "votes": "3"}})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"title":  "$HOME & ${{ inputs.votes }}", // a value is never resolved again
		"meta":   map[string]any{"votes": "3", "tags": []any{"bug", "from w1"}},
		"urgent": true,
	}
	if !reflect.DeepEqual(spec.MCP.Arguments, want) || !spec.MCP.Coerce {
		t.Fatalf("arguments %#v, coerce %v", spec.MCP.Arguments, spec.MCP.Coerce)
	}
	if spec.Command != "mcp create_issue on mcp.example.com/mcp" {
		t.Errorf("summary %q; it must not show the URL's query", spec.Command)
	}
	if spec.Labels["type.shell"] != "" {
		t.Error("a server reached by URL needs no shell")
	}
	// The definition is stored as JSON; the engine's own fields stay out of it.
	raw, _ := json.Marshal(d)
	if strings.Contains(string(raw), "coerce") || !strings.Contains(string(raw), "$TRACKER_TOKEN") {
		t.Errorf("stored definition: %s", raw)
	}
}

func TestMCPCommandNeedsAShellWorker(t *testing.T) {
	d, err := Parse([]byte(`{name: a, steps: [{name: s, type: mcp, mcp: {command: my-server, tool: x}, labels: {zone: eu}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	spec, err := d.StepTask("s", Context{})
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]string{"type.shell": "true", "zone": "eu"}; !reflect.DeepEqual(spec.Labels, want) {
		t.Fatalf("labels %v, want %v", spec.Labels, want)
	}
}

func TestMCPValidation(t *testing.T) {
	step := func(mcp string) string { return `{name: a, steps: [{name: s, type: mcp, mcp: ` + mcp + `}]}` }
	agent := func(mcp string) string {
		return `{name: a, steps: [{name: s, type: agent, agent: {prompt: hi, mcp: ` + mcp + `}}]}`
	}
	for def, want := range map[string]string{
		step(`{url: "https://x.dev/mcp"}`):                                                       "tool is required",
		step(`{tool: t}`):                                                                        "either url or command",
		step(`{tool: t, url: "https://x.dev", command: c}`):                                      "either url or command",
		step(`{tool: t, url: "ftp://x.dev"}`):                                                    "not an http(s) URL",
		step(`{tool: t, command: c, headers: {A: b}}`):                                           "headers need a url",
		step(`{tool: t, url: "https://x.dev", headers: {A: "${{ inputs.token }}"}}`):             "cannot contain ${{ }}",
		step(`{tool: t, command: "run ${{ inputs.x }}"}`):                                        "cannot contain ${{ }}",
		step(`{tool: t, url: "https://x.dev", arguments: {a: ["${{ steps.nope.outputs.x }}"]}}`): `mcp.arguments.a[0]: ${{ steps.nope.outputs.x }}: unknown step`,
		step(`{tool: t, url: "https://x.dev", list: true}`):                                      "list",
		agent(`[{name: "a b", url: "https://x.dev"}]`):                                           "name must be",
		agent(`[{name: a, url: "https://x.dev"}, {name: a, url: "https://y.dev"}]`):              "duplicate server",
		agent(`[{name: a}]`):                                                                     "agent.mcp[0]: set either",
	} {
		if _, err := Parse([]byte(def)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s:\n  got %v\n  want %q", def, err, want)
		}
	}
	if _, err := Parse([]byte(agent(`[{name: gh, url: "https://x.dev/mcp", headers: {Authorization: "Bearer $T"}, tools: [a], timeout: 30s}]`))); err != nil {
		t.Error(err)
	}
}
