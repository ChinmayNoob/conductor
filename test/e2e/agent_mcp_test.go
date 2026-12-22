//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// Conductor's own MCP server, as the workers reach it.
func internalMCP() string {
	fallback := "http://api:8081/mcp"
	if env("E2E_PLATFORM", "compose") == "kubernetes" {
		fallback = "http://" + env("E2E_K8S_RELEASE", "conductor") + "-api:8081/mcp"
	}
	return env("E2E_INTERNAL_MCP_URL", fallback)
}

// An agent finds its tools on two MCP servers, one reached by URL and one
// started as a command, and uses them next to a shell tool. Both servers
// are Conductor itself: the agent starts another workflow and reads it back.
func TestAgentUsesMCPServers(t *testing.T) {
	needMockLLM(t)
	c := newClient(t)
	greeter, name := uniqueName("greeter"), uniqueName("mcp-agent")
	applyDefinition(t, c, `
name: `+greeter+`
description: Greets someone.
tool: true
inputs: {who: {required: true}}
steps:
  - {name: greet, run: 'echo "greeting=hello $INPUT_WHO" >> "$CONDUCTOR_OUTPUT"'}
`)
	applyDefinition(t, c, fmt.Sprintf(`
name: %[1]s
steps:
  - name: work
    type: agent
    env: {CONDUCTOR_URL: "%[3]s", CONDUCTOR_API_KEY: "%[4]s"}
    agent:
      prompt: |
        Greet Ada, then check.
        [[mock: {"tool_calls": [[{"name": "remote__%[2]s", "arguments": {"who": "Ada"}}, {"name": "note", "arguments": {"text": "asked"}}],
                                [{"name": "local__list_runs", "arguments": {"workflow": "%[2]s"}}, {"name": "remote__cancel_run", "arguments": {}}]],
                 "answer": "Ada was greeted."}]]
      tools:
        - {name: note, run: 'echo "noted: $ARG_TEXT"'}
      mcp:
        - name: remote
          url: %[5]s
          headers: {Authorization: "Bearer %[4]s"}
        - name: local
          command: conductorctl mcp
          tools: [list_runs]
`, name, greeter, strings.TrimSuffix(internalMCP(), "/mcp"), apiKey, internalMCP()))

	wf := waitWorkflow(t, c, startWorkflow(t, c, name, nil).ID, 2*time.Minute)
	if wf.Status != "COMPLETED" || wf.Step("work").Outputs["answer"] != "Ada was greeted." {
		t.Fatalf("workflow %s: %s", wf.Status, wf.ErrorMessage)
	}
	run, err := c.GetAgentRun(ctxTimeout(t, 10*time.Second), wf.Step("work").AgentRunID)
	if err != nil {
		t.Fatal(err)
	}
	roles := map[string]int{}
	for _, task := range run.Tasks {
		roles[task.Role]++
	}
	if roles["list"] != 2 || roles["llm"] != 3 || roles["tool"] != 4 {
		t.Errorf("tasks by role %v; want 2 listings, 3 model calls and 4 tool calls", roles)
	}
	transcript := string(run.Messages)
	for _, want := range []string{"hello Ada", "noted: asked", greeter, "error: "} {
		if !strings.Contains(transcript, want) {
			t.Errorf("the conversation lacks %q: %s", want, transcript)
		}
	}
}

// Without a model: an mcp step calls one tool, with arguments from the run
// and outputs for later steps.
func TestMCPStep(t *testing.T) {
	c := newClient(t)
	greeter, name := uniqueName("greeter"), uniqueName("mcp-step")
	applyDefinition(t, c, `
name: `+greeter+`
steps:
  - {name: greet, run: echo hello}
`)
	applyDefinition(t, c, fmt.Sprintf(`
name: %s
inputs: {limit: {default: "3"}}
steps:
  - name: look
    type: mcp
    mcp:
      url: %s
      headers: {Authorization: "Bearer %s"}
      tool: list_runs
      arguments: {workflow: "%s", limit: "${{ inputs.limit }}"}
  - name: report
    depends_on: [look]
    run: 'echo "got: $TEXT"'
    env: {TEXT: "${{ steps.look.outputs.text }}"}
`, name, internalMCP(), apiKey, greeter))
	started := startWorkflow(t, c, greeter, nil)
	wf := waitWorkflow(t, c, startWorkflow(t, c, name, nil).ID, 2*time.Minute)
	if wf.Status != "COMPLETED" {
		t.Fatalf("workflow %s: %s", wf.Status, wf.ErrorMessage)
	}
	if report := waitTask(t, c, wf.Step("report").TaskID, time.Minute); !strings.Contains(report.Output, started.ID) {
		t.Errorf("report %q lacks run %s", report.Output, started.ID)
	}
}
