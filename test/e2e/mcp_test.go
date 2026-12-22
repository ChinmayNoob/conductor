//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type withKey struct{ key string }

func (k withKey) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+k.key)
	return http.DefaultTransport.RoundTrip(r)
}

func mcpConnect(t *testing.T, key string) (*mcp.ClientSession, error) {
	t.Helper()
	return mcp.NewClient(&mcp.Implementation{Name: "e2e", Version: "1"}, nil).Connect(ctxTimeout(t, time.Minute),
		&mcp.StreamableClientTransport{Endpoint: apiURL + "/mcp", HTTPClient: &http.Client{Transport: withKey{key}}}, nil)
}

// An AI tool finds a workflow as a tool, runs it, and is told that a person
// has to approve.
func TestMCPServer(t *testing.T) {
	c := newClient(t)
	name := uniqueName("mcp")
	applyDefinition(t, c, `
name: `+name+`
description: Greets someone, once a person agrees.
tool: true
inputs:
  who: {required: true, description: Who to greet}
steps:
  - name: sign_off
    type: approval
    approval: {message: "Greet ${{ inputs.who }}?"}
  - name: greet
    depends_on: [sign_off]
    run: echo "greeting=hello $INPUT_WHO" >> "$CONDUCTOR_OUTPUT"
`)
	cs, err := mcpConnect(t, apiKey)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()
	call := func(tool string, args map[string]any) (run struct {
		RunID, Status, Summary string
		Outputs                map[string]map[string]string
	}) {
		t.Helper()
		r, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		text := r.Content[0].(*mcp.TextContent).Text
		var raw struct {
			RunID   string                       `json:"run_id"`
			Status  string                       `json:"status"`
			Summary string                       `json:"summary"`
			Outputs map[string]map[string]string `json:"outputs"`
		}
		if err := json.Unmarshal([]byte(text), &raw); err != nil || r.IsError {
			t.Fatalf("%s: error %v: %s", tool, r.IsError, text)
		}
		run.RunID, run.Status, run.Summary, run.Outputs = raw.RunID, raw.Status, raw.Summary, raw.Outputs
		return run
	}

	run := call(name, map[string]any{"who": "Ada"})
	if run.Status != "RUNNING" || !strings.Contains(run.Summary, "Greet Ada?") {
		t.Fatalf("a run that waits for a person = %+v", run)
	}
	if _, err := c.ApproveStep(ctxTimeout(t, 30*time.Second), run.RunID, "sign_off", ""); err != nil {
		t.Fatal(err)
	}
	run = call("get_run", map[string]any{"run_id": run.RunID, "wait_seconds": 30})
	if run.Status != "COMPLETED" || run.Outputs["greet"]["greeting"] != "hello Ada" {
		t.Errorf("finished run = %+v", run)
	}

	if _, err := mcpConnect(t, "wrong"); err == nil {
		t.Error("connected with a wrong key")
	}
}
