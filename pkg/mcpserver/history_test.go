package mcpserver_test

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/mcpserver"
	"github.com/ChinmayNoob/conductor/test/stack"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// A model that is asked why a run failed can find out, and look at the run
// as it was just before.
func TestWhyARunFailed(t *testing.T) {
	s := stack.Start(t, func(_ context.Context, task *grpcapi.TaskRequest) (string, map[string]string, error) {
		if task.Data == "push" {
			return "", nil, errors.New("registry is full")
		}
		return "", map[string]string{"image": "app:7"}, nil
	})
	ctx, c := context.Background(), client.New(s.URL, s.Key)
	_, err := c.ApplyDefinition(ctx, []byte(`
name: publish
defaults: {retries: 1, retry_delay: 1}
steps:
  - {name: build, run: build}
  - {name: push, run: push, depends_on: [build]}
`))
	if err != nil {
		t.Fatal(err)
	}
	wf, err := c.StartWorkflow(ctx, client.WorkflowRequest{Workflow: "publish"})
	if err == nil {
		_, err = c.WaitForWorkflow(ctx, wf.ID)
	}
	if err != nil {
		t.Fatal(err)
	}

	server, err := mcpserver.New(ctx, c, "test")
	if err != nil {
		t.Fatal(err)
	}
	here, there := mcp.NewInMemoryTransports()
	if _, err := server.Connect(ctx, there, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(ctx, here, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	call := func(tool string, args map[string]any) (string, bool) {
		t.Helper()
		args["run_id"] = wf.ID
		r, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		return r.Content[0].(*mcp.TextContent).Text, r.IsError
	}

	all, _ := call("get_run_history", map[string]any{})
	if !strings.Contains(all, "the run started") || !strings.Contains(all, "build completed") {
		t.Errorf("history %s", all)
	}
	build, _ := call("get_run_history", map[string]any{"step": "build"})
	if strings.Contains(build, "push") {
		t.Errorf("history of build %s", build)
	}
	wrong, _ := call("get_run_history", map[string]any{"failures_only": true})
	retry := regexp.MustCompile(`#(\d+) \+\S+s push: attempt 1 failed and will be retried: registry is full`).FindStringSubmatch(wrong)
	if retry == nil || strings.Contains(wrong, "started") {
		t.Fatalf("failures %s", wrong)
	}

	past, isError := call("get_run", map[string]any{"as_of": json.Number(retry[1])})
	if isError || !strings.Contains(past, `"status":"RUNNING"`) || !strings.Contains(past, `"image":"app:7"`) ||
		!strings.Contains(past, "RUNNING (attempt 1 failed: registry is full)") {
		t.Errorf("as of #%s (error %v) %s", retry[1], isError, past)
	}
	if text, isError := call("get_run", map[string]any{"as_of": 999999}); !isError || !strings.Contains(text, "no entry") {
		t.Errorf("a moment that isn't there: error %v, %s", isError, text)
	}
}
