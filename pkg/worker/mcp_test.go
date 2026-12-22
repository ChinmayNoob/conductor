package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type issueArgs struct {
	Title string   `json:"title"`
	Votes int      `json:"votes,omitempty"`
	Tags  []string `json:"tags,omitempty"`
}

type issue struct {
	ID    int    `json:"id"`
	State string `json:"state"`
}

func tracker() *mcp.Server {
	s := mcp.NewServer(&mcp.Implementation{Name: "tracker", Version: "1"}, nil)
	mcp.AddTool(s, &mcp.Tool{Name: "create_issue", Description: "File an issue"},
		func(_ context.Context, req *mcp.CallToolRequest, in issueArgs) (*mcp.CallToolResult, issue, error) {
			if in.Title == "refuse" {
				return nil, issue{}, errors.New("titles need two words")
			}
			key, _ := req.Params.Meta["conductor.dev/idempotency-key"].(string)
			text := "filed " + in.Title + " as " + key + " for " + os.Getenv("TRACKER_USER")
			return &mcp.CallToolResult{Content: []mcp.Content{
				&mcp.TextContent{Text: text}, &mcp.ImageContent{MIMEType: "image/png", Data: []byte("1234")},
			}}, issue{ID: 40 + in.Votes, State: "open"}, nil
		})
	mcp.AddTool(s, &mcp.Tool{Name: "delete_issue"},
		func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
			return nil, nil, nil
		})
	return s
}

// trackerURL serves the tracker to requests carrying the right key, and
// repeats a wrong key in its refusal.
func trackerURL(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return tracker() }, &mcp.StreamableHTTPOptions{Stateless: true})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if key := r.Header.Get("Authorization"); key != "Bearer s3cret-token" {
			http.Error(w, "no access with "+key, http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &requests
}

func mcpWorker(t *testing.T) *Server {
	t.Helper()
	t.Setenv("TRACKER_TOKEN", "s3cret-token")
	t.Setenv("WRONG_TOKEN", "hunter2-hunter2")
	t.Setenv("CLUSTER_SECRET", "not for tasks")
	return NewServer(Options{PassEnv: []string{"TRACKER_TOKEN", "WRONG_TOKEN"}})
}

func callMCP(t *testing.T, w *Server, s workflow.MCPSpec) (result, error) {
	t.Helper()
	return w.runMCP(context.Background(), "task-1", spec(t, s), nil, 20*time.Second)
}

func auth(variable string) map[string]string {
	return map[string]string{"Authorization": "Bearer " + variable}
}

func TestMCPTaskCallsATool(t *testing.T) {
	w := mcpWorker(t)
	url, _ := trackerURL(t)
	if w.Labels()[LabelMCP] != "true" {
		t.Fatal("the worker doesn't advertise mcp tasks")
	}
	res, err := callMCP(t, w, workflow.MCPSpec{
		MCPServer: workflow.MCPServer{URL: url, Headers: auth("$TRACKER_TOKEN")}, Tool: "create_issue", Coerce: true,
		// As expressions leave them: strings, whatever the tool declares.
		Arguments: map[string]any{"title": "007", "votes": "2", "tags": `["a","b"]`},
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := "filed 007 as task-1 for \n[image image/png, 4 bytes]"; res.output != want {
		t.Errorf("output %q, want %q", res.output, want)
	}
	if res.outputs["id"] != "42" || res.outputs["state"] != "open" || res.outputs["text"] != res.output {
		t.Errorf("outputs %v", res.outputs)
	}
}

func TestMCPTaskFailures(t *testing.T) {
	w := mcpWorker(t)
	url, requests := trackerURL(t)
	server := workflow.MCPServer{URL: url, Headers: auth("${TRACKER_TOKEN}")}
	refuse := map[string]any{"title": "refuse"}

	for name, c := range map[string]struct {
		spec      workflow.MCPSpec
		want      string
		permanent bool
	}{
		"a tool's own error may be retried":  {workflow.MCPSpec{MCPServer: server, Tool: "create_issue", Arguments: refuse}, "titles need two words", false},
		"an agent's model reads it at once":  {workflow.MCPSpec{MCPServer: server, Tool: "create_issue", Arguments: refuse, ForAgent: true}, "titles need two words", true},
		"no such tool":                       {workflow.MCPSpec{MCPServer: server, Tool: "nope"}, "nope", true},
		"a variable tasks may not see":       {workflow.MCPSpec{MCPServer: workflow.MCPServer{URL: url, Headers: auth("$CLUSTER_SECRET")}, Tool: "x"}, "no variable CLUSTER_SECRET", true},
		"the wrong key is not repeated back": {workflow.MCPSpec{MCPServer: workflow.MCPServer{URL: url, Headers: auth("$WRONG_TOKEN")}, Tool: "x"}, "Unauthorized", false},
	} {
		res, err := callMCP(t, w, c.spec)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
			continue
		}
		if _, perm := retryAdvice(err); perm != c.permanent {
			t.Errorf("%s: permanent %v, want %v (%v)", name, perm, c.permanent, err)
		}
		if all := err.Error() + res.output; strings.Contains(all, "hunter2") || strings.Contains(all, "not for tasks") {
			t.Errorf("%s: a secret leaked: %s", name, all)
		}
	}
	if requests.Load() == 0 {
		t.Error("the server was never asked")
	}
}

func TestMCPTaskListsTools(t *testing.T) {
	w := mcpWorker(t)
	url, _ := trackerURL(t)
	server := workflow.MCPServer{URL: url, Headers: auth("$TRACKER_TOKEN")}
	res, err := callMCP(t, w, workflow.MCPSpec{MCPServer: server, List: true, Only: []string{"create_issue"}})
	if err != nil {
		t.Fatal(err)
	}
	tools := res.outputs["tools"]
	if res.output != "1 tools: create_issue" || !strings.Contains(tools, `"description":"File an issue"`) || !strings.Contains(tools, `"votes"`) {
		t.Fatalf("output %q, tools %s", res.output, tools)
	}
	_, err = callMCP(t, w, workflow.MCPSpec{MCPServer: server, List: true, Only: []string{"create_issue", "gone"}})
	if _, perm := retryAdvice(err); !perm || !strings.Contains(err.Error(), "no tool gone") {
		t.Fatalf("a missing tool: %v", err)
	}
}

// The test binary is also an MCP server over stdin and stdout.
func TestMain(m *testing.M) {
	if os.Getenv("CONDUCTOR_TEST_MCP_SERVER") != "" {
		if err := tracker().Run(context.Background(), &mcp.StdioTransport{}); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestMCPTaskRunsACommand(t *testing.T) {
	w := mcpWorker(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	s := workflow.MCPSpec{MCPServer: workflow.MCPServer{Command: exe}, Tool: "create_issue", Arguments: map[string]any{"title": "x"}}
	env := taskEnv(w.env, map[string]string{"CONDUCTOR_TEST_MCP_SERVER": "1", "TRACKER_USER": "ops"})
	res, err := w.runMCP(context.Background(), "task-2", spec(t, s), env, 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(res.output, "filed x as task-2 for ops") {
		t.Errorf("output %q: the command should get the task's environment", res.output)
	}
	// Workers that run no commands don't run these either.
	only := NewServer(Options{Types: []string{"mcp"}})
	if _, err := only.runMCP(context.Background(), "t", spec(t, s), env, time.Second); err == nil || !strings.Contains(err.Error(), "does not run commands") {
		t.Errorf("a worker without shell tasks ran a command: %v", err)
	}
}
