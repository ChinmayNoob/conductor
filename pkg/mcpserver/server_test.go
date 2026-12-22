package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// fakeAPI answers like Conductor's API for one run.
type fakeAPI struct {
	mu      sync.Mutex
	run     client.Workflow
	started []client.WorkflowRequest
	decided string
}

func (f *fakeAPI) set(change func(*client.Workflow)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(&f.run)
}

func newFake(t *testing.T) (*fakeAPI, *client.Client) {
	f := &fakeAPI{run: client.Workflow{ID: "7d2f0b0e-6f0a-4b1e-9d57-6a0f0b8c1d11", Workflow: "deploy", Status: "RUNNING",
		CreatedAt: time.Now(), UpdatedAt: time.Now(),
		Steps: []client.WorkflowStep{{Name: "build", Status: "RUNNING"}, {Name: "release", Status: "PENDING"}}}}
	reply := func(w http.ResponseWriter, code int, v any) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(v)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/workflow-definitions", func(w http.ResponseWriter, _ *http.Request) {
		region := "eu"
		reply(w, 200, []client.Definition{
			{Name: "deploy", Description: "Deploy a service", Tool: true, Inputs: map[string]client.WorkflowInput{
				"service": {Required: true, Description: "Which one"}, "region": {Default: &region}}},
			{Name: "cleanup", Description: "Not a tool"},
			{Name: "get_run", Description: "Would hide a tool", Tool: true},
		})
	})
	mux.HandleFunc("POST /v1/workflows", func(w http.ResponseWriter, r *http.Request) {
		var req client.WorkflowRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		defer f.mu.Unlock()
		if req.Workflow != "deploy" {
			reply(w, 404, map[string]string{"error": "no workflow definition named " + req.Workflow})
			return
		}
		f.started = append(f.started, req)
		reply(w, 201, f.run)
	})
	mux.HandleFunc("GET /v1/workflows/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.PathValue("id") != f.run.ID {
			reply(w, 404, map[string]string{"error": "workflow not found"})
			return
		}
		reply(w, 200, f.run)
	})
	mux.HandleFunc("POST /v1/workflows/{id}/steps/{step}/{verb}", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Comment string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		defer f.mu.Unlock()
		f.decided = r.PathValue("step") + " " + r.PathValue("verb") + " " + body.Comment
		reply(w, 200, f.run)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return f, client.New(srv.URL, "key")
}

func connect(t *testing.T, c *client.Client) *mcp.ClientSession {
	t.Helper()
	s, err := New(context.Background(), c, "test")
	if err != nil {
		t.Fatal(err)
	}
	ct, st := mcp.NewInMemoryTransports()
	if _, err := s.Connect(context.Background(), st, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil).Connect(context.Background(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

func content(t *testing.T, r *mcp.CallToolResult) string {
	t.Helper()
	if len(r.Content) != 1 {
		t.Fatalf("content = %v", r.Content)
	}
	return r.Content[0].(*mcp.TextContent).Text
}

func TestWorkflowsAreTools(t *testing.T) {
	f, c := newFake(t)
	cs := connect(t, c)
	list, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range list.Tools {
		names = append(names, tool.Name)
		if tool.Name == "deploy" {
			b, _ := json.Marshal(tool.InputSchema)
			want := `{"additionalProperties":false,"properties":{"region":{"default":"eu","type":"string"},"service":{"description":"Which one","type":"string"}},"required":["service"],"type":"object"}`
			if string(b) != want {
				t.Errorf("schema %s, want %s", b, want)
			}
		}
		if tool.Name == "get_run" && tool.Description == "Would hide a tool" {
			t.Error("a workflow replaced one of the server's own tools")
		}
	}
	if !slices.Contains(names, "deploy") || slices.Contains(names, "cleanup") {
		t.Errorf("tools = %v", names)
	}

	// A client without tasks gets the result, once there is one.
	go func() {
		time.Sleep(300 * time.Millisecond)
		f.set(func(w *client.Workflow) {
			w.Status = "COMPLETED"
			w.Steps = []client.WorkflowStep{{Name: "build", Status: "COMPLETED", Outputs: map[string]string{"image": "app:7"}}}
		})
	}()
	r, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "deploy", Arguments: map[string]any{"service": "shop"}})
	if err != nil {
		t.Fatal(err)
	}
	if text := content(t, r); r.IsError || !strings.Contains(text, `"image":"app:7"`) || !strings.Contains(text, "COMPLETED") {
		t.Errorf("result (error %v) %s", r.IsError, text)
	}
	if in, _ := json.Marshal(f.started[0].Input); string(in) != `{"service":"shop"}` {
		t.Errorf("input %s", in)
	}
}

func TestFailuresAreToolErrors(t *testing.T) {
	f, c := newFake(t)
	cs := connect(t, c)
	r, err := cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "start_workflow", Arguments: map[string]any{"workflow": "nope"}})
	if err != nil {
		t.Fatal(err)
	}
	if text := content(t, r); !r.IsError || text != "no workflow definition named nope" {
		t.Errorf("error %v: %s", r.IsError, text)
	}

	f.set(func(w *client.Workflow) { w.Status, w.ErrorMessage = "FAILED", "step build failed: exit status 2" })
	r, err = cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "deploy", Arguments: map[string]any{"service": "shop"}})
	if err != nil {
		t.Fatal(err)
	}
	if text := content(t, r); !r.IsError || !strings.Contains(text, "exit status 2") {
		t.Errorf("a failed run: error %v: %s", r.IsError, text)
	}
	// Asking about it is fine, though.
	r, err = cs.CallTool(context.Background(), &mcp.CallToolParams{Name: "get_run", Arguments: map[string]any{"run_id": f.run.ID}})
	if err != nil || r.IsError {
		t.Errorf("get_run: %v, error %v", err, r.IsError)
	}
}

// rpc sends a message as a client with the tasks extension does, over HTTP.
func rpc(t *testing.T, h http.Handler, method, name string, params map[string]any, elicit bool) map[string]any {
	t.Helper()
	caps := map[string]any{"extensions": map[string]any{tasksExtension: map[string]any{}}}
	if elicit {
		caps["elicitation"] = map[string]any{"form": map[string]any{}}
	}
	params["_meta"] = map[string]any{"io.modelcontextprotocol/protocolVersion": "2026-07-28",
		"io.modelcontextprotocol/clientCapabilities": caps, "io.modelcontextprotocol/clientInfo": map[string]any{"name": "t", "version": "1"}}
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	r := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json, text/event-stream")
	r.Header.Set("Mcp-Protocol-Version", "2026-07-28")
	r.Header.Set("Mcp-Method", method)
	if name != "" {
		r.Header.Set("Mcp-Name", name)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("%s: HTTP %d %s", method, w.Code, w.Body)
	}
	return out
}

func httpHandler(t *testing.T, c *client.Client) http.Handler {
	return mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		s, err := New(r.Context(), c, "test")
		if err != nil {
			t.Error(err)
		}
		return s
	}, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
}

func result(t *testing.T, m map[string]any) map[string]any {
	t.Helper()
	r, ok := m["result"].(map[string]any)
	if !ok {
		t.Fatalf("no result: %v", m)
	}
	return r
}

func TestRunsAreMCPTasks(t *testing.T) {
	f, c := newFake(t)
	h := httpHandler(t, c)

	caps := result(t, rpc(t, h, "server/discover", "", map[string]any{}, false))["capabilities"].(map[string]any)
	if _, ok := caps["extensions"].(map[string]any)[tasksExtension]; !ok {
		t.Errorf("capabilities %v don't include tasks", caps)
	}

	// The call returns at once, with the run as a task.
	begin := time.Now()
	r := result(t, rpc(t, h, "tools/call", "deploy", map[string]any{"name": "deploy", "arguments": map[string]any{"service": "shop"}}, true))
	if r["resultType"] != "task" || r["taskId"] != f.run.ID || r["status"] != "working" || time.Since(begin) > 5*time.Second {
		t.Fatalf("new task = %v", r)
	}
	if ttl, ok := r["ttlMs"]; !ok || ttl != nil {
		t.Errorf("ttlMs = %v (present %v), want null", ttl, ok)
	}
	if _, ok := r["content"]; ok {
		t.Error("a task is not a tool result")
	}

	get := func(elicit bool) map[string]any {
		return result(t, rpc(t, h, "tasks/get", "", map[string]any{"taskId": f.run.ID}, elicit))
	}
	if r := get(true); r["resultType"] != "complete" || r["status"] != "working" || r["statusMessage"] != "0 of 2 steps done; running build." {
		t.Errorf("working task = %v", r)
	}

	// An approval step asks the person, if the client can.
	f.set(func(w *client.Workflow) {
		w.Steps = []client.WorkflowStep{{Name: "build", Status: "COMPLETED"},
			{Name: "sign_off", Status: "RUNNING", Wait: &client.StepWait{Kind: "approval", Message: "Ship it?", Waiting: true}}}
	})
	r = get(true)
	ask, _ := r["inputRequests"].(map[string]any)["approval:sign_off"].(map[string]any)
	if r["status"] != "input_required" || ask["method"] != "elicitation/create" || !strings.Contains(ask["params"].(map[string]any)["message"].(string), "Ship it?") {
		t.Errorf("waiting task = %v", r)
	}
	if r := get(false); r["status"] != "working" || !strings.Contains(r["statusMessage"].(string), "approval") {
		t.Errorf("without elicitation = %v", r)
	}

	answer := func(v map[string]any) {
		t.Helper()
		r := result(t, rpc(t, h, "tasks/update", "", map[string]any{"taskId": f.run.ID, "inputResponses": map[string]any{"approval:sign_off": v}}, true))
		if r["resultType"] != "complete" {
			t.Errorf("tasks/update = %v", r)
		}
	}
	for _, action := range []string{"decline", "cancel"} {
		if answer(map[string]any{"action": action}); f.decided != "" {
			t.Errorf("%s decided %q; the step must keep waiting", action, f.decided)
		}
	}
	if answer(map[string]any{"action": "accept", "content": map[string]any{"approve": false, "comment": "not on a Friday"}}); f.decided != "sign_off reject not on a Friday" {
		t.Errorf("decided %q", f.decided)
	}
	if answer(map[string]any{"action": "accept", "content": map[string]any{"approve": true}}); f.decided != "sign_off approve " {
		t.Errorf("decided %q", f.decided)
	}

	// A failed run is a completed task whose result is an error.
	f.set(func(w *client.Workflow) { w.Status, w.ErrorMessage = "FAILED", "step build failed" })
	r = get(true)
	if res, _ := r["result"].(map[string]any); r["status"] != "completed" || res["isError"] != true {
		t.Errorf("failed run = %v", r)
	}
	f.set(func(w *client.Workflow) { w.Status = "CANCELLED" })
	if r := get(true); r["status"] != "cancelled" {
		t.Errorf("cancelled run = %v", r)
	}

	m := rpc(t, h, "tasks/get", "", map[string]any{"taskId": "nope"}, true)
	if e, _ := m["error"].(map[string]any); e["code"] != float64(-32602) {
		t.Errorf("unknown task = %v", m)
	}
}
