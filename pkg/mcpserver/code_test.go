package mcpserver

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
)

// A model is told of a run of code where it is and what its last steps were.
func TestDescribeARunOfCode(t *testing.T) {
	until := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	code := func(state string) *client.CodeState { return &client.CodeState{App: "store", Version: 2, State: state} }
	for _, tt := range []struct {
		name string
		wf   client.Workflow
		want []string
	}{
		{"nobody serves it", client.Workflow{Status: "RUNNING", Code: code("queued")}, []string{"version 2", "app store", "waiting for a process"}},
		{"it sleeps", client.Workflow{Status: "RUNNING", Code: code("waiting"), Steps: []client.WorkflowStep{
			{Name: "sleep", Call: "sleep(3 days)", Status: "RUNNING", Wait: &client.StepWait{Kind: "sleep", Waiting: true, Deadline: &until}}}},
			[]string{"0 steps done", "sleeping until 2026-01-02"}},
		{"it failed", client.Workflow{Status: "FAILED", ErrorMessage: "ValueError: no", Code: code("")}, []string{"The run failed: ValueError: no"}},
		{"it returned", client.Workflow{Status: "COMPLETED", Code: &client.CodeState{Result: json.RawMessage(`{"ok":true}`)}},
			[]string{"The run completed.", `"result":{"ok":true}`}},
		{"a step failed", client.Workflow{Status: "RUNNING", Code: code("running"), Steps: []client.WorkflowStep{
			{Name: "pay", Call: "pay(7)", Status: "FAILED", Error: "no money"}, {Name: "ask", Call: "ask()", Status: "COMPLETED", Result: json.RawMessage("1")}}},
			[]string{`"pay":"FAILED pay(7): no money"`, `"step_results":{"ask":1}`}},
	} {
		got, err := json.Marshal(describe(&tt.wf))
		if err != nil {
			t.Fatal(err)
		}
		for _, want := range tt.want {
			if !strings.Contains(string(got), want) {
				t.Errorf("%s: no %q in %s", tt.name, want, got)
			}
		}
	}

	long := client.Workflow{Status: "RUNNING", Code: code("running")}
	for i := range 250 {
		long.Steps = append(long.Steps, client.WorkflowStep{Name: fmt.Sprintf("pack-%d", i), Status: "COMPLETED"})
	}
	if r := describe(&long); len(r.Steps) != maxCodeSteps || r.Steps["pack-249"] == "" {
		t.Errorf("of 250 steps a model sees %d", len(r.Steps))
	}
}
