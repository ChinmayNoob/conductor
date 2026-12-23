//go:build e2e

package e2e

import (
	"net/http"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/test/stack"
)

// A process that has a workflow as code dies in the middle of a step. Another
// one goes on: what was done stays done, the step in the middle is called
// again. Then the run sleeps without a process, and has a worker do a task.
// (That the Python SDK does its part is for sdk/python/tests to check.)
func TestCodeOutlivesItsProcess(t *testing.T) {
	c := newClient(t)
	name := uniqueName("code")
	process := func(instance string) *stack.CodeProcess {
		return &stack.CodeProcess{T: t, URL: apiURL, Key: apiKey, App: name, Name: instance, Serves: map[string]int{name: 1}}
	}
	ok := func(code int, msg string) {
		t.Helper()
		if code >= 300 {
			t.Fatalf("HTTP %d: %s", code, msg)
		}
	}
	applyDefinition(t, c, "{name: "+name+", code: {app: "+name+", version: 1}}")
	run := startWorkflow(t, c, name, nil)

	first := process("first")
	old := first.Turn()
	ok(first.Start(old, 0, "run", "charge", nil))
	ok(first.Report(old, "0", map[string]any{"status": "COMPLETED", "result": "receipt-1"}))
	ok(first.Start(old, 1, "run", "pack", nil))
	died := time.Now()
	first.Die(old)

	second := process("second")
	turn := second.Turn()
	if waited := time.Since(died); waited > 25*time.Second {
		t.Errorf("nobody noticed for %s that the process was gone", waited)
	}
	if turn.WorkflowID != run.ID || len(turn.Steps) != 2 || string(turn.Steps[0].Result) != `"receipt-1"` || turn.Steps[1].Status != "RUNNING" {
		t.Fatalf("the second process was given %+v", turn)
	}
	if code, msg := first.Report(old, "1", map[string]any{"status": "COMPLETED", "result": "too late"}); code != http.StatusConflict {
		t.Errorf("the dead process still wrote to the journal: HTTP %d %s", code, msg)
	}
	ok(second.Start(turn, 1, "run", "pack", map[string]any{"attempt": 2}))
	ok(second.Report(turn, "1", map[string]any{"status": "COMPLETED", "result": "box"}))
	ok(second.Start(turn, 2, "sleep", "sleep", map[string]any{"seconds": 1}))
	ok(second.Start(turn, 3, "task", "label", map[string]any{"task": map[string]any{"type": "shell", "command": "echo printed"}}))
	ok(second.End(turn, map[string]any{"outcome": "waiting", "waiting": []int{2, 3}}))

	turn = second.Turn()
	if len(turn.Steps) != 4 || turn.Steps[2].Status != "COMPLETED" || turn.Steps[3].Status != "COMPLETED" {
		t.Fatalf("after the wait the journal is %+v", turn.Steps)
	}
	ok(second.End(turn, map[string]any{"outcome": "completed", "result": "sent"}))

	done := waitWorkflow(t, c, run.ID, time.Minute)
	if done.Status != "COMPLETED" || string(done.Code.Result) != `"sent"` || string(done.Step("pack").Result) != `"box"` {
		t.Errorf("the run is %s with %+v and steps %+v", done.Status, done.Code, done.Steps)
	}
	h := historyOf(t, c, run.ID)
	last := at(t, c, run.ID, h.Entries[len(h.Entries)-1])
	wantSteps(t, last, map[string]string{"charge": "COMPLETED", "pack": "COMPLETED", "sleep": "COMPLETED", "label": "COMPLETED"})

	fork, err := c.ForkWorkflow(ctxTimeout(t, 10*time.Second), run.ID, client.ForkRequest{FromStep: "pack"})
	if err != nil {
		t.Fatal(err)
	}
	turn = second.Turn()
	if turn.WorkflowID != fork.ID || len(turn.Steps) != 1 || string(turn.Steps[0].Result) != `"receipt-1"` {
		t.Errorf("the fork starts with %+v", turn)
	}
	ok(second.End(turn, map[string]any{"outcome": "completed"}))
	if got := waitWorkflow(t, c, fork.ID, time.Minute); got.Status != "COMPLETED" || got.Step("charge").InheritedFrom != run.ID {
		t.Errorf("the fork is %s with steps %+v", got.Status, got.Steps)
	}
}
