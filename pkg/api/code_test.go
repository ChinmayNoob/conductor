package api_test

import (
	"cmp"
	"net/http"
	"strings"
	"testing"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/test/stack"
)

const shop = "{name: shop, code: {app: store, version: 1}, inputs: {order: {required: true}}}"

func (f *fixture) process(name string) *stack.CodeProcess {
	return &stack.CodeProcess{T: f.t, URL: f.stack.URL, Key: f.stack.Key, App: "store", Name: name, Serves: map[string]int{"shop": 1}}
}

// startShop starts a run of a workflow that is code.
func (f *fixture) startShop() *client.Workflow {
	f.t.Helper()
	_, err := f.ApplyDefinition(f.ctx, []byte(shop))
	f.must(err)
	wf, err := f.StartWorkflow(f.ctx, client.WorkflowRequest{Workflow: "shop", Input: map[string]string{"order": "A-7"}})
	f.must(err)
	return wf
}

// answered checks what the API said to a process with code.
func (f *fixture) answered(code int, msg string, want int, why string) {
	f.t.Helper()
	if code != want || !strings.Contains(msg, why) {
		f.t.Errorf("got HTTP %d %q, want %d about %q", code, msg, want, why)
	}
}

// A function does a step, waits for a person without holding a process, goes
// on in another one, and returns.
func TestARunOfCode(t *testing.T) {
	f := start(t)
	wf := f.startShop()
	if wf.Code == nil || wf.Code.App != "store" || wf.Code.State != "queued" {
		t.Errorf("without a process the run is %+v", wf.Code)
	}

	one := f.process("one")
	turn := one.Turn()
	if turn.WorkflowID != wf.ID || len(turn.Steps) != 0 || string(turn.Input) != `{"order":"A-7"}` {
		t.Fatalf("got turn %+v", turn)
	}
	code, msg := one.Start(turn, 0, "run", "reserve", map[string]any{"call": `reserve("A-7")`, "args_hash": "h"})
	f.answered(code, msg, http.StatusOK, "")
	code, msg = one.Report(turn, "0", map[string]any{"status": "COMPLETED", "result": map[string]any{"shelf": 3}})
	f.answered(code, msg, http.StatusNoContent, "")
	code, msg = one.Start(turn, 1, "approval", "approval", map[string]any{"message": "Ship it?"})
	f.answered(code, msg, http.StatusOK, "")
	code, msg = one.End(turn, map[string]any{"outcome": "waiting", "waiting": []int{1}})
	f.answered(code, msg, http.StatusOK, "")

	wf, err := f.GetWorkflow(f.ctx, wf.ID)
	f.must(err)
	if s := wf.Step("reserve"); wf.Code.State != "waiting" || s.Call != `reserve("A-7")` || string(s.Result) != `{"shelf":3}` {
		t.Errorf("while it waits the run is %+v with step %+v", wf.Code, s)
	}
	_, err = f.ApproveStep(f.ctx, wf.ID, "approval", "fine")
	f.must(err)

	two := f.process("two")
	turn = two.Turn()
	if len(turn.Steps) != 2 || string(turn.Steps[0].Result) != `{"shelf":3}` || turn.Steps[1].Status != "COMPLETED" {
		t.Fatalf("the next process got the journal %+v", turn.Steps)
	}
	// Another step where the journal has one is noticed, and nothing written.
	var started struct{ Conflict string }
	code, msg = two.Post("turns/"+turn.ID+"/steps", map[string]any{"lease": turn.Lease, "number": 0, "kind": "run", "name": "pay", "attempt": 1}, &started)
	if f.answered(code, msg, http.StatusOK, ""); started.Conflict == "" {
		t.Error("step 0 became another one")
	}
	code, msg = two.End(turn, map[string]any{"outcome": "completed", "result": "sent"})
	f.answered(code, msg, http.StatusOK, "")

	wf = f.finish(wf.ID)
	if wf.Status != "COMPLETED" || string(wf.Code.Result) != `"sent"` || wf.Code.State != "" {
		t.Errorf("the run is %s: %+v", wf.Status, wf.Code)
	}
	h, err := f.WorkflowHistory(f.ctx, wf.ID)
	f.must(err)
	past, err := f.GetWorkflowAt(f.ctx, wf.ID, find(t, h, "step.completed", "reserve").Seq)
	f.must(err)
	if len(past.Steps) != 1 || past.Status != "RUNNING" || string(past.Step("reserve").Result) != `{"shelf":3}` {
		t.Errorf("after its first step the run was %+v", past)
	}
}

// A process that says nothing of a turn has lost it. Whatever it still sends
// about it is refused, and changes nothing.
func TestALateProcessIsRefused(t *testing.T) {
	f := start(t)
	wf := f.startShop()
	late, next := f.process("late"), f.process("next")
	old := late.Turn()
	code, msg := late.Start(old, 0, "run", "pay", nil)
	f.answered(code, msg, http.StatusOK, "")

	// The engine believes it only after a few seconds: an answer that brings a
	// turn and a poll that doesn't list it yet can cross.
	var turn *stack.CodeTurn
	for late.Serves = nil; turn == nil; {
		late.Poll(0) // without the turn that it has
		if turns := next.Poll(1); len(turns) > 0 {
			turn = turns[0]
		}
	}
	if turn.WorkflowID != wf.ID || len(turn.Steps) != 1 || turn.Steps[0].Status != "RUNNING" {
		t.Fatalf("the next process got %+v", turn)
	}
	code, msg = next.Start(turn, 0, "run", "pay", map[string]any{"attempt": 2})
	f.answered(code, msg, http.StatusOK, "")

	code, msg = late.Report(old, "0", map[string]any{"status": "COMPLETED", "result": "late"})
	f.answered(code, msg, http.StatusConflict, "")
	code, msg = late.Start(old, 1, "run", "pack", nil)
	f.answered(code, msg, http.StatusConflict, "")
	code, msg = late.Start(old, 1, "sleep", "sleep", map[string]any{"seconds": 1})
	f.answered(code, msg, http.StatusConflict, "")
	code, msg = late.End(old, map[string]any{"outcome": "completed", "result": "late"})
	f.answered(code, msg, http.StatusConflict, "")

	code, msg = next.Report(turn, "0", map[string]any{"status": "COMPLETED", "result": "good"})
	f.answered(code, msg, http.StatusNoContent, "")
	code, msg = next.End(turn, map[string]any{"outcome": "completed", "result": "good"})
	f.answered(code, msg, http.StatusOK, "")
	wf = f.finish(wf.ID)
	if len(wf.Steps) != 1 || string(wf.Steps[0].Result) != `"good"` || wf.Steps[0].Attempt != 2 || string(wf.Code.Result) != `"good"` {
		t.Errorf("the run is %+v with steps %+v", wf.Code, wf.Steps)
	}
}

func TestCodeRefusals(t *testing.T) {
	f := start(t)
	f.startShop()
	p := f.process("one")
	turn := p.Turn()
	poll := func(change map[string]any) map[string]any {
		body := map[string]any{"app": "store", "instance": "x", "slots": 1}
		for k, v := range change {
			body[k] = v
		}
		return body
	}
	step := func(kind string, change map[string]any) map[string]any {
		body := map[string]any{"lease": turn.Lease, "number": 0, "kind": kind, "name": "step"}
		for k, v := range change {
			body[k] = v
		}
		return body
	}
	steps, end := "turns/"+turn.ID+"/steps", "turns/"+turn.ID+"/end"
	large := strings.Repeat("x", 256<<10)
	for _, tt := range []struct {
		path string
		body map[string]any
		code int // 400 if 0
		why  string
	}{
		{"poll", poll(map[string]any{"app": "My Store"}), 0, "app must be"},
		{"poll", poll(map[string]any{"instance": "a b"}), 0, "instance must be"},
		{"poll", poll(map[string]any{"slots": 0}), 0, "slots"},
		{"poll", poll(map[string]any{"wait_seconds": 60}), 0, "wait_seconds"},
		{"poll", poll(map[string]any{"workflows": []any{map[string]any{"name": "shop", "version": 0}}}), 0, "version 0"},
		{steps, step("dance", nil), 0, "unknown kind"},
		{steps, step("run", nil), 0, "attempt must be"},
		{steps, step("run", map[string]any{"attempt": 1, "name": "a b"}), 0, "name must be"},
		{steps, step("run", map[string]any{"attempt": 1, "number": 10000}), 0, "at most 10000 steps"},
		{steps, step("sleep", map[string]any{"seconds": -1}), 0, "seconds must be"},
		{steps, step("approval", nil), 0, "message must have"},
		{steps, step("signal", map[string]any{"signal": "?"}), 0, "signal names"},
		{steps, step("task", nil), 0, "task is required"},
		{steps, step("task", map[string]any{"task": map[string]any{"type": "shell"}}), 0, ""},
		{"turns/x/steps", step("run", map[string]any{"attempt": 1}), 0, "invalid turn ID"},
		{steps + "/x", map[string]any{"status": "COMPLETED"}, 0, "must be a number"},
		{steps + "/0", map[string]any{"status": "PENDING"}, 0, "can't be reported"},
		{steps + "/0", map[string]any{"status": "COMPLETED", "result": large}, http.StatusRequestEntityTooLarge, "at most 262144"},
		{end, map[string]any{"lease": turn.Lease, "outcome": "completed", "result": large}, http.StatusRequestEntityTooLarge, "at most 262144"},
		{end, map[string]any{"lease": turn.Lease, "outcome": "waiting"}, 0, "for which steps"},
		{end, map[string]any{"lease": turn.Lease, "outcome": "bored"}, 0, "bored"},
	} {
		code, msg := p.Post(tt.path, tt.body, nil)
		if code != cmp.Or(tt.code, http.StatusBadRequest) || !strings.Contains(msg, tt.why) {
			t.Errorf("%s %.200v: got HTTP %d %q, want %d about %q", tt.path, tt.body, code, msg, cmp.Or(tt.code, 400), tt.why)
		}
	}
	code, msg := p.End(turn, map[string]any{"outcome": "completed"})
	f.answered(code, msg, http.StatusOK, "")
}

// A key serves the functions of its own namespace, and a turn of another one
// doesn't exist for it, even if it knows the turn's ID.
func TestCodeStaysInItsNamespace(t *testing.T) {
	f := start(t)
	f.startShop()
	turn := f.process("ours").Turn()

	_, err := f.CreateNamespace(f.ctx, client.Namespace{Name: "other"})
	f.must(err)
	key, err := f.CreateAPIKey(f.ctx, "theirs", "other", false)
	f.must(err)
	theirs := f.process("ours")
	theirs.Key = key.Key
	if got := theirs.Poll(0.5); len(got) != 0 {
		t.Errorf("another namespace got %+v", got)
	}
	code, msg := theirs.Start(turn, 0, "run", "step", nil)
	f.answered(code, msg, http.StatusConflict, "")
	code, msg = theirs.Start(turn, 0, "sleep", "step", map[string]any{"seconds": 1})
	f.answered(code, msg, http.StatusConflict, "")
	code, msg = theirs.End(turn, map[string]any{"outcome": "completed"})
	f.answered(code, msg, http.StatusConflict, "")
	theirs.Namespace = "default"
	code, _ = theirs.Post("poll", map[string]any{"app": "store", "instance": "x", "slots": 1}, nil)
	f.answered(code, "", http.StatusForbidden, "")

	// Theirs has the same app and instance names, and is another process.
	code, msg = f.process("ours").Start(turn, 0, "run", "step", nil)
	f.answered(code, msg, http.StatusOK, "")
}
