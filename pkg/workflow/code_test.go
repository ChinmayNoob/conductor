package workflow

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestCodeDefinitions(t *testing.T) {
	for _, c := range []struct{ yaml, err string }{
		{`{name: order, code: {app: shop, version: 2}, inputs: {id: {}}}`, ""},
		{`{name: order, code: {app: shop}}`, "code.version must be 1 or more"},
		{`{name: order, code: {app: "My Shop", version: 1}}`, "code.app"},
		{`{name: order, code: {app: shop, version: 1}, steps: [{name: a, run: "true"}]}`, "not both"},
		{`{name: order, code: {app: shop, version: 1}, defaults: {retries: 2}}`, "no defaults"},
		{`{name: order}`, "step"},
	} {
		_, err := Parse([]byte(c.yaml))
		if c.err == "" && err != nil || c.err != "" && (err == nil || !strings.Contains(err.Error(), c.err)) {
			t.Errorf("%s: %v, want %q", c.yaml, err, c.err)
		}
	}
}

// Unlike the inputs of steps, these reach the function as they are.
func TestCodeInputKeepsItsTypes(t *testing.T) {
	def, err := Parse([]byte(`{name: order, code: {app: shop, version: 1}, inputs: {id: {required: true}, parcels: {}}}`))
	if err != nil {
		t.Fatal(err)
	}
	for in, want := range map[string]string{
		`{"id": 7, "parcels": [{"kg": 1.50}]}`: `{"id":7,"parcels":[{"kg":1.50}]}`,
		`{"id": null}`:                         `{"id":null}`,
	} {
		got, err := def.PrepareCodeInput([]byte(in))
		if err != nil || string(got) != want {
			t.Errorf("%s became %s, %v; want %s", in, got, err, want)
		}
	}
	if _, err := def.PrepareCodeInput([]byte(`{}`)); err == nil {
		t.Error("the required input may be missing")
	}
	if _, err := def.PrepareCodeInput([]byte(`{"id": 1, "di": 2}`)); err == nil {
		t.Error("an unknown input is accepted")
	}
}

func TestReconcileCode(t *testing.T) {
	step := func(kind, status string, adjust ...func(*CodeStepState)) CodeStepState {
		s := CodeStepState{Kind: kind, Status: status}
		for _, f := range adjust {
			f(&s)
		}
		return s
	}
	outcome := func(o string) func(*CodeStepState) { return func(s *CodeStepState) { s.Outcome = o } }
	undo := func(s *CodeStepState) { s.ToUndo = true }
	stopping := func(s *CodeStepState) { s.Stopping = true }
	settled := func(n int, s CodeStepState) CodeStepState { s.Number, s.Status = n, s.Outcome; return s }

	approved := step(CodeApproval, "RUNNING", outcome("COMPLETED"))
	for _, c := range []struct {
		name string
		run  CodeRunState
		want CodePlan
	}{
		{"new", CodeRunState{Status: "RUNNING"}, CodePlan{StartTurn: true}},
		{"queued", CodeRunState{Status: "RUNNING", Turn: "QUEUED"}, CodePlan{}},
		{"held", CodeRunState{Status: "RUNNING", Turn: "STARTED", TurnHeld: true}, CodePlan{}},
		{"waits", CodeRunState{Status: "RUNNING", Turn: "COMPLETED", Waiting: []int{0}, Steps: []CodeStepState{step(CodeSleep, "RUNNING")}}, CodePlan{}},
		{"waits for two of which one is there",
			CodeRunState{Status: "RUNNING", Turn: "COMPLETED", Waiting: []int{0, 1}, Steps: []CodeStepState{step(CodeTask, "COMPLETED"), step(CodeTask, "RUNNING")}},
			CodePlan{}},
		{"has what it waited for",
			CodeRunState{Status: "RUNNING", Turn: "COMPLETED", Waiting: []int{0}, Steps: []CodeStepState{approved}},
			CodePlan{Settle: []CodeStepState{settled(0, approved)}, StartTurn: true}},
		{"a step ends that nobody waits for",
			CodeRunState{Status: "RUNNING", Turn: "COMPLETED", Waiting: []int{1}, Steps: []CodeStepState{approved, step(CodeSleep, "RUNNING")}},
			CodePlan{Settle: []CodeStepState{settled(0, approved)}}},
		{"a step ends while a process is at it",
			CodeRunState{Status: "RUNNING", Turn: "STARTED", TurnHeld: true, Steps: []CodeStepState{approved}},
			CodePlan{Settle: []CodeStepState{settled(0, approved)}}},
		{"handed back", CodeRunState{Status: "RUNNING", Turn: "COMPLETED"}, CodePlan{StartTurn: true}},
		{"lost", CodeRunState{Status: "RUNNING", Turn: "FAILED"}, CodePlan{StartTurn: true, Delay: time.Second}},
		{"lost again", CodeRunState{Status: "RUNNING", Turn: "FAILED", Crashes: 3}, CodePlan{StartTurn: true, Delay: 8 * time.Second}},
		{"lost often", CodeRunState{Status: "RUNNING", Turn: "FAILED", Crashes: 8}, CodePlan{StartTurn: true, Delay: time.Minute}},
		{"lost too often", CodeRunState{Status: "RUNNING", Turn: "FAILED", Crashes: 9},
			CodePlan{SetStatus: "FAILED", Error: "given up: 10 processes in a row were lost while they had this run, without getting a step done"}},

		{"cancelled before it began", CodeRunState{Status: "RUNNING", CancelRequested: true, Turn: "QUEUED"},
			CodePlan{DropTurn: true, SetStatus: "CANCELLED", Error: "cancelled"}},
		{"cancelled while a process is at it", CodeRunState{Status: "RUNNING", CancelRequested: true, Turn: "STARTED", TurnHeld: true},
			CodePlan{SetStatus: "COMPENSATING", Error: "cancelled"}},
		{"cancelled while it waits",
			CodeRunState{Status: "RUNNING", CancelRequested: true, Turn: "COMPLETED", Waiting: []int{1},
				Steps: []CodeStepState{step(CodeRun, "COMPLETED", undo), step(CodeTask, "RUNNING")}},
			CodePlan{Stop: []int{1}, SetStatus: "COMPENSATING", Error: "cancelled"}},
		{"cancelled, its task is stopping",
			CodeRunState{Status: "COMPENSATING", Error: "cancelled", CancelRequested: true, Turn: "COMPLETED",
				Steps: []CodeStepState{step(CodeRun, "COMPLETED", undo), step(CodeTask, "RUNNING", stopping)}},
			CodePlan{}},
		{"cancelled, with work to undo",
			CodeRunState{Status: "COMPENSATING", Error: "cancelled", CancelRequested: true, Turn: "COMPLETED",
				Steps: []CodeStepState{step(CodeRun, "COMPLETED", undo), step(CodeTask, "CANCELLED")}},
			CodePlan{StartTurn: true}},
		{"failed, with nothing to undo",
			CodeRunState{Status: "COMPENSATING", Error: "ValueError", Turn: "COMPLETED", Steps: []CodeStepState{step(CodeRun, "COMPLETED")}},
			CodePlan{SetStatus: "FAILED", Error: "ValueError"}},
		{"failed, all is undone",
			CodeRunState{Status: "COMPENSATING", Error: "ValueError", Turn: "FAILED",
				Steps: []CodeStepState{step(CodeRun, "COMPENSATED", undo), step(CodeRun, "COMPENSATION_FAILED", undo)}},
			CodePlan{SetStatus: "FAILED", Error: "ValueError"}},
		{"lost while undoing",
			CodeRunState{Status: "COMPENSATING", Error: "ValueError", Turn: "FAILED", Crashes: 1, Steps: []CodeStepState{step(CodeRun, "COMPENSATING", undo)}},
			CodePlan{StartTurn: true, Delay: 2 * time.Second}},
		{"over", CodeRunState{Status: "FAILED", Turn: "FAILED"}, CodePlan{}},
	} {
		for i := range c.run.Steps {
			c.run.Steps[i].Number = i
		}
		if got := ReconcileCode(c.run); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s:\n got  %+v\n want %+v", c.name, got, c.want)
		}
	}
}

func TestPlanCodeFork(t *testing.T) {
	journal := func(statuses string) (steps []CodeStepState) {
		names := map[rune]string{'c': "COMPLETED", 'f': "FAILED", 'r': "RUNNING", 'u': "COMPENSATED", 'x': "CANCELLED"}
		for i, r := range statuses {
			steps = append(steps, CodeStepState{Number: i, Status: names[r]})
		}
		return steps
	}
	for _, c := range []struct {
		steps      string
		from, want int
	}{
		{"cccf", 3, 3},
		{"cccf", 0, 0},
		{"cfcx", 3, 3}, // it saw step 1 fail and went on
		{"cucx", 3, 1}, // step 2 was built on what was undone
		{"crcx", 2, 1},
		{"ccc", 9, 3},
	} {
		if got := PlanCodeFork(journal(c.steps), c.from); got != c.want {
			t.Errorf("fork %s at %d keeps %d steps, want %d", c.steps, c.from, got, c.want)
		}
	}
	gap := journal("ccc")
	gap[2].Number = 3
	if got := PlanCodeFork(gap, 3); got != 2 {
		t.Errorf("a journal with a gap keeps %d steps, want 2", got)
	}
}

func TestCodeStepNames(t *testing.T) {
	for name, ok := range map[string]bool{"pack": true, "pack-2": true, "_private": true, "Shop.pack": true, "": false, "a b": false, "a/b": false,
		"-x": false, strings.Repeat("x", 101): false} {
		if ValidCodeStep(name) != ok {
			t.Error(fmt.Sprintf("%q valid:", name), !ok)
		}
	}
}
