package coordinator

import (
	"context"
	"strings"
	"testing"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

func itemsOf(t *testing.T, s *Server, step *db.StepState) []string {
	t.Helper()
	items, err := s.db.GetStepItems(context.Background(), step.ID, true)
	check(t, err)
	out := make([]string, len(items))
	for i, it := range items {
		if out[i] = string(it.Value) + " " + it.Status; it.Error != "" {
			out[i] += ": " + it.Error
		}
	}
	return out
}

// An item whose task can't be built or stored fails alone, as if it had run.
func TestItemThatCannotStartFailsAlone(t *testing.T) {
	s := newLeader(t)
	execSQL(t, s, `ALTER TABLE tasks ADD CHECK (env->>'ITEM_NAME' <> 'refused')`)
	run := startRun(t, s, `
name: items
steps:
  - name: a
    for_each: [{name: ok}, {name: refused}, {}, {name: fine}, {name: waits}]
    max_failures: 2
    max_parallel: 2
    env: {WHO: "${{ item.name }}"}
    run: "true"
`)
	step := stepsOf(t, s, run)["a"]
	got := itemsOf(t, s, step)
	for i, want := range []string{`{"name": "ok"} RUNNING`, `{"name": "refused"} FAILED: `, `{} FAILED: env WHO: item 2 has no "name"`, `{"name": "fine"} RUNNING`, `{"name": "waits"} PENDING`} {
		if !strings.HasPrefix(got[i], want) {
			t.Errorf("item %d is %s, want %s", i, got[i], want)
		}
	}
	if step.Status != workflow.StepRunning {
		t.Errorf("step is %s (%s), want RUNNING", step.Status, step.TaskError)
	}
}

func TestFanOutThatCannotStartFailsItsRun(t *testing.T) {
	for name, tc := range map[string]struct{ step, reason string }{
		"no list":   {`{name: a, for_each: "${{ inputs.list }}", run: "true"}`, "step a: for_each needs a JSON list"},
		"no item":   {`{name: a, for_each: [x], env: {W: "${{ item.name }}"}, run: "true"}`, `step a failed: item 0: env W: item 0 has no "name"`},
		"all items": {`{name: a, for_each: [` + strings.Repeat("x,", 500) + `x], max_failures: 1000, max_parallel: 1, env: {W: "${{ item.name }}"}, run: "true"}`, ""},
	} {
		t.Run(name, func(t *testing.T) {
			s := newLeader(t)
			run := startRun(t, s, "name: broken\ninputs: {list: {default: nope}}\nsteps:\n  - {name: before, for_each: [], run: x}\n  - "+tc.step+"\n")
			wf, err := s.db.GetWorkflow(context.Background(), run)
			check(t, err)
			want := db.WorkflowFailed
			if tc.reason == "" {
				want = db.WorkflowCompleted // every failure is tolerated
			}
			if wf.Status != want || !strings.HasPrefix(wf.ErrorMessage, tc.reason) {
				t.Errorf("run is %s (%s), want %s (%s)", wf.Status, wf.ErrorMessage, want, tc.reason)
			}
		})
	}
}
