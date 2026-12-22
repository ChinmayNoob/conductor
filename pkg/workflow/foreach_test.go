package workflow

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func fanOutDef(t *testing.T, step string) *Definition {
	t.Helper()
	d, err := Parse([]byte("name: x\ninputs: {files: {}}\nsteps:\n  - {name: find, run: ls}\n  - " + step + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestForEachValidation(t *testing.T) {
	for step, want := range map[string]string{
		`{name: s, run: x, for_each: "${{ inputs.files }}"}`:                                                "",
		`{name: s, run: x, for_each: [a, {b: "${{ inputs.files }}"}], env: {F: "${{ item.b }}"}}`:           "",
		`{name: s, run: x, for_each: [a], max_parallel: 5, max_failures: 2, env: {N: "${{ item_index }}"}}`: "",
		`{name: s, run: x, for_each: [a], compensate: {run: y, env: {F: "${{ item }}"}}}`:                   "",
		`{name: s, run: x, for_each: "a,b"}`:                                                                "for_each must be a list, or an expression",
		`{name: s, run: x, for_each: {a: b}}`:                                                               "for_each must be a list",
		`{name: s, run: x, for_each: "${{ steps.find.outputs.files }}"}`:                                    "must be a dependency",
		`{name: s, run: x, for_each: ["${{ item }}"]}`:                                                      "only a step with for_each has an item",
		`{name: s, run: x, env: {F: "${{ item }}"}}`:                                                        "only a step with for_each has an item",
		`{name: s, run: x, for_each: [a], env: {F: "${{ item. }}"}}`:                                        "a field name is missing",
		`{name: s, run: x, max_parallel: 3}`:                                                                "max_parallel and max_failures need for_each",
		`{name: s, run: x, for_each: [a], max_parallel: 5000}`:                                              "max_parallel must be between",
		`{name: s, run: x, for_each: [a], max_failures: -1}`:                                                "max_failures must not be negative",
		`{name: s, type: approval, for_each: [a]}`:                                                          "approval steps cannot have for_each",
		`{name: s, run: x, for_each: [` + strings.Repeat("a,", MaxItems) + `a]}`:                            "at most 1000",
	} {
		_, err := Parse([]byte("name: x\ninputs: {files: {}}\nsteps:\n  - {name: find, run: ls}\n  - " + step + "\n"))
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%.80s: got %v, want %q", step, err, want)
		}
	}
}

func TestItemsOfAStep(t *testing.T) {
	list := fanOutDef(t, `{name: s, run: x, for_each: "${{ inputs.files }}"}`)
	for in, want := range map[string]string{
		`["a", {"b": 12345678901234567890}]`: `["a" {"b": 12345678901234567890}]`,
		`[]`:                                 `[]`,
		`null`:                               "error: for_each needs a JSON list",
		`a b`:                                "error: for_each needs a JSON list",
		`{"a": 1}`:                           "error: for_each needs a JSON list",
		`[` + strings.Repeat("1,", MaxItems) + `1]`: "error: for_each has 1001 items; at most 1000",
	} {
		items, err := list.Items("s", Context{Inputs: map[string]string{"files": in}})
		got := fmt.Sprintf("%s", items)
		if err != nil {
			got = "error: " + err.Error()
		}
		if !strings.HasPrefix(got, want) {
			t.Errorf("%.40s: got %.100s, want %s", in, got, want)
		}
	}

	literal := fanOutDef(t, `{name: s, run: x, for_each: ["${{ inputs.files }}", {n: 2}, 3]}`)
	items, err := literal.Items("s", Context{Inputs: map[string]string{"files": "[x]"}})
	if err != nil || fmt.Sprintf("%s", items) != `["[x]" {"n":2} 3]` {
		t.Fatalf("items %s, %v", items, err)
	}
}

func TestItemReachesItsTask(t *testing.T) {
	d := fanOutDef(t, `{name: s, run: x, for_each: "${{ inputs.files }}",
    env: {ALL: "${{ item }}", DEEP: "${{ item.owner.names.1 }}", AT: "${{ item_index }}"},
    compensate: {run: y, env: {MINE: "${{ steps.s.outputs.id }}", WHO: "${{ item.owner.id }}"}}}`)
	item := Item{Index: 4, Value: json.RawMessage(`{"url": "http://a?b&c", "owner": {"id": 12345678901234567890, "names": ["x", "y"]}, "index": "mine"}`)}
	spec, err := d.ItemTask("s", Context{}, item)
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{
		"DEEP": "y", "AT": "4", "ITEM_INDEX": "4", "ITEM_URL": "http://a?b&c",
		"ITEM_OWNER": `{"id":12345678901234567890,"names":["x","y"]}`,
		"ITEM":       `{"index":"mine","owner":{"id":12345678901234567890,"names":["x","y"]},"url":"http://a?b&c"}`,
	} {
		if spec.Env[k] != want {
			t.Errorf("%s = %q, want %q", k, spec.Env[k], want)
		}
	}
	if spec.Env["ALL"] != spec.Env["ITEM"] {
		t.Errorf("${{ item }} = %s", spec.Env["ALL"])
	}
	shared := map[string]map[string]string{"s": {"id": "[1,2]"}}
	undo, err := d.ItemCompensationTask("s", Context{Outputs: shared}, item, map[string]string{"id": "7"})
	if err != nil {
		t.Fatal(err)
	}
	if undo.Env["MINE"] != "7" || undo.Env["OUTPUT_ID"] != "7" || undo.Env["WHO"] != "12345678901234567890" || shared["s"]["id"] != "[1,2]" {
		t.Errorf("compensation env %v, shared outputs %v", undo.Env, shared)
	}
	if _, err := d.ItemTask("s", Context{}, Item{Value: json.RawMessage(`"plain"`)}); err == nil || !strings.Contains(err.Error(), `item 0 has no "owner"`) {
		t.Errorf("a missing field gave %v", err)
	}
}

func TestCollectOutputs(t *testing.T) {
	out, err := CollectOutputs([]ItemResult{
		{Status: StepCompleted, Outputs: map[string]string{"text": "<a>", "data": `{"n": 1}`}},
		{Status: StepFailed, Error: "boom"},
		{Status: StepCompleted, Outputs: map[string]string{"text": "3", "data": "{broken"}},
	})
	want := map[string]string{"text": `["<a>",null,"3"]`, "data": `[{"n":1},null,"{broken"]`, "item_count": "3", "failed_items": "[1]"}
	if err != nil || !reflect.DeepEqual(out, want) {
		t.Errorf("got %v, %v; want %v", out, err, want)
	}

	out, err = CollectOutputs(nil)
	if err != nil || out["item_count"] != "0" || out["failed_items"] != "[]" {
		t.Errorf("no items: %v, %v", out, err)
	}
	// Whatever the items would have output is an empty list.
	c := Context{Outputs: map[string]map[string]string{"s": out}}
	if v, err := c.Resolve("${{ steps.s.outputs.text }}"); v != "[]" || err != nil {
		t.Errorf("an output of no items is %q, %v", v, err)
	}

	big := strings.Repeat("x", maxFanOutBytes/2+1)
	if _, err := CollectOutputs([]ItemResult{
		{Status: StepCompleted, Outputs: map[string]string{"t": big}}, {Status: StepCompleted, Outputs: map[string]string{"t": big}},
	}); err == nil {
		t.Error("too much output should be refused")
	}
}

func TestFailedItems(t *testing.T) {
	one := []ItemResult{{Status: StepCompleted}, {Status: StepFailed, Error: "exit 1"}}
	if got := FailedItems(one); got != "item 1: exit 1" {
		t.Error(got)
	}
	if got := FailedItems(append(one, ItemResult{Status: StepCancelled}, ItemResult{Status: StepPending})); got != "2 of 4 items failed; item 1: exit 1" {
		t.Error(got)
	}
}

// itemSim runs a step's items against scripted outcomes, one round at a time.
type itemSim struct {
	step    string
	items   []ItemState
	result  map[int]string // default COMPLETED; "hang" never ends unless cancelled; "late" completes once cancelled
	comp    map[int]string
	par     int
	max     int
	undo    bool
	busiest int
	undone  []int
}

func (s *itemSim) round() ItemsPlan {
	p := PlanItems(s.step, s.items, s.par, s.max, s.undo)
	for i, st := range p.Set {
		s.items[i].Status = st
	}
	for _, i := range p.Start {
		s.items[i] = ItemState{Status: StepRunning, TaskStatus: "STARTED"}
	}
	for _, i := range p.Cancel {
		s.items[i].Cancelling = true
	}
	for _, i := range p.Compensate {
		s.items[i].Status, s.items[i].CompensationStatus = StepCompensating, "STARTED"
		s.undone = append(s.undone, i)
	}
	busy := 0
	for i := range s.items {
		it := &s.items[i]
		if it.Status != StepRunning && it.Status != StepCompensating {
			continue
		}
		busy++
		if it.Status == StepCompensating {
			it.CompensationStatus = cmpOr(s.comp[i], taskCompleted)
			continue
		}
		switch r := cmpOr(s.result[i], taskCompleted); {
		case r == "hang" && it.Cancelling:
			it.TaskStatus = taskCancelled
		case r == "late" && it.Cancelling:
			it.TaskStatus = taskCompleted
		case r != "hang" && r != "late":
			it.TaskStatus = r
		}
	}
	s.busiest = max(s.busiest, busy)
	return p
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// run goes on until the step has an outcome.
func (s *itemSim) run(t *testing.T) string {
	t.Helper()
	for range 100 {
		if p := s.round(); p.Outcome != "" {
			if s.step == StepRunning && p.Unsettled != (p.Outcome == taskFailed) {
				t.Fatalf("outcome %s, unsettled %v: only a failed step can have more to do", p.Outcome, p.Unsettled)
			}
			return p.Outcome
		}
	}
	t.Fatalf("no outcome: %+v", s.items)
	return ""
}

// settle goes on until a step that ended has nothing left to stop or undo.
func (s *itemSim) settle(t *testing.T, status string) {
	t.Helper()
	s.step = status
	for range 100 {
		if p := s.round(); !p.Unsettled && p.Empty() {
			return
		}
	}
	t.Fatalf("never settled: %+v", s.items)
}

func (s *itemSim) statuses() string {
	var out []string
	for _, it := range s.items {
		out = append(out, it.Status)
	}
	return strings.Join(out, " ")
}

func newItemSim(n int, result map[int]string) *itemSim {
	s := &itemSim{step: StepRunning, items: make([]ItemState, n), result: result, comp: map[int]string{}, par: 3, undo: true}
	for i := range s.items {
		s.items[i].Status = StepPending
	}
	return s
}

func TestItemsRunAFewAtATime(t *testing.T) {
	s := newItemSim(10, nil)
	if got := s.run(t); got != taskCompleted || s.busiest != 3 {
		t.Fatalf("outcome %s with at most %d at once, want COMPLETED with 3", got, s.busiest)
	}
	if got := newItemSim(0, nil).run(t); got != taskCompleted {
		t.Fatalf("a step without items is %s, want COMPLETED", got)
	}
}

func TestOneFailedItemStopsAndUndoesTheOthers(t *testing.T) {
	// Items 0 and 1 finish in the first round, where 2 fails. By then 3 to 5
	// have not started.
	s := newItemSim(6, map[int]string{2: taskFailed})
	if got := s.run(t); got != taskFailed {
		t.Fatalf("outcome %s, want FAILED", got)
	}
	s.settle(t, StepFailed)
	if got, want := s.statuses(), "COMPENSATED COMPENSATED FAILED SKIPPED SKIPPED SKIPPED"; got != want {
		t.Errorf("items %s, want %s", got, want)
	}
	if !slices.Equal(s.undone, []int{1, 0}) {
		t.Errorf("undone in order %v, want last in, first out", s.undone)
	}
}

func TestItemsThatRunAreStoppedBeforeAnythingIsUndone(t *testing.T) {
	s := newItemSim(5, map[int]string{0: "hang", 1: "late", 3: taskFailed})
	s.par = 4
	if got := s.run(t); got != taskFailed {
		t.Fatalf("outcome %s, want FAILED", got)
	}
	s.step = StepFailed
	p := s.round()
	if !slices.Equal(p.Cancel, []int{0, 1}) || len(p.Compensate) > 0 || !p.Unsettled {
		t.Fatalf("plan %+v, want only 0 and 1 cancelled", p)
	}
	s.settle(t, StepFailed)
	if got, want := s.statuses(), "CANCELLED COMPENSATED COMPENSATED FAILED SKIPPED"; got != want {
		t.Errorf("items %s, want %s", got, want)
	}
}

func TestSomeFailuresAreTolerated(t *testing.T) {
	s := newItemSim(8, map[int]string{1: taskFailed, 5: taskFailed})
	s.max = 2
	if got := s.run(t); got != taskCompleted {
		t.Fatalf("outcome %s with 2 failures of at most 2, want COMPLETED", got)
	}
	// Undone later, because of another step: only what was done.
	s.step = StepCompensating
	s.comp[7] = taskFailed
	if got := s.run(t); got != taskFailed || len(s.undone) != 6 {
		t.Fatalf("compensation %s after undoing %v, want FAILED after all 6", got, s.undone)
	}
	if s.items[7].Status != StepCompensationFailed || s.items[0].Status != StepCompensated || s.items[1].Status != StepFailed {
		t.Errorf("items %s", s.statuses())
	}

	s = newItemSim(8, map[int]string{1: taskFailed, 3: taskFailed, 5: taskFailed})
	s.max = 2
	if got := s.run(t); got != taskFailed {
		t.Fatalf("outcome %s with 3 failures of at most 2, want FAILED", got)
	}
}

func TestWithoutCompensationNothingIsUndone(t *testing.T) {
	s := newItemSim(4, map[int]string{2: taskFailed})
	s.undo = false
	s.run(t)
	s.settle(t, StepCancelled)
	if got, want := s.statuses(), "COMPLETED COMPLETED FAILED SKIPPED"; got != want {
		t.Errorf("items %s, want %s", got, want)
	}
}

// A step that failed halfway holds back the undoing of what it depends on,
// and the end of the run.
func TestUnsettledStepIsWaitedFor(t *testing.T) {
	d := fanOutDef(t, `{name: s, run: x, for_each: [a], depends_on: [find]}`)
	d.Steps[0].Compensate = &Compensation{Action{Run: "undo"}}
	state := RunState{Status: StatusCompensating, Steps: map[string]StepState{
		"find": {Status: StepCompleted}, "s": {Status: StepFailed, Unsettled: true},
	}}
	if p := Reconcile(d, state); !p.Empty() {
		t.Fatalf("plan %+v while items are being undone, want nothing", p)
	}
	state.Steps["s"] = StepState{Status: StepFailed}
	if p := Reconcile(d, state); !slices.Equal(p.Compensate, []string{"find"}) {
		t.Fatalf("plan %+v, want find compensated", p)
	}
	state.Steps["find"], state.Steps["s"] = StepState{Status: StepCompensated}, StepState{Status: StepFailed, Unsettled: true}
	if p := Reconcile(d, state); p.SetStatus != "" {
		t.Fatalf("the run ended %s with items still to undo", p.SetStatus)
	}
}
