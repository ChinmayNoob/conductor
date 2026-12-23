package api_test

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/test/stack"
	"github.com/google/uuid"
)

// obey does what a command, or the variable DO, says: "fail" fails, "flaky" does so once, and
// everything else completes and says so in its output "did".
func obey(_ context.Context, task *grpcapi.TaskRequest) (string, map[string]string, error) {
	do := cmp.Or(task.Env["DO"], task.Data)
	if do == "fail" || do == "flaky" && task.Attempt == 1 {
		return "", nil, errors.New("exit status 1")
	}
	return "", map[string]string{"did": do}, nil
}

type fixture struct {
	*client.Client
	t     *testing.T
	ctx   context.Context
	stack *stack.Stack
}

func start(t *testing.T) *fixture {
	t.Helper()
	t.Parallel()
	s := stack.Start(t, obey)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	t.Cleanup(cancel)
	return &fixture{Client: client.New(s.URL, s.Key), t: t, ctx: ctx, stack: s}
}

// run plays a definition to its end.
func (f *fixture) run(definition string, input any) *client.Workflow {
	f.t.Helper()
	d, err := f.ApplyDefinition(f.ctx, []byte(definition))
	f.must(err)
	wf, err := f.StartWorkflow(f.ctx, client.WorkflowRequest{Workflow: d.Name, Input: input})
	f.must(err)
	return f.finish(wf.ID)
}

func (f *fixture) finish(id string) *client.Workflow {
	f.t.Helper()
	wf, err := f.WaitForWorkflow(f.ctx, id)
	f.must(err)
	return wf
}

func (f *fixture) must(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

// refused checks that the API said no, and why.
func (f *fixture) refused(err error, code int, why string) {
	f.t.Helper()
	var api *client.APIError
	if !errors.As(err, &api) || api.StatusCode != code || !strings.Contains(api.Message, why) {
		f.t.Errorf("got %v, want HTTP %d about %q", err, code, why)
	}
}

const order = `
name: order
inputs: {to: {default: home}}
defaults: {retries: 1, retry_delay: 1}
steps:
  - {name: charge, run: flaky, compensate: refund}
  - {name: pack, run: pack}
  - {name: ship, run: fail, depends_on: [charge, pack], env: {TO: "${{ inputs.to }}"}}
  - {name: thank, run: thank, depends_on: [ship]}
`

func TestHistoryIsReadInPages(t *testing.T) {
	f := start(t)
	wf := f.run(order, nil)
	if wf.Status != "FAILED" {
		t.Fatalf("the run is %s", wf.Status)
	}
	whole, err := f.WorkflowHistory(f.ctx, wf.ID)
	f.must(err)
	if whole.Recording != "full" || whole.Total != len(whole.Entries) {
		t.Errorf("%s history of %d, got %d entries", whole.Recording, whole.Total, len(whole.Entries))
	}

	var paged []client.HistoryEntry
	for after := int64(0); ; {
		page, err := f.WorkflowHistoryAfter(f.ctx, wf.ID, after, 5)
		f.must(err)
		if page.Total != whole.Total {
			t.Errorf("a page says there are %d", page.Total)
		}
		if len(page.Entries) == 0 {
			break
		}
		paged = append(paged, page.Entries...)
		after = page.Entries[len(page.Entries)-1].Seq
	}
	same := func(a, b client.HistoryEntry) bool { return a.Seq == b.Seq && a.Text == b.Text }
	if !slices.EqualFunc(paged, whole.Entries, same) {
		t.Errorf("in pages:\n%v\nat once:\n%v", paged, whole.Entries)
	}

	retry := find(t, whole, "task.retrying", "charge")
	if retry.Attempt != 1 || retry.Error != "exit status 1" || retry.TaskID == "" {
		t.Errorf("the retry says %+v", retry)
	}
	undone := find(t, whole, "task.completed", "charge", func(e client.HistoryEntry) bool { return e.Undo })
	if undone.Seq < find(t, whole, "step.failed", "ship").Seq {
		t.Error("charge was undone before ship failed")
	}
	if last := whole.Entries[len(whole.Entries)-1]; last.Event != "run.failed" {
		t.Errorf("the last entry is %+v", last)
	}
}

func find(t *testing.T, h *client.History, event, step string, also ...func(client.HistoryEntry) bool) client.HistoryEntry {
	t.Helper()
	for _, e := range h.Entries {
		if e.Event == event && e.Step == step && !slices.ContainsFunc(also, func(ok func(client.HistoryEntry) bool) bool { return !ok(e) }) {
			return e
		}
	}
	t.Fatalf("no %s of %s", event, step)
	return client.HistoryEntry{}
}

func TestRunAsItWas(t *testing.T) {
	f := start(t)
	wf := f.run(order, map[string]string{"to": "work"})
	h, err := f.WorkflowHistory(f.ctx, wf.ID)
	f.must(err)
	at := func(e client.HistoryEntry) *client.Workflow {
		t.Helper()
		past, err := f.GetWorkflowAt(f.ctx, wf.ID, e.Seq)
		f.must(err)
		if past.AsOf == nil || past.AsOf.Seq != e.Seq || past.AsOf.At.Before(e.At) || string(past.Input) != string(wf.Input) || len(past.Steps) != 4 {
			t.Errorf("as of #%d: %+v", e.Seq, past)
		}
		return past
	}

	first := at(h.Entries[0])
	for _, s := range first.Steps {
		if s.Status != "PENDING" || s.TaskID != "" || s.Outputs != nil {
			t.Errorf("at the start %s is %+v", s.Name, s)
		}
	}

	charge := at(find(t, h, "task.retrying", "charge")).Step("charge")
	if charge.Status != "RUNNING" || len(charge.Attempts) != 1 || charge.Attempts[0].Error != "exit status 1" || charge.Outputs != nil {
		t.Errorf("after its first attempt charge is %+v", charge)
	}
	done := at(find(t, h, "step.completed", "charge")).Step("charge")
	if done.Status != "COMPLETED" || done.Outputs["did"] != "flaky" || len(done.Attempts) != 2 || done.EndedAt == nil {
		t.Errorf("completed, charge is %+v", done)
	}
	undoing := at(find(t, h, "step.compensating", "charge"))
	if undoing.Status != "COMPENSATING" || undoing.Step("charge").Status != "COMPENSATING" || undoing.Step("ship").Error != "exit status 1" {
		t.Errorf("while it is undone the run is %+v", undoing)
	}

	last := at(h.Entries[len(h.Entries)-1])
	if last.Status != wf.Status || last.ErrorMessage != wf.ErrorMessage {
		t.Errorf("at the end it was %s (%s), but it is %s (%s)", last.Status, last.ErrorMessage, wf.Status, wf.ErrorMessage)
	}
	for _, s := range last.Steps {
		if now := wf.Step(s.Name); s.Status != now.Status || s.TaskID != now.TaskID || s.Error != now.Error || s.CompensationTaskID != now.CompensationTaskID {
			t.Errorf("at the end %s was %+v, but it is %+v", s.Name, s, now)
		}
	}
}

func TestItemsAsTheyWere(t *testing.T) {
	f := start(t)
	wf := f.run(`
name: list
defaults: {retries: 0}
steps:
  - {name: each, run: $DO, env: {DO: "${{ item }}"}, for_each: [ok, fail, fine], max_parallel: 1, max_failures: 1, compensate: undo}
  - {name: last, run: fail, depends_on: [each]}
`, nil)
	h, err := f.WorkflowHistory(f.ctx, wf.ID)
	f.must(err)
	statuses := func(seq int64) string {
		t.Helper()
		items, err := f.StepItemsAt(f.ctx, wf.ID, "each", seq)
		f.must(err)
		var out []string
		for _, it := range items {
			out = append(out, it.Status+" "+it.Outputs["did"]+it.Error)
		}
		return strings.Join(out, ", ")
	}
	if got := statuses(h.Entries[0].Seq); got != "" {
		t.Errorf("at the start: %s", got)
	}
	failed := find(t, h, "item.failed", "each").Seq
	if got := statuses(failed); got != "COMPLETED ok, FAILED exit status 1, PENDING " && got != "COMPLETED ok, FAILED exit status 1, RUNNING " {
		t.Errorf("when one had failed: %s", got)
	}
	if got := statuses(h.Entries[len(h.Entries)-1].Seq); got != "COMPENSATED ok, FAILED exit status 1, COMPENSATED fine" {
		t.Errorf("in the end: %s", got)
	}
	_, err = f.StepItemsAt(f.ctx, wf.ID, "each", 999999)
	f.refused(err, http.StatusNotFound, "no entry")
}

func TestHistoryRefusals(t *testing.T) {
	f := start(t)
	wf := f.run("name: one\nsteps: [{name: only, run: fine}]", nil)
	h, err := f.WorkflowHistory(f.ctx, wf.ID)
	f.must(err)
	nobody := uuid.NewString()

	_, err = f.WorkflowHistory(f.ctx, nobody)
	f.refused(err, http.StatusNotFound, "workflow not found")
	_, err = f.GetWorkflowAt(f.ctx, nobody, 1)
	f.refused(err, http.StatusNotFound, "workflow not found")
	_, err = f.GetWorkflowAt(f.ctx, wf.ID, h.Entries[len(h.Entries)-1].Seq+1)
	f.refused(err, http.StatusNotFound, "no entry with this seq")
	_, err = f.WorkflowHistoryAfter(f.ctx, wf.ID, -1, 0)
	f.refused(err, http.StatusBadRequest, "after must be")

	_, err = f.CreateNamespace(f.ctx, client.Namespace{Name: "other"})
	f.must(err)
	other := f.WithNamespace("other")
	_, err = other.WorkflowHistory(f.ctx, wf.ID)
	f.refused(err, http.StatusNotFound, "workflow not found")
	_, err = other.GetWorkflowAt(f.ctx, wf.ID, h.Entries[0].Seq)
	f.refused(err, http.StatusNotFound, "workflow not found")
	_, err = other.ForkWorkflow(f.ctx, wf.ID, client.ForkRequest{FromStep: "only"})
	f.refused(err, http.StatusNotFound, "not found")

	// A run from before Conductor recorded history has none, and says so.
	_, err = f.stack.SQL.ExecContext(f.ctx, "DELETE FROM workflow_history")
	f.must(err)
	h, err = f.WorkflowHistory(f.ctx, wf.ID)
	f.must(err)
	if h.Recording != "none" || h.Total != 0 || len(h.Entries) != 0 {
		t.Errorf("a run without history has %+v", h)
	}
	_, err = f.GetWorkflowAt(f.ctx, wf.ID, 1)
	f.refused(err, http.StatusNotFound, "before Conductor began to record")
	wf, err = f.GetWorkflow(f.ctx, wf.ID)
	f.must(err)
	if wf.Status != "COMPLETED" {
		t.Errorf("it is %s", wf.Status)
	}
}

func TestForkOverTheAPI(t *testing.T) {
	f := start(t)
	first := f.run(order, nil)
	fixed, err := f.ApplyDefinition(f.ctx, []byte(strings.Replace(order, "run: fail", "run: ship", 1)))
	f.must(err)

	req := client.ForkRequest{FromStep: "ship", Version: fixed.Version, Input: map[string]string{"to": "work"}, IdempotencyKey: "once"}
	second, err := f.ForkWorkflow(f.ctx, first.ID, req)
	f.must(err)
	again, err := f.ForkWorkflow(f.ctx, first.ID, req)
	f.must(err)
	if !second.Created || again.Created || again.ID != second.ID {
		t.Errorf("two forks with one key: %s (created %v) and %s (created %v)", second.ID, second.Created, again.ID, again.Created)
	}
	done := f.finish(second.ID)
	if done.Status != "COMPLETED" || string(done.Input) == string(first.Input) {
		t.Errorf("the fork is %s with input %s", done.Status, done.Input)
	}
	if s := done.Step("pack"); s.InheritedFrom != first.ID || s.TaskID != "" || s.Outputs["did"] != "pack" {
		t.Errorf("pack is %+v, want the first run's", s)
	}
	if s := done.Step("charge"); s.InheritedFrom != "" || s.TaskID == "" {
		t.Errorf("charge is %+v, want it done again: it was refunded", s)
	}

	// Each knows of the other.
	if o := done.ForkedFrom; o == nil || o.ID != first.ID || o.Step != "ship" || o.Deleted {
		t.Errorf("the fork is from %+v", o)
	}
	first, err = f.GetWorkflow(f.ctx, first.ID)
	f.must(err)
	if len(first.Forks) != 1 || first.Forks[0].ID != second.ID || first.Forks[0].Step != "ship" || first.Forks[0].Status != "COMPLETED" {
		t.Errorf("the original's forks are %+v", first.Forks)
	}

	// The history of the fork starts with what it took over.
	h, err := f.WorkflowHistory(f.ctx, second.ID)
	f.must(err)
	kept := find(t, h, "step.inherited", "pack")
	past, err := f.GetWorkflowAt(f.ctx, second.ID, kept.Seq)
	f.must(err)
	if s := past.Step("pack"); s.Status != "COMPLETED" || s.InheritedFrom != first.ID || s.Outputs["did"] != "pack" {
		t.Errorf("as of #%d pack is %+v", kept.Seq, s)
	}

	// The original may go; its fork stays, and says so.
	_, err = f.stack.SQL.ExecContext(f.ctx, "DELETE FROM workflows WHERE id = $1", first.ID)
	f.must(err)
	done, err = f.GetWorkflow(f.ctx, second.ID)
	f.must(err)
	if !done.ForkedFrom.Deleted || done.Step("pack").Outputs["did"] != "pack" {
		t.Errorf("without its original the fork is %+v", done)
	}
}

func TestForkRefusals(t *testing.T) {
	f := start(t)
	d, err := f.ApplyDefinition(f.ctx, []byte("name: slow\nsteps: [{name: ok, approval: {message: Sure}}, {name: go, run: go, depends_on: [ok]}]"))
	f.must(err)
	wf, err := f.StartWorkflow(f.ctx, client.WorkflowRequest{Workflow: d.Name})
	f.must(err)
	_, err = f.ForkWorkflow(f.ctx, wf.ID, client.ForkRequest{FromStep: "go"})
	f.refused(err, http.StatusConflict, "")
	_, err = f.CancelWorkflow(f.ctx, wf.ID)
	f.must(err)
	f.finish(wf.ID)
	_, err = f.ForkWorkflow(f.ctx, wf.ID, client.ForkRequest{})
	f.refused(err, http.StatusBadRequest, "from_step is required")
	_, err = f.ForkWorkflow(f.ctx, wf.ID, client.ForkRequest{FromStep: "nope"})
	f.refused(err, http.StatusBadRequest, "nope")
	_, err = f.ForkWorkflow(f.ctx, uuid.NewString(), client.ForkRequest{FromStep: "go"})
	f.refused(err, http.StatusNotFound, "not found")
}
