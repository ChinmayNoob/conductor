//go:build e2e

package e2e

import (
	"slices"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
)

// parcel fails at its last step, which works only for a known country. Its
// pack step works at the second attempt.
const parcel = `
inputs: {country: {required: true}}
defaults: {retries: 0}
steps:
  - name: reserve
    run: echo "shelf=$CONDUCTOR_TASK_ID" >> "$CONDUCTOR_OUTPUT"
  - name: pay
    run: echo "receipt=$CONDUCTOR_TASK_ID" >> "$CONDUCTOR_OUTPUT"
    compensate: echo "refunded $OUTPUT_RECEIPT"
  - name: pack
    depends_on: [reserve]
    retries: 1
    retry_delay: 1s
    run: test "$CONDUCTOR_ATTEMPT" = 2 || exit 75
  - name: ship
    depends_on: [pack, pay]
    env: {SHELF: "${{ steps.reserve.outputs.shelf }}", COUNTRY: "${{ inputs.country }}"}
    run: |
      test "$COUNTRY" = NL || { echo "no carrier for $COUNTRY" >&2; exit 1; }
      echo "from=$SHELF" >> "$CONDUCTOR_OUTPUT"
`

func failedParcel(t *testing.T, c *client.Client) *client.Workflow {
	t.Helper()
	name := uniqueName("parcel")
	applyDefinition(t, c, "name: "+name+parcel)
	run := startWorkflow(t, c, name, map[string]string{"country": "Atlantis"})
	wf := waitWorkflow(t, c, run.ID, time.Minute)
	if wf.Status != "FAILED" {
		t.Fatalf("workflow %s, want FAILED", wf.Status)
	}
	return wf
}

func historyOf(t *testing.T, c *client.Client, run string) *client.History {
	t.Helper()
	h, err := c.WorkflowHistory(ctxTimeout(t, 10*time.Second), run)
	if err != nil {
		t.Fatal(err)
	}
	if h.Recording != "full" || len(h.Entries) != h.Total || h.Total == 0 {
		t.Fatalf("history is %s, with %d of %d entries", h.Recording, len(h.Entries), h.Total)
	}
	return h
}

func at(t *testing.T, c *client.Client, run string, e client.HistoryEntry) *client.Workflow {
	t.Helper()
	wf, err := c.GetWorkflowAt(ctxTimeout(t, 10*time.Second), run, e.Seq)
	if err != nil {
		t.Fatal(err)
	}
	return wf
}

// A failed run can be gone through again: how it began, the attempt that
// failed, the moment before anything was undone, and its end, which is what
// it is now.
func TestHistoryShowsARunAsItWas(t *testing.T) {
	c := newClient(t)
	run := failedParcel(t, c)
	h := historyOf(t, c, run.ID)
	entry := func(event, step string) client.HistoryEntry {
		t.Helper()
		i := slices.IndexFunc(h.Entries, func(e client.HistoryEntry) bool { return e.Event == event && e.Step == step })
		if i < 0 {
			t.Fatalf("no %s of %q in %+v", event, step, h.Entries)
		}
		return h.Entries[i]
	}

	first := at(t, c, run.ID, entry("run.started", ""))
	wantSteps(t, first, map[string]string{"reserve": "PENDING", "pay": "PENDING", "pack": "PENDING", "ship": "PENDING"})

	retry := entry("task.retrying", "pack")
	pack := at(t, c, run.ID, retry).Step("pack")
	if retry.Error == "" || pack.Status != "RUNNING" || len(pack.Attempts) != 1 || pack.Attempts[0].Error == "" {
		t.Errorf("after %q pack was %+v", retry.Text, pack)
	}

	undoing := at(t, c, run.ID, entry("run.compensating", ""))
	if undoing.Status != "COMPENSATING" || undoing.Step("pay").Outputs["receipt"] == "" {
		t.Errorf("when undoing began the run was %+v", undoing)
	}

	last := at(t, c, run.ID, h.Entries[len(h.Entries)-1])
	if last.Status != run.Status || last.ErrorMessage != run.ErrorMessage {
		t.Errorf("in the end the run was %s (%s), now it is %s (%s)", last.Status, last.ErrorMessage, run.Status, run.ErrorMessage)
	}
	for _, s := range run.Steps {
		wantSteps(t, last, map[string]string{s.Name: s.Status})
	}
}

// A fork goes on with what still stands. What was undone is done again, and
// if the fork fails too, it undoes its own work and nothing of the original's.
func TestForkGoesOnFromAStep(t *testing.T) {
	c := newClient(t)
	run := failedParcel(t, c)
	fork := func(req client.ForkRequest) *client.Workflow {
		t.Helper()
		wf, err := c.ForkWorkflow(ctxTimeout(t, 30*time.Second), run.ID, req)
		if err != nil {
			t.Fatal(err)
		}
		return wf
	}

	req := client.ForkRequest{FromStep: "ship", Input: map[string]string{"country": "NL"}, IdempotencyKey: uniqueName("fork")}
	started, again := fork(req), fork(req)
	if !started.Created || again.Created || again.ID != started.ID {
		t.Errorf("forked twice with one key: %s (created %v), %s (created %v)", started.ID, started.Created, again.ID, again.Created)
	}
	good := waitWorkflow(t, c, started.ID, time.Minute)
	if good.Status != "COMPLETED" || good.ForkedFrom == nil || good.ForkedFrom.ID != run.ID {
		t.Fatalf("the fork is %s (%s), from %+v", good.Status, good.ErrorMessage, good.ForkedFrom)
	}
	for _, kept := range []string{"reserve", "pack"} {
		if s := good.Step(kept); s.InheritedFrom != run.ID || s.TaskID != "" {
			t.Errorf("%s ran again: %+v", kept, s)
		}
	}
	if got, want := good.Step("ship").Outputs["from"], run.Step("reserve").Outputs["shelf"]; got != want || want == "" {
		t.Errorf("ship got %q from the step before, want the original's %q", got, want)
	}
	pay := good.Step("pay")
	if pay.InheritedFrom != "" || pay.Outputs["receipt"] == run.Step("pay").Outputs["receipt"] {
		t.Errorf("pay was undone, but the fork took it over: %+v", pay)
	}

	bad := waitWorkflow(t, c, fork(client.ForkRequest{FromStep: "ship"}).ID, time.Minute)
	if bad.Status != "FAILED" {
		t.Fatalf("a fork with the same country is %s, want FAILED", bad.Status)
	}
	wantSteps(t, bad, map[string]string{"reserve": "COMPLETED", "pack": "COMPLETED", "pay": "COMPENSATED", "ship": "FAILED"})

	now, err := c.GetWorkflow(ctxTimeout(t, 10*time.Second), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(now.Forks) != 2 || now.Status != "FAILED" {
		t.Errorf("the original is %s and knows %d forks, want 2", now.Status, len(now.Forks))
	}
}

// A fork of a completed run fails: the step it kept has a compensation, but
// that belongs to the original run and doesn't run.
func TestForkDoesNotUndoTheOriginalsWork(t *testing.T) {
	c := newClient(t)
	name := uniqueName("kept")
	applyDefinition(t, c, `
name: `+name+`
inputs: {ok: {default: "yes"}}
defaults: {retries: 0}
steps:
  - {name: charge, run: "true", compensate: "true"}
  - {name: check, depends_on: [charge], run: 'test "$INPUT_OK" = yes'}
`)
	run := waitWorkflow(t, c, startWorkflow(t, c, name, nil).ID, time.Minute)
	f, err := c.ForkWorkflow(ctxTimeout(t, 30*time.Second), run.ID,
		client.ForkRequest{FromStep: "check", Input: map[string]string{"ok": "no"}})
	if err != nil {
		t.Fatal(err)
	}
	f = waitWorkflow(t, c, f.ID, time.Minute)
	if f.Status != "FAILED" {
		t.Errorf("the fork is %s, want FAILED", f.Status)
	}
	wantSteps(t, f, map[string]string{"charge": "COMPLETED", "check": "FAILED"})
	if s := f.Step("charge"); s.CompensationTaskID != "" {
		t.Errorf("the fork undid what the original run did: %+v", s)
	}
}
