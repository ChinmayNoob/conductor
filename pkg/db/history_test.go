package db

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/history"
	"github.com/google/uuid"
)

// newRun creates a run with steps that have these names, and returns their IDs.
func newRun(t *testing.T, db *DB, names ...string) (uuid.UUID, []uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	wf, _, err := db.CreateWorkflow(ctx, NewWorkflow{Namespace: "default", Name: "x", Definition: json.RawMessage(`{}`), Steps: names})
	if err != nil {
		t.Fatal(err)
	}
	var ids []uuid.UUID
	for _, s := range must[[]*WorkflowStep](t)(db.GetWorkflowSteps(ctx, wf.ID)) {
		ids = append(ids, s.ID)
	}
	return wf.ID, ids
}

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func historyOf(t *testing.T, db *DB, run uuid.UUID) []history.Entry {
	t.Helper()
	return must[[]history.Entry](t)(db.ListHistory(context.Background(), run, 0, 1000))
}

// wantTexts checks the entries' texts from the one at index from.
func wantTexts(t *testing.T, entries []history.Entry, from int, want ...string) {
	t.Helper()
	var got []string
	for _, e := range entries[from:] {
		got = append(got, e.Text())
	}
	if !slices.Equal(got, want) {
		t.Errorf("history is\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}

// Every attempt of a run's task is there: who had it, and what became of it.
func TestHistoryOfAttempts(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	run, steps := newRun(t, db, "build")
	task := create(t, db, "x", func(n *NewTask) { n.WorkflowID = &run; n.RetryDelaySeconds = 0 })
	ok(t, db.StartStep(ctx, steps[0], task.ID))

	pick(t, db) // nobody takes it
	must[TaskResult](t)(db.RequeueTask(ctx, task.ID, 1))
	pick(t, db)
	must[[]bool](t)(db.MarkTasksStarted(ctx, []StartReport{{ID: task.ID, Attempt: 2, WorkerID: 7}}))
	must[bool](t)(db.RetryTask(ctx, task.ID, 2, "", "exit 1\nand a long story"))
	pick(t, db)
	must[[]TaskResult](t)(db.MarkTasksCompleted(ctx, []CompleteReport{{ID: task.ID, Attempt: 3, WorkerID: 9, Outputs: StringMap{"big": "one"}}}))
	ok(t, db.UpdateStepStatus(ctx, steps[0], "COMPLETED"))
	ok(t, db.UpdateWorkflowStatus(ctx, run, WorkflowCompleted, ""))
	// Changes that aren't part of the story.
	ok(t, db.RecordUsage(ctx, task.ID, LLMUsage{Model: "m", InputTokens: 1}))
	ok(t, db.TouchWorkflow(ctx, run))

	entries := historyOf(t, db, run)
	wantTexts(t, entries, 0,
		"the run started",
		"build: queued",
		"build started",
		"build: attempt 1 picked",
		"build: attempt 1 went back to the queue, no worker took it",
		"build: attempt 2 picked",
		"build: attempt 2 started on worker 7",
		"build: attempt 2 failed and will be retried: exit 1",
		"build: attempt 3 picked",
		"build: attempt 3 completed",
		"build completed",
		"the run completed")
	last := entries[9]
	if last.WorkerID != 9 || last.Attempt != 3 || *last.TaskID != task.ID || time.Since(last.At).Abs() > time.Minute {
		t.Errorf("the last attempt's entry is %+v", last)
	}
	if e := entries[7]; e.Error != "exit 1\nand a long story" || e.WorkerID != 7 || e.Detail.Due == nil || time.Since(*e.Detail.Due).Abs() > time.Minute {
		t.Errorf("the retry's entry is %+v", e)
	}

	// The same in pages, and up to a point.
	var paged []int64
	for after := int64(0); ; {
		page := must[[]history.Entry](t)(db.ListHistory(ctx, run, after, 5))
		if len(page) == 0 {
			break
		}
		for _, e := range page {
			paged = append(paged, e.Seq)
		}
		after = page[len(page)-1].Seq
	}
	var all []int64
	for _, e := range entries {
		all = append(all, e.Seq)
	}
	if !slices.Equal(paged, all) {
		t.Errorf("pages have %v, want %v", paged, all)
	}
	until := must[[]history.Entry](t)(db.HistoryUntil(ctx, run, all[6]))
	if r := history.Replay(until); len(until) != 7 || r.Status != "RUNNING" || len(r.Steps["build"].Task.Attempts) != 2 {
		t.Errorf("as of the second attempt there are %d entries: %+v", len(until), r)
	}
	if x := must[HistoryExtent](t)(db.GetHistoryExtent(ctx, run)); x.Entries != 12 || x.Recording != history.RecordedFull {
		t.Errorf("extent is %+v", x)
	}
}

// The things a run can do besides running tasks.
func TestHistoryOfEverythingElse(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	run, steps := newRun(t, db, "ask", "each", "think", "wait")
	forRun := func(n *NewTask) { n.WorkflowID = &run; n.RetryDelaySeconds = 0 }

	ok(t, db.StartWait(ctx, steps[0], Wait{Kind: WaitApproval, Message: "Ship it?", Timeout: time.Hour}))
	must[bool](t)(db.Decide(ctx, steps[0], Decision{Status: "COMPLETED", By: "ada"}))
	ok(t, db.UpdateStepStatus(ctx, steps[0], "COMPLETED"))

	ok(t, db.StartFanOut(ctx, run, steps[1], []json.RawMessage{json.RawMessage(`"a"`), json.RawMessage(`"b"`)}))
	item := create(t, db, "x", forRun)
	ok(t, db.StartItem(ctx, steps[1], 0, item.ID))
	pick(t, db)
	must[TaskResult](t)(db.MarkTaskCompleted(ctx, item.ID, 1, 3, "", nil))
	ok(t, db.SetItemStatuses(ctx, steps[1], map[int]string{0: "COMPLETED"}))
	ok(t, db.FailItem(ctx, steps[1], 1, "FAILED", "no name"))

	agent := must[*AgentRun](t)(db.CreateAgentRun(ctx, AgentRun{Namespace: "default", WorkflowID: run, StepID: steps[2],
		Spec: json.RawMessage(`{}`), Messages: json.RawMessage(`[]`), Phase: AgentThink}))
	create(t, db, "x", forRun, func(n *NewTask) { n.AgentRunID, n.AgentTurn, n.AgentRole = &agent.ID, 1, AgentRoleLLM })
	agent.Messages = json.RawMessage(`["changes nothing"]`)
	ok(t, db.SaveAgentRun(ctx, agent))
	agent.Phase, agent.ToolCalls = AgentAct, 1
	ok(t, db.SaveAgentRun(ctx, agent))
	agent.Status = "FAILED"
	agent.Error = "too many turns"
	ok(t, db.SaveAgentRun(ctx, agent))

	ok(t, db.StartWait(ctx, steps[3], Wait{Kind: WaitSignal, Signal: "go"}))
	must[int64](t)(db.AddSignal(ctx, run, "go", nil, "bob"))
	must[*Signal](t)(db.TakeSignal(ctx, run, "go", steps[3]))
	must[bool](t)(db.Decide(ctx, steps[3], Decision{Status: "COMPLETED", By: "bob"}))

	must[bool](t)(db.RequestWorkflowCancel(ctx, run))
	must[bool](t)(db.RequestWorkflowCancel(ctx, run)) // again: no news
	ok(t, db.UpdateWorkflowStatus(ctx, run, WorkflowCompensating, "cancelled"))
	ok(t, db.UpdateStepStatus(ctx, steps[0], "COMPENSATED"))
	undo := create(t, db, "x", forRun)
	ok(t, db.StartItemCompensation(ctx, steps[1], 0, undo.ID))
	must[*Task](t)(db.RequestTaskCancel(ctx, undo.ID))

	entries := historyOf(t, db, run)
	wantTexts(t, entries, 0,
		"the run started",
		"ask waits for approval: Ship it?",
		"ask was approved by ada",
		"ask completed",
		"each has 2 items",
		"each started",
		"each[0]: queued",
		"each[0] started",
		"each[0]: attempt 1 picked",
		"each[0]: attempt 1 completed",
		"each[0] completed",
		"each[1] failed: no name",
		"think: the agent started",
		"think started",
		"think, model call 1: queued",
		"think: the agent calls tools, turn 1",
		"think: the agent failed: too many turns",
		`wait waits for the signal "go"`,
		`signal "go" arrived by bob`,
		"wait got its signal by bob",
		"someone asked to cancel the run",
		"the run stops and undoes its work: cancelled",
		"ask has nothing to undo",
		"undoing each[0]: queued",
		"each[0] is being undone",
		"undoing each[0]: cancelled")
	if d := entries[1].Detail.Deadline; d == nil || time.Until(*d) < 50*time.Minute || time.Until(*d) > 70*time.Minute {
		t.Errorf("the approval's deadline is %v", d)
	}
}

func TestPlainTasksHaveNoHistory(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	task := create(t, db, "x", func(n *NewTask) { n.RetryDelaySeconds = 0 })
	pick(t, db)
	must[bool](t)(db.RetryTask(ctx, task.ID, 1, "", "boom"))
	pick(t, db)
	must[TaskResult](t)(db.MarkTaskCompleted(ctx, task.ID, 2, 0, "", nil))
	if n := count(t, db, "workflow_history"); n != 0 {
		t.Errorf("a plain task left %d entries", n)
	}
}

// What is rolled back never happened, and what happened can't be changed.
func TestHistoryIsPartOfTheChange(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	run, steps := newRun(t, db, "a")
	undone := errors.New("undone")
	if err := db.WithTx(ctx, func(tx *DB) error {
		ok(t, tx.UpdateStepStatus(ctx, steps[0], "RUNNING"))
		return undone
	}); !errors.Is(err, undone) {
		t.Fatal(err)
	}
	wantTexts(t, historyOf(t, db, run), 0, "the run started")
	if _, err := db.q.ExecContext(ctx, `UPDATE workflow_history SET status = 'COMPLETED'`); err == nil {
		t.Error("the history was changed")
	}
}

// Runs that were going when the history was introduced have it from then on.
// Those that had finished have none.
func TestHistoryOfRunsFromBefore(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	finished, _ := newRun(t, db, "a")
	ok(t, db.UpdateWorkflowStatus(ctx, finished, WorkflowCompleted, ""))
	run, steps := newRun(t, db, "a", "ask", "each", "later")
	task := create(t, db, "x", func(n *NewTask) { n.WorkflowID = &run; n.RetryDelaySeconds = 0 })
	ok(t, db.StartStep(ctx, steps[0], task.ID))
	pick(t, db)
	must[bool](t)(db.MarkTaskStarted(ctx, task.ID, 1, 4))
	ok(t, db.StartWait(ctx, steps[1], Wait{Kind: WaitApproval, Message: "Ship it?"}))
	ok(t, db.StartFanOut(ctx, run, steps[2], []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`2`), json.RawMessage(`3`)}))
	ok(t, db.SetItemStatuses(ctx, steps[2], map[int]string{1: "COMPLETED"}))

	// Back to before the migration, and forward again.
	exec(t, db, `DROP TABLE workflow_history`)
	migrations := must[[]migration](t)(loadMigrations())
	i := slices.IndexFunc(migrations, func(m migration) bool { return m.name == "time_travel" })
	exec(t, db, migrations[i].sql)

	if x := must[HistoryExtent](t)(db.GetHistoryExtent(ctx, finished)); x.Entries != 0 || x.Recording != history.RecordedNone {
		t.Errorf("a finished run has %+v", x)
	}
	if x := must[HistoryExtent](t)(db.GetHistoryExtent(ctx, run)); x.Recording != history.RecordedPartial {
		t.Errorf("a running one has %+v", x)
	}
	must[TaskResult](t)(db.MarkTaskCompleted(ctx, task.ID, 1, 4, "", nil))
	r := history.Replay(must[[]history.Entry](t)(db.HistoryUntil(ctx, run, 1<<60)))
	a, ask, each := r.Steps["a"], r.Steps["ask"], r.Steps["each"]
	if r.Status != "RUNNING" || a.TaskStatus() != "COMPLETED" || a.Task.Attempts[0].WorkerID != 4 || ask.Wait.Message != "Ship it?" ||
		each.ItemCounts()["COMPLETED"] != 1 || each.ItemCounts()["PENDING"] != 2 || r.Steps["later"] != nil {
		t.Errorf("replayed run: %+v, a %+v, ask %+v, each %+v", r, a, ask, each)
	}
}

func TestHistoryOfNoRun(t *testing.T) {
	db := testDB(t)
	entries, err := db.ListHistory(context.Background(), uuid.New(), 0, 10)
	if err != nil || len(entries) != 0 {
		t.Errorf("got %d entries, error %v", len(entries), err)
	}
}
