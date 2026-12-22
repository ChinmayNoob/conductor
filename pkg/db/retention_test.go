package db

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

const day = 24 * time.Hour

// backdate moves everything that happened so far into the past.
func backdate(t *testing.T, db *DB, days int) {
	t.Helper()
	exec(t, db, `UPDATE tasks SET scheduled_at = scheduled_at - make_interval(days => $1), created_at = created_at - make_interval(days => $1),
		completed_at = completed_at - make_interval(days => $1), failed_at = failed_at - make_interval(days => $1),
		cancelled_at = cancelled_at - make_interval(days => $1)`, days)
	exec(t, db, `UPDATE workflows SET updated_at = updated_at - make_interval(days => $1)`, days)
}

func count(t *testing.T, db *DB, table string) int {
	t.Helper()
	var n int
	if err := db.q.QueryRowContext(context.Background(), `SELECT count(*) FROM `+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDeleteOldTasks(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	exists := func(task *Task) bool { return must[*Task](t)(db.GetTask(ctx, task.ID)) != nil }

	// Finished in every way: with an earlier attempt and an explanation too.
	completed := create(t, db, "completed")
	pick(t, db)
	must[TaskResult](t)(db.MarkTaskCompleted(ctx, completed.ID, att(t, db, completed.ID), 0, "", nil))
	failed := create(t, db, "failed", func(n *NewTask) { n.MaxRetries = 1; n.RetryDelaySeconds = 0 })
	pick(t, db)
	must[bool](t)(db.RetryTask(ctx, failed.ID, att(t, db, failed.ID), "", "boom"))
	pick(t, db)
	must[TaskResult](t)(db.MarkTaskFailed(ctx, failed.ID, att(t, db, failed.ID), 0, "", "boom"))
	if err := db.SaveExplanation(ctx, Explanation{TaskID: failed.ID, Attempt: 2, Class: "unknown", Source: "rules"}); err != nil {
		t.Fatal(err)
	}
	cancelled := create(t, db, "cancelled")
	must[*Task](t)(db.CancelTask(ctx, cancelled.ID))
	// Old, but unfinished: one waiting, one running.
	running := create(t, db, "running")
	pick(t, db)
	waiting := create(t, db, "waiting")
	backdate(t, db, 10)
	// Submitted long ago, but finished just now.
	late := create(t, db, "late")
	exec(t, db, `UPDATE tasks SET scheduled_at = NOW() - interval '10 days', status = 'COMPLETED', completed_at = NOW() WHERE id = $1`, late.ID)

	if n := must[int](t)(db.DeleteOldTasks(ctx, 11*day, 100)); n != 0 {
		t.Fatalf("deleted %d tasks that aren't old enough", n)
	}
	if n := must[int](t)(db.DeleteOldTasks(ctx, 9*day, 2)); n != 2 {
		t.Fatalf("deleted %d tasks, want the limit of 2", n)
	}
	if n := must[int](t)(db.DeleteOldTasks(ctx, 9*day, 100)); n != 1 {
		t.Fatalf("deleted %d more tasks, want the last 1", n)
	}
	for _, task := range []*Task{completed, failed, cancelled} {
		if exists(task) {
			t.Errorf("%s task is still there", task.Data)
		}
	}
	for _, task := range []*Task{running, waiting, late} {
		if !exists(task) {
			t.Errorf("%s task was deleted", task.Data)
		}
	}
	if a, e := count(t, db, "task_attempts"), count(t, db, "task_explanations"); a != 0 || e != 0 {
		t.Errorf("left %d attempts and %d explanations behind", a, e)
	}
}

// A run goes with everything that belongs to it, and only once it has
// finished; its tasks don't go before it.
func TestDeleteOldWorkflows(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()

	// start creates a run using every table a run can: a task with an earlier
	// attempt, a compensation, an agent with its own task, and signals taken
	// and not.
	start := func() uuid.UUID {
		wf, _, err := db.CreateWorkflow(ctx, NewWorkflow{Namespace: "default", Name: "x", Definition: json.RawMessage(`{}`), Steps: []string{"a", "b", "c"}})
		if err != nil {
			t.Fatal(err)
		}
		steps := must[[]*StepState](t)(db.GetStepStates(ctx, wf.ID))
		finish := func(adjust ...func(*NewTask)) uuid.UUID {
			task := create(t, db, "x", append(adjust, func(n *NewTask) { n.WorkflowID = &wf.ID; n.RetryDelaySeconds = 0 })...)
			pick(t, db)
			must[bool](t)(db.RetryTask(ctx, task.ID, att(t, db, task.ID), "", "boom"))
			pick(t, db)
			must[TaskResult](t)(db.MarkTaskCompleted(ctx, task.ID, att(t, db, task.ID), 0, "", nil))
			return task.ID
		}
		if err := db.StartStep(ctx, steps[0].ID, finish()); err != nil {
			t.Fatal(err)
		}
		if err := db.StartCompensation(ctx, steps[0].ID, finish()); err != nil {
			t.Fatal(err)
		}
		run := must[*AgentRun](t)(db.CreateAgentRun(ctx, AgentRun{Namespace: "default", WorkflowID: wf.ID, StepID: steps[1].ID,
			Spec: json.RawMessage(`{}`), Messages: json.RawMessage(`[]`)}))
		finish(func(n *NewTask) { n.AgentRunID = &run.ID; n.AgentTurn = 1; n.AgentRole = "llm" })
		if err := db.StartFanOut(ctx, wf.ID, steps[2].ID, []json.RawMessage{json.RawMessage(`"a"`), json.RawMessage(`"b"`)}); err != nil {
			t.Fatal(err)
		}
		if err := db.StartItem(ctx, steps[2].ID, 0, finish()); err != nil {
			t.Fatal(err)
		}
		if err := db.StartItemCompensation(ctx, steps[2].ID, 0, finish()); err != nil {
			t.Fatal(err)
		}
		itemRun := 1
		must[*AgentRun](t)(db.CreateAgentRun(ctx, AgentRun{Namespace: "default", WorkflowID: wf.ID, StepID: steps[2].ID, Item: &itemRun,
			Spec: json.RawMessage(`{}`), Messages: json.RawMessage(`[]`)}))
		if err := db.StartWait(ctx, steps[2].ID, Wait{Kind: WaitSignal, Signal: "go"}); err != nil {
			t.Fatal(err)
		}
		must[int64](t)(db.AddSignal(ctx, wf.ID, "go", json.RawMessage(`{}`), ""))
		must[int64](t)(db.AddSignal(ctx, wf.ID, "go", json.RawMessage(`{}`), ""))
		must[*Signal](t)(db.TakeSignal(ctx, wf.ID, "go", steps[2].ID))
		return wf.ID
	}
	tables := []string{"workflows", "workflow_steps", "workflow_step_items", "workflow_signals", "agent_runs", "tasks", "task_attempts"}
	counts := func() map[string]int {
		m := make(map[string]int)
		for _, table := range tables {
			m[table] = count(t, db, table)
		}
		return m
	}

	unfinished := start()
	one := counts()
	for _, table := range tables {
		if one[table] == 0 {
			t.Fatalf("the run left %s empty, so the test misses it", table)
		}
	}
	for _, status := range []WorkflowStatus{WorkflowCompleted, WorkflowFailed, WorkflowCancelled} {
		if err := db.UpdateWorkflowStatus(ctx, start(), status, ""); err != nil {
			t.Fatal(err)
		}
	}
	// Finished, but a task of it still runs.
	busy := start()
	if err := db.UpdateWorkflowStatus(ctx, busy, WorkflowFailed, ""); err != nil {
		t.Fatal(err)
	}
	create(t, db, "still going", func(n *NewTask) { n.WorkflowID = &busy })
	backdate(t, db, 10)

	if n := must[int](t)(db.DeleteOldTasks(ctx, 9*day, 100)); n != 0 {
		t.Fatalf("deleted %d tasks of runs that still exist", n)
	}
	if n := must[int](t)(db.DeleteOldWorkflows(ctx, 11*day, 100)); n != 0 {
		t.Fatalf("deleted %d runs that aren't old enough", n)
	}
	if n := must[int](t)(db.DeleteOldWorkflows(ctx, 9*day, 2)); n != 2 {
		t.Fatalf("deleted %d runs, want the limit of 2", n)
	}
	if n := must[int](t)(db.DeleteOldWorkflows(ctx, 9*day, 100)); n != 1 {
		t.Fatalf("deleted %d more runs, want the last 1", n)
	}
	for _, id := range []uuid.UUID{unfinished, busy} {
		if must[*Workflow](t)(db.GetWorkflow(ctx, id)) == nil {
			t.Fatal("deleted a run that hasn't finished")
		}
	}
	// The history goes too. Runs differ in how much they have.
	for _, id := range []uuid.UUID{unfinished, busy} {
		if must[HistoryExtent](t)(db.GetHistoryExtent(ctx, id)).Entries == 0 {
			t.Error("a run that is still there lost its history")
		}
		exec(t, db, `DELETE FROM workflow_history WHERE workflow_id = $1`, id)
	}
	if n := count(t, db, "workflow_history"); n != 0 {
		t.Errorf("%d history entries of deleted runs are left", n)
	}
	got := counts()
	for _, table := range tables {
		want := 2 * one[table]
		if table == "tasks" {
			want++
		}
		if got[table] != want {
			t.Errorf("%s has %d rows, want %d", table, got[table], want)
		}
	}
}

// Deleting must not hold up, or be held up by, work on the same rows.
func TestDeleteOldTasksSkipsLockedRows(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	task := create(t, db, "dead letter")
	exec(t, db, `UPDATE tasks SET status = 'FAILED', failed_at = NOW()`)
	backdate(t, db, 10)
	err := db.WithTx(ctx, func(tx *DB) error {
		if must[*Task](t)(tx.RequeueFailedTask(ctx, task.ID)) == nil {
			t.Fatal("not requeued")
		}
		if n := must[int](t)(db.DeleteOldTasks(ctx, day, 10)); n != 0 {
			t.Fatal("deleted a task that is being requeued")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := must[int](t)(db.DeleteOldTasks(ctx, day, 10)); n != 0 {
		t.Fatal("deleted a requeued task")
	}
}
