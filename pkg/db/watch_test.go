package db

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
)

// The token must change with everything a run's page shows, and only then.
func TestWatchTokenFollowsTheRun(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	wf, _, err := db.CreateWorkflow(ctx, NewWorkflow{Namespace: "default", Name: "x", Definition: json.RawMessage(`{}`),
		Input: json.RawMessage(`{}`), Steps: []string{"one", "many", "agent"}})
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := db.CreateWorkflow(ctx, NewWorkflow{Namespace: "default", Name: "x", Definition: json.RawMessage(`{}`),
		Input: json.RawMessage(`{}`), Steps: []string{"one"}})
	if err != nil {
		t.Fatal(err)
	}
	steps := must[[]*StepState](t)(db.GetStepStates(ctx, wf.ID))

	token := func() string {
		t.Helper()
		tok, now, err := db.WatchToken(ctx, wf.ID)
		if err != nil || tok == "" || time.Since(now).Abs() > time.Minute {
			t.Fatalf("token %q at %v: %v", tok, now, err)
		}
		return tok
	}
	last := token()
	changes := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if tok := token(); tok == last {
			t.Errorf("%s: the token stayed the same", what)
		} else {
			last = tok
		}
		if token() != last {
			t.Errorf("after %s: the token changed with nothing else happening", what)
		}
	}

	task := create(t, db, "one", func(n *NewTask) { n.WorkflowID = &wf.ID })
	changes("a task is created", nil)
	changes("its step starts", db.StartStep(ctx, steps[0].ID, task.ID))
	pick(t, db)
	changes("it is picked", nil)
	_, err = db.MarkTaskCompleted(ctx, task.ID, att(t, db, task.ID), 0, "", nil)
	changes("it completes", err)
	changes("a list starts", db.StartFanOut(ctx, wf.ID, steps[1].ID, []json.RawMessage{[]byte(`1`), []byte(`2`)}))
	changes("an item ends", db.SetItemStatuses(ctx, steps[1].ID, map[int]string{1: "COMPLETED"}))
	run, err := db.CreateAgentRun(ctx, AgentRun{Namespace: "default", WorkflowID: wf.ID, StepID: steps[2].ID, Spec: []byte(`{}`), Messages: []byte(`[]`)})
	changes("an agent starts", err)
	run.Phase = "act"
	changes("it calls a tool", db.SaveAgentRun(ctx, run))
	changes("the run is cancelled", second(db.RequestWorkflowCancel(ctx, wf.ID)))
	changes("the run ends", db.UpdateWorkflowStatus(ctx, wf.ID, WorkflowFailed, "stopped"))

	if err := db.UpdateWorkflowStatus(ctx, other.ID, WorkflowFailed, ""); err != nil {
		t.Fatal(err)
	}
	if token() != last {
		t.Error("another run's end changed the token")
	}
	if tok, _, err := db.WatchToken(ctx, uuid.New()); tok != "" || err != nil {
		t.Errorf("a run that doesn't exist: %q, %v", tok, err)
	}
}

func second[T any](_ T, err error) error { return err }

func TestRunTasksKnowTheirPlace(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	wf, _, err := db.CreateWorkflow(ctx, NewWorkflow{Namespace: "default", Name: "x", Definition: json.RawMessage(`{}`),
		Input: json.RawMessage(`{}`), Steps: []string{"one", "many", "agent", "waiting"}})
	if err != nil {
		t.Fatal(err)
	}
	steps := must[[]*StepState](t)(db.GetStepStates(ctx, wf.ID))
	run, err := db.CreateAgentRun(ctx, AgentRun{Namespace: "default", WorkflowID: wf.ID, StepID: steps[2].ID, Spec: []byte(`{}`), Messages: []byte(`[]`)})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.StartFanOut(ctx, wf.ID, steps[1].ID, []json.RawMessage{[]byte(`1`), []byte(`2`)}); err != nil {
		t.Fatal(err)
	}
	add := func(name string, start func(id uuid.UUID) error, adjust ...func(*NewTask)) *Task {
		t.Helper()
		task := create(t, db, name, append(adjust, func(n *NewTask) { n.WorkflowID = &wf.ID })...)
		if start != nil {
			if err := start(task.ID); err != nil {
				t.Fatal(err)
			}
		}
		if got := pick(t, db); got == nil || got.ID != task.ID {
			t.Fatalf("picked %+v, want %s", got, name)
		}
		return task
	}
	one := add("one", func(id uuid.UUID) error { return db.StartStep(ctx, steps[0].ID, id) })
	item := add("item", func(id uuid.UUID) error { return db.StartItem(ctx, steps[1].ID, 1, id) })
	call := add("call", nil, func(n *NewTask) {
		n.AgentRunID, n.AgentTurn, n.AgentRole, n.ToolCallID = &run.ID, 2, AgentRoleTool, "c1"
	})
	undo := add("undo", func(id uuid.UUID) error { return db.StartCompensation(ctx, steps[0].ID, id) })
	create(t, db, "queued", func(n *NewTask) { n.WorkflowID = &wf.ID })
	pickOther := create(t, db, "elsewhere", func(n *NewTask) { n.Priority = 9 })
	if got := pick(t, db); got == nil || got.ID != pickOther.ID && got.Data != "queued" {
		t.Fatalf("picked %+v", got)
	}

	place := func(r RunTask) string {
		item := ""
		if r.Item != nil {
			item = fmt.Sprintf("[%d]", *r.Item)
		}
		return fmt.Sprintf("%s%s undo=%v %d%s%s running=%v", r.Step, item, r.Undo, r.AgentTurn, r.AgentRole, r.ToolCallID, r.Running)
	}
	want := map[uuid.UUID]string{
		one.ID:  "one undo=false 0 running=true",
		item.ID: "many[1] undo=false 0 running=true",
		call.ID: "agent undo=false 2toolc1 running=true",
		undo.ID: "one undo=true 0 running=true",
	}
	check := func(since time.Time) {
		t.Helper()
		tasks, err := db.RunTasks(ctx, wf.ID, since, 20)
		if err != nil {
			t.Fatal(err)
		}
		got := map[uuid.UUID]string{}
		for _, r := range tasks {
			if _, known := want[r.ID]; known || !r.Running {
				got[r.ID] = place(r)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("got  %v\nwant %v", got, want)
		}
	}
	check(time.Now())

	if _, err := db.MarkTaskCompleted(ctx, one.ID, att(t, db, one.ID), 0, "", nil); err != nil {
		t.Fatal(err)
	}
	want[one.ID] = "one undo=false 0 running=false"
	check(time.Now().Add(-time.Minute))
	delete(want, one.ID) // it ended before
	check(time.Now().Add(time.Minute))
	if tasks, err := db.RunTasks(ctx, wf.ID, time.Now(), 2); err != nil || len(tasks) != 2 {
		t.Errorf("at most two: %d tasks, %v", len(tasks), err)
	}
}
