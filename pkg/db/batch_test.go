package db

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestBatchedTransitionsCheckEveryRow(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	epoch, err := db.BumpEpoch(ctx, "a", "a:1")
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		create(t, db, "true")
	}
	ok, stale, cancelled, twice := pick(t, db), pick(t, db), pick(t, db), pick(t, db)
	if _, err := db.CancelTask(ctx, cancelled.ID); err != nil {
		t.Fatal(err)
	}
	leader := db.Fenced(epoch)

	const worker = 4000000001 // worker IDs use the full uint32 range
	started, err := leader.MarkTasksStarted(ctx, []StartReport{{ok.ID, 1, worker}, {stale.ID, 9, worker}, {cancelled.ID, 1, worker}})
	if err != nil || !slices.Equal(started, []bool{true, false, false}) {
		t.Fatalf("started %v (%v), want only the first", started, err)
	}
	for id, want := range map[*Task]TaskStatus{ok: StatusStarted, stale: StatusQueued, cancelled: StatusCancelled} {
		if got, _ := db.GetTask(ctx, id.ID); got.Status != want {
			t.Errorf("after start: got %s, want %s", got.Status, want)
		}
	}

	rs, err := leader.MarkTasksCompleted(ctx, []CompleteReport{
		{ID: ok.ID, Attempt: 1, Output: `quote " \ {,} NULL`, Outputs: StringMap{"k": `v"\`}},
		{ID: stale.ID, Attempt: 9},
		{ID: cancelled.ID, Attempt: 1},
		{ID: twice.ID, Attempt: 1, WorkerID: worker, Output: "x"},
		{ID: twice.ID, Attempt: 1, WorkerID: worker, Output: "x"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []bool{true, false, false, true, false} {
		if rs[i].Updated != want {
			t.Errorf("result %d: updated = %v, want %v", i, rs[i].Updated, want)
		}
	}
	got, _ := db.GetTask(ctx, ok.ID)
	if got.Output != `quote " \ {,} NULL` || got.Outputs["k"] != `v"\` || got.WorkerID == nil || *got.WorkerID != worker {
		t.Errorf("stored result: %+v", got)
	}
	if got, _ := db.GetTask(ctx, twice.ID); got.StartedAt == nil || got.WorkerID == nil {
		t.Error("a result that beat STARTED should fill in the start")
	}

	// A deposed leader's batch changes nothing.
	if _, err := db.BumpEpoch(ctx, "b", "b:1"); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.MarkTasksCompleted(ctx, []CompleteReport{{ID: stale.ID, Attempt: 1}}); !errors.Is(err, ErrFenced) {
		t.Errorf("got %v, want ErrFenced", err)
	}
	if _, err := leader.MarkTasksStarted(ctx, []StartReport{{stale.ID, 1, worker}}); !errors.Is(err, ErrFenced) {
		t.Errorf("got %v, want ErrFenced", err)
	}
	if got, _ := db.GetTask(ctx, stale.ID); got.Status != StatusQueued {
		t.Errorf("fenced batch changed the task to %s", got.Status)
	}
}
