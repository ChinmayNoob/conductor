package coordinator

import (
	"context"
	"sync"
	"testing"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/google/uuid"
)

// startedTasks dispatches n tasks to one worker.
func startedTasks(t *testing.T, n int) (*Server, []uuid.UUID) {
	t.Helper()
	s := newLeader(t)
	join(s, 1, n)
	s.workers[2].Draining = true
	ids := make([]uuid.UUID, n)
	for i := range ids {
		ids[i] = shellTask(t, s)
	}
	dispatch(s)
	return s, ids
}

// reportAll reports every task's result at once, twice, as workers do when an
// answer is slow, and returns the errors by task.
func reportAll(s *Server, ids []uuid.UUID, output func(i int) string) []error {
	errs := make([]error, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := s.UpdateTaskStatus(context.Background(), &grpcapi.UpdateTaskStatusRequest{
					TaskId: id.String(), Attempt: 1, Status: grpcapi.TaskStatus_COMPLETE, Output: output(i)})
				if err != nil {
					s.mu.Lock()
					errs[i] = err
					s.mu.Unlock()
				}
			}()
		}
	}
	wg.Wait()
	return errs
}

func TestConcurrentResultsAreAllStored(t *testing.T) {
	s, ids := startedTasks(t, 60)
	for i, err := range reportAll(s, ids, func(i int) string { return ids[i].String() }) {
		check(t, err)
		got, err := s.db.GetTask(context.Background(), ids[i])
		check(t, err)
		if got.Status != db.StatusCompleted || got.Output != ids[i].String() || got.WorkerID == nil || *got.WorkerID != 1 {
			t.Fatalf("task %d: %s with output %q from worker %v", i, got.Status, got.Output, got.WorkerID)
		}
	}
	if n := s.workers[1].inFlight; n != 0 {
		t.Fatalf("%d slots in use, want 0", n)
	}
}

// One result Postgres refuses fails alone, whatever it is batched with.
func TestRefusedResultFailsAlone(t *testing.T) {
	s, ids := startedTasks(t, 20)
	execSQL(t, s, `ALTER TABLE tasks ADD CHECK (output <> 'bad')`)
	const bad = 7
	errs := reportAll(s, ids, func(i int) string {
		if i == bad {
			return "bad"
		}
		return "ok"
	})
	for i, id := range ids {
		want := db.StatusCompleted
		if i == bad {
			want = db.StatusStarted
		}
		if (errs[i] != nil) != (i == bad) {
			t.Errorf("task %d: error %v", i, errs[i])
		}
		wantTask(t, s, id, want, 1)
	}
}

func TestBatchesAreBounded(t *testing.T) {
	size := func(n int) int { return n }
	queue := make([]int, maxWriteBatch+1)
	if got := len(take(&queue, size)); got != maxWriteBatch || len(queue) != 1 {
		t.Errorf("took %d, left %d", got, len(queue))
	}
	queue = []int{2 * maxWriteBytes, 1, maxWriteBytes, 5}
	for _, want := range []int{1, 1, 1, 1, 0} {
		if got := len(take(&queue, size)); got != want {
			t.Fatalf("took %d, want %d", got, want)
		}
	}
}
