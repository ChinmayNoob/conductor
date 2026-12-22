package coordinator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/google/uuid"
)

// oldTasks stores n cancelled tasks and returns their IDs. They count as old
// once a retention of a few milliseconds has passed.
func oldTasks(t *testing.T, s *Server, n int) []uuid.UUID {
	t.Helper()
	ctx := context.Background()
	ids := make([]uuid.UUID, n)
	for i := range ids {
		task, _, err := s.db.CreateTask(ctx, db.DefaultTask("x"))
		check(t, err)
		_, err = s.db.CancelTask(ctx, task.ID)
		check(t, err)
		ids[i] = task.ID
	}
	time.Sleep(20 * time.Millisecond)
	return ids
}

func left(t *testing.T, s *Server, ids []uuid.UUID) (n int) {
	t.Helper()
	for _, id := range ids {
		task, err := s.db.GetTask(context.Background(), id)
		check(t, err)
		if task != nil {
			n++
		}
	}
	return n
}

func TestLeaderDeletesOldWork(t *testing.T) {
	defer func(d time.Duration) { pruneInterval = d }(pruneInterval)
	pruneInterval = 20 * time.Millisecond
	s := newLeader(t)
	ids := oldTasks(t, s, 5)

	run := func(until func() bool) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { s.retentionLoop(ctx); close(done) }()
		for end := time.Now().Add(5 * time.Second); !until() && time.Now().Before(end); {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done
	}

	// Without a retention period nothing goes, and the loop ends at once.
	s.retentionLoop(context.Background())
	if n := left(t, s, ids); n != 5 {
		t.Fatalf("%d of 5 tasks left without a retention period", n)
	}
	s.opts.Retention = 10 * time.Millisecond
	run(func() bool { return left(t, s, ids) == 0 })
	if n := left(t, s, ids); n != 0 {
		t.Fatalf("%d old tasks left", n)
	}
}

func TestPruneClearsABacklogInBatches(t *testing.T) {
	s := newLeader(t)
	s.opts.Retention = 10 * time.Millisecond
	ids := oldTasks(t, s, 7)
	var batches []int
	s.prune(context.Background(), "tasks", 3, func(q *db.DB, ctx context.Context, age time.Duration, limit int) (int, error) {
		n, err := q.DeleteOldTasks(ctx, age, limit)
		batches = append(batches, n)
		return n, err
	})
	if len(batches) != 3 || left(t, s, ids) != 0 {
		t.Fatalf("batches %v left %d tasks, want 3+3+1 and none", batches, left(t, s, ids))
	}
}

// A coordinator that was replaced mustn't delete anything.
func TestDeposedLeaderDeletesNothing(t *testing.T) {
	s := newLeader(t)
	s.opts.Retention = 10 * time.Millisecond
	ids := oldTasks(t, s, 2)
	_, err := s.db.BumpEpoch(context.Background(), "other", "other:1")
	check(t, err)
	s.prune(context.Background(), "tasks", 10, (*db.DB).DeleteOldTasks)
	if n := left(t, s, ids); n != 2 {
		t.Fatalf("a deposed leader deleted %d tasks", 2-n)
	}
	if err := s.fenced(context.Background(), func(*db.DB) error { return nil }); !errors.Is(err, db.ErrFenced) && !errors.Is(err, errNotLeader) {
		t.Fatalf("fenced = %v", err)
	}
}
