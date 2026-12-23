package coordinator

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// newLeader returns a leading Server on an empty database, without its
// background loops. Its workers (1 and 2) have just sent a heartbeat, and
// every dispatch to them fails. Skipped without CONDUCTOR_TEST_DATABASE_URL.
func newLeader(t testing.TB) *Server {
	t.Helper()
	base := os.Getenv("CONDUCTOR_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("CONDUCTOR_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	admin, err := sql.Open("postgres", base)
	check(t, err)
	t.Cleanup(func() { admin.Close() })
	name := fmt.Sprintf("conductor_test_%d", rand.Uint32())
	_, err = admin.ExecContext(ctx, "CREATE DATABASE "+name)
	check(t, err)
	t.Cleanup(func() {
		_, _ = admin.ExecContext(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})
	u, err := url.Parse(base)
	check(t, err)
	u.Path = "/" + name

	d, err := db.Open(ctx, u.String())
	check(t, err)
	t.Cleanup(func() { d.Close() })
	check(t, d.Migrate(ctx))
	epoch, err := d.BumpEpoch(ctx, "test", "test:1")
	check(t, err)

	s := newTestServer(1, 2)
	s.db, s.log, s.epoch, s.fencedOut = d, slog.Default(), epoch, make(chan struct{})
	dsn := db.WithUTC(u.String())
	s.opts.Listen = func(ctx context.Context, notified func(string)) error { return db.Listen(ctx, dsn, notified) }
	testDSN.Store(s, dsn)
	t.Cleanup(func() { testDSN.Delete(s) })
	for _, w := range s.workers {
		w.Slots, w.LastSeen, w.client = 5, time.Now(), unreachableWorker{}
	}
	if _, ok := t.(*testing.T); ok {
		t.Cleanup(func() { checkHistories(t, s) })
	}
	return s
}

// testDSN holds the database of each server made by newDBServer.
var testDSN sync.Map

func dsnOf(s *Server) string {
	dsn, _ := testDSN.Load(s)
	return dsn.(string)
}

// execSQL runs statements directly, e.g. to age rows or inject faults.
func execSQL(t *testing.T, s *Server, query string) {
	t.Helper()
	conn, err := sql.Open("postgres", dsnOf(s))
	check(t, err)
	defer conn.Close()
	_, err = conn.Exec(query)
	check(t, err)
}

type unreachableWorker struct{ grpcapi.WorkerServiceClient }

func (unreachableWorker) SubmitTask(context.Context, *grpcapi.TaskRequest, ...grpc.CallOption) (*grpcapi.TaskResponse, error) {
	return nil, status.Error(codes.DeadlineExceeded, "slow network")
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func createTask(t *testing.T, s *Server, retries int) uuid.UUID {
	t.Helper()
	n := db.DefaultTask("sleep 60")
	n.MaxRetries, n.RetryDelaySeconds = retries, 0
	n.ScheduledAt = time.Now().Add(-time.Minute)
	task, _, err := s.db.CreateTask(context.Background(), n)
	check(t, err)
	return task.ID
}

// claim picks the only runnable task and reserves a slot on the worker.
func claim(t *testing.T, s *Server, worker uint32) *db.Task {
	t.Helper()
	task, err := s.db.PickNextTask(context.Background(), db.PickOptions{Workers: []db.WorkerMatch{{Labels: shell}}})
	check(t, err)
	if task == nil {
		t.Fatal("no runnable task")
	}
	s.trackTask(task, s.workers[worker])
	return task
}

// run claims the only runnable task and marks it started on the worker.
func run(t *testing.T, s *Server, worker uint32) *db.Task {
	t.Helper()
	task := claim(t, s, worker)
	ok, err := s.db.MarkTaskStarted(context.Background(), task.ID, task.Attempt, int64(worker))
	check(t, err)
	if !ok {
		t.Fatal("task did not start")
	}
	return task
}

func wantTask(t *testing.T, s *Server, id uuid.UUID, status db.TaskStatus, attempt int) {
	t.Helper()
	got, err := s.db.GetTask(context.Background(), id)
	check(t, err)
	if got.Status != status || got.Attempt != attempt {
		t.Fatalf("task is %s at attempt %d (%s), want %s at attempt %d", got.Status, got.Attempt, got.ErrorMessage, status, attempt)
	}
}

func TestFailedDispatchDoesNotLoseRunningTasks(t *testing.T) {
	s := newLeader(t)
	ctx := context.Background()
	createTask(t, s, 0)
	running := run(t, s, 1)
	createTask(t, s, 3)
	next := claim(t, s, 1)

	s.sendTask(ctx, s.workers[1], next)
	s.recoverLostTasks(ctx)
	wantTask(t, s, running.ID, db.StatusStarted, 1)
	if w := s.chooseWorker(shell); w == nil || w.ID != 2 {
		t.Fatalf("dispatching to %v, want only worker 2 until worker 1 is heard from", w)
	}

	_, err := s.SendHeartbeat(ctx, &grpcapi.HeartbeatRequest{WorkerId: 1, Address: "", Slots: 5, Labels: shell})
	check(t, err)
	if !s.workers[1].available() {
		t.Fatal("worker 1 is still skipped after a heartbeat")
	}
}

func TestUnreachableWorkerThatMissesAHeartbeatIsDead(t *testing.T) {
	s := newLeader(t)
	createTask(t, s, 3)
	task := run(t, s, 1)
	s.workers[1].Unreachable = true
	s.workers[1].LastSeen = time.Now().Add(-unreachableTimeout - time.Second)

	s.recoverLostTasks(context.Background())
	wantTask(t, s, task.ID, db.StatusQueued, 1)
}

// retryElsewhere loses attempt 1 on worker 1 and runs attempt 2 on worker 2.
func retryElsewhere(t *testing.T, s *Server) (first, second *db.Task) {
	t.Helper()
	createTask(t, s, 3)
	first = run(t, s, 1)
	retrying, err := s.failTask(context.Background(), first.ID, 1, s.releaseTask(first.ID, 1), "", "lost", nil, retryAdvice{})
	check(t, err)
	if !retrying {
		t.Fatal("task was not retried")
	}
	return first, run(t, s, 2)
}

func TestLateReportKeepsTrackOfCurrentAttempt(t *testing.T) {
	for _, st := range []grpcapi.TaskStatus{grpcapi.TaskStatus_COMPLETE, grpcapi.TaskStatus_FAILED} {
		t.Run(st.String(), func(t *testing.T) {
			s := newLeader(t)
			ctx := context.Background()
			task, _ := retryElsewhere(t, s)

			_, err := s.UpdateTaskStatus(ctx, &grpcapi.UpdateTaskStatusRequest{TaskId: task.ID.String(), Attempt: 1, Status: st})
			check(t, err)
			wantTask(t, s, task.ID, db.StatusStarted, 2)
			if n := s.workers[2].inFlight; n != 1 {
				t.Fatalf("worker 2 has %d slots in use, want 1", n)
			}

			// Worker 2 dying must still be noticed.
			s.workers[2].LastSeen = time.Now().Add(-workerTimeout - time.Second)
			s.recoverLostTasks(ctx)
			wantTask(t, s, task.ID, db.StatusQueued, 2)
		})
	}
}

func TestLateDispatchFailureKeepsCurrentAttempt(t *testing.T) {
	s := newLeader(t)
	first, second := retryElsewhere(t, s)

	// Attempt 1's dispatch call only now gives up.
	s.sendTask(context.Background(), s.workers[1], first)
	wantTask(t, s, second.ID, db.StatusStarted, 2)
	if n := s.workers[2].inFlight; n != 1 {
		t.Fatalf("worker 2 has %d slots in use, want 1", n)
	}
}

func TestRetrackingATaskFreesTheEarlierSlot(t *testing.T) {
	s := newTestServer(1, 2)
	id := uuid.New()
	s.trackTask(&db.Task{ID: id, Attempt: 1, TimeoutSeconds: 60}, s.workers[1])
	s.trackTask(&db.Task{ID: id, Attempt: 2, TimeoutSeconds: 60}, s.workers[2])
	s.releaseTask(id, 1)
	if a, b := s.workers[1].inFlight, s.workers[2].inFlight; a != 0 || b != 1 {
		t.Fatalf("slots in use = %d and %d, want 0 and 1", a, b)
	}
}
