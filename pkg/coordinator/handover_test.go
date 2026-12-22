package coordinator

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
	"google.golang.org/grpc"
)

// fakeWorker accepts and rejects tasks as pkg/worker does, and runs them
// until told otherwise.
type fakeWorker struct {
	grpcapi.WorkerServiceClient
	id    uint32
	slots int
	// onSubmit, if set, runs before each task reaches the worker.
	onSubmit func()

	mu       sync.Mutex
	running  map[string]int32
	rejected int
}

// join gives a worker of the server a fakeWorker with free slots.
func join(s *Server, id uint32, slots int) *fakeWorker {
	f := &fakeWorker{id: id, slots: slots, running: make(map[string]int32)}
	s.workers[id].client, s.workers[id].Slots = f, slots
	return f
}

func (f *fakeWorker) SubmitTask(_ context.Context, r *grpcapi.TaskRequest, _ ...grpc.CallOption) (*grpcapi.TaskResponse, error) {
	if f.onSubmit != nil {
		f.onSubmit()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.running) >= f.slots {
		f.rejected++
		return &grpcapi.TaskResponse{Message: "no free slot"}, nil
	}
	f.running[r.TaskId] = r.Attempt
	return &grpcapi.TaskResponse{Success: true}, nil
}

func (f *fakeWorker) CancelTask(_ context.Context, r *grpcapi.CancelTaskRequest, _ ...grpc.CallOption) (*grpcapi.CancelTaskResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	attempt, ok := f.running[r.TaskId]
	if ok && attempt == r.Attempt {
		delete(f.running, r.TaskId)
	}
	return &grpcapi.CancelTaskResponse{Cancelled: ok}, nil
}

func (f *fakeWorker) has(id uuid.UUID) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.running[id.String()]
	return ok
}

// heartbeat sends the worker's heartbeat, listing its tasks.
func (f *fakeWorker) heartbeat(t *testing.T, s *Server) {
	t.Helper()
	req := &grpcapi.HeartbeatRequest{WorkerId: f.id, Slots: int32(f.slots), Labels: shell, ListsTasks: true}
	f.mu.Lock()
	for id, attempt := range f.running {
		req.Tasks = append(req.Tasks, &grpcapi.HeldTask{TaskId: id, Attempt: attempt})
	}
	f.mu.Unlock()
	_, err := s.SendHeartbeat(context.Background(), req)
	check(t, err)
}

func report(t *testing.T, s *Server, id uuid.UUID, attempt int32, st grpcapi.TaskStatus) {
	t.Helper()
	_, err := s.UpdateTaskStatus(context.Background(), &grpcapi.UpdateTaskStatusRequest{TaskId: id.String(), Attempt: attempt, Status: st})
	check(t, err)
}

// dispatch runs one dispatch round and waits until its tasks are sent.
func dispatch(s *Server) {
	s.dispatchTasks(context.Background())
	s.sends.Wait()
}

// settle makes every running task old enough for heartbeats to be believed.
func settle(s *Server) {
	for id, d := range s.inFlight {
		d.acceptedAt = d.acceptedAt.Add(-time.Minute)
		s.inFlight[id] = d
	}
}

func shellTask(t *testing.T, s *Server, adjust ...func(*db.NewTask)) uuid.UUID {
	t.Helper()
	n := db.DefaultTask("true")
	n.Requirements, n.RetryDelaySeconds = shell, 0
	n.ScheduledAt = time.Now().Add(-time.Minute)
	for _, f := range adjust {
		f(&n)
	}
	task, _, err := s.db.CreateTask(context.Background(), n)
	check(t, err)
	return task.ID
}

// successor elects a new leader on the same database, knowing only what the
// database says.
func successor(t *testing.T, old *Server) *Server {
	t.Helper()
	epoch, err := old.db.BumpEpoch(context.Background(), "next", "next:1")
	check(t, err)
	s := newTestServer(1, 2)
	s.db, s.log, s.epoch, s.fencedOut = old.db, old.log, epoch, make(chan struct{})
	for _, w := range s.workers {
		w.LastSeen, w.client = time.Now(), unreachableWorker{}
	}
	return s
}

func TestRestartedWorkersTasksAreRetried(t *testing.T) {
	s := newLeader(t)
	w := join(s, 1, 1)
	id := shellTask(t, s, func(n *db.NewTask) { n.TimeoutSeconds = 3600 })
	s.workers[2].Draining = true
	dispatch(s)
	wantTask(t, s, id, db.StatusStarted, 1)

	// Same name and address, but the process is new and has nothing. Its
	// first heartbeat may have been written before the task arrived.
	w = join(s, 1, 1)
	w.heartbeat(t, s)
	wantTask(t, s, id, db.StatusStarted, 1)
	settle(s)
	w.heartbeat(t, s)
	wantTask(t, s, id, db.StatusQueued, 1)
	if n := s.workers[1].inFlight; n != 0 {
		t.Fatalf("%d slots in use, want 0", n)
	}
	dispatch(s)
	wantTask(t, s, id, db.StatusStarted, 2)
}

func TestTaskWithUnrecordedStartIsNotRunTwice(t *testing.T) {
	s := newLeader(t)
	w := join(s, 1, 1)
	s.workers[2].Draining = true
	id := shellTask(t, s)
	execSQL(t, s, `ALTER TABLE tasks ADD CONSTRAINT blip CHECK (status <> 'STARTED')`)
	dispatch(s)
	execSQL(t, s, `ALTER TABLE tasks DROP CONSTRAINT blip`)
	wantTask(t, s, id, db.StatusQueued, 1)

	execSQL(t, s, `UPDATE tasks SET picked_at = picked_at - interval '10 minutes'`)
	s.requeueUnstarted(context.Background())
	settle(s)
	w.heartbeat(t, s)
	wantTask(t, s, id, db.StatusStarted, 1)
	if n := s.workers[1].inFlight; n != 1 {
		t.Fatalf("%d slots in use, want 1", n)
	}
	report(t, s, id, 1, grpcapi.TaskStatus_COMPLETE)
	wantTask(t, s, id, db.StatusCompleted, 1)
}

func TestNewLeaderTakesOverUnrecordedTasks(t *testing.T) {
	old := newLeader(t)
	accepted, unsent := shellTask(t, old), shellTask(t, old)
	// The old leader dies while dispatching both: one reached the worker.
	picked, err := old.db.PickTasks(context.Background(), db.PickOptions{Workers: []db.WorkerMatch{{Labels: shell}}}, 2)
	check(t, err)
	if len(picked) != 2 {
		t.Fatalf("picked %d tasks", len(picked))
	}
	s := successor(t, old)
	w := join(s, 1, 2)
	w.running[accepted.String()] = 1
	execSQL(t, old, `UPDATE tasks SET picked_at = picked_at - interval '1 minute'`)

	// It waits for the workers to say what they have.
	s.electedAt = time.Now()
	s.requeueUnstarted(context.Background())
	wantTask(t, s, unsent, db.StatusQueued, 1)
	if got, _ := s.db.GetTask(context.Background(), unsent); got.PickedAt == nil {
		t.Fatal("requeued before the workers had a chance to claim it")
	}
	w.heartbeat(t, s)
	s.workers[2].IsHealthy = false
	wantTask(t, s, accepted, db.StatusStarted, 1)

	s.electedAt = time.Now().Add(-takeoverGrace)
	s.requeueUnstarted(context.Background())
	dispatch(s)
	wantTask(t, s, unsent, db.StatusStarted, 2)
	report(t, s, accepted, 1, grpcapi.TaskStatus_COMPLETE)
	wantTask(t, s, accepted, db.StatusCompleted, 1)
}

func TestSteppingDownFinishesDispatches(t *testing.T) {
	s := newLeader(t)
	w := join(s, 1, 1)
	s.workers[2].Draining = true
	id := shellTask(t, s)
	sending := make(chan struct{})
	w.onSubmit = func() { close(sending); time.Sleep(300 * time.Millisecond) }
	ctx, stop := context.WithCancel(context.Background())
	s.dispatchTasks(ctx)
	<-sending
	stop()
	waitTimeout(&s.sends, handoverTimeout)
	wantTask(t, s, id, db.StatusStarted, 1)
}

func TestWorkerIsToldToStopTasksThatDontCount(t *testing.T) {
	s := newLeader(t)
	w := join(s, 1, 2)
	cancelled := shellTask(t, s)
	s.workers[2].Draining = true
	// The cancel overtakes the dispatch.
	w.onSubmit = func() {
		_, err := s.CancelTask(context.Background(), &grpcapi.CancelTaskRequest{TaskId: cancelled.String()})
		check(t, err)
	}
	dispatch(s)
	if w.has(cancelled) {
		t.Error("the task runs on although it was cancelled")
	}
	// One this leader gave up on earlier.
	stale := uuid.New()
	w.running[stale.String()] = 3
	w.heartbeat(t, s)
	if w.has(stale) {
		t.Error("the stale attempt still takes a slot")
	}
}

func TestFullWorkerIsNotAskedAgainAtOnce(t *testing.T) {
	s := newLeader(t)
	w := join(s, 1, 1)
	s.workers[2].Draining = true
	w.running[uuid.NewString()] = 1 // the leader doesn't know
	id := shellTask(t, s)
	for range 5 {
		dispatch(s)
	}
	if w.rejected != 1 {
		t.Fatalf("the worker was asked %d times, want 1", w.rejected)
	}
	w.heartbeat(t, s) // stops the stale task
	dispatch(s)
	if !w.has(id) {
		t.Fatal("the task was not dispatched once there was room")
	}
}

func TestResultThatCannotBeStoredYetKeepsTheTask(t *testing.T) {
	s := newLeader(t)
	w := join(s, 1, 1)
	s.workers[2].Draining = true
	id := shellTask(t, s)
	dispatch(s)
	execSQL(t, s, `CREATE FUNCTION down() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION USING ERRCODE = '57P01'; END $$ LANGUAGE plpgsql;
		CREATE TRIGGER down BEFORE UPDATE ON tasks FOR EACH ROW EXECUTE FUNCTION down()`)
	req := &grpcapi.UpdateTaskStatusRequest{TaskId: id.String(), Attempt: 1, Status: grpcapi.TaskStatus_COMPLETE}
	if _, err := s.UpdateTaskStatus(context.Background(), req); err == nil {
		t.Fatal("the report succeeded without the database")
	}
	execSQL(t, s, `DROP TRIGGER down ON tasks`)
	settle(s)
	w.heartbeat(t, s) // the worker is still reporting it
	wantTask(t, s, id, db.StatusStarted, 1)
	report(t, s, id, 1, grpcapi.TaskStatus_COMPLETE)
	wantTask(t, s, id, db.StatusCompleted, 1)
	if n := s.workers[1].inFlight; n != 0 {
		t.Fatalf("%d slots in use, want 0", n)
	}
}

func TestExclusiveLabelsSurviveFailover(t *testing.T) {
	old := newLeader(t)
	gpu := map[string]string{"type.shell": "true", "pool": "gpu"}
	_, err := old.SendHeartbeat(context.Background(), &grpcapi.HeartbeatRequest{WorkerId: 7, Address: "127.0.0.1:7", Slots: 1,
		Labels: gpu, ExclusiveLabels: []string{"pool"}})
	check(t, err)
	s := successor(t, old)
	s.resetState()
	s.rebuild(context.Background())
	if s.chooseWorker(gpu) == nil {
		t.Fatal("the dedicated worker was not restored")
	}
	if w := s.chooseWorker(shell); w != nil {
		t.Fatalf("a plain task goes to dedicated worker %d", w.ID)
	}
}

const saga = `
name: saga
steps:
  - {name: charge, run: "charge", compensate: "refund", retries: 3}
  - {name: other, run: "exit 1", retries: 0}
`

// failSibling starts the saga and fails "other" while "charge" runs.
func failSibling(t *testing.T) (*Server, *fakeWorker, uuid.UUID, uuid.UUID) {
	t.Helper()
	s := newLeader(t)
	w := join(s, 1, 2)
	s.workers[2].Draining = true
	run := startRun(t, s, saga)
	dispatch(s)
	steps := stepsOf(t, s, run)
	charge := *steps["charge"].TaskID
	report(t, s, *steps["other"].TaskID, 1, grpcapi.TaskStatus_FAILED)
	wantRun(t, s, run, db.WorkflowCompensating)
	if w.has(charge) {
		t.Fatal("the worker was not told to stop the other step")
	}
	return s, w, run, charge
}

func TestStepThatFinishesWhileBeingCancelledIsCompensated(t *testing.T) {
	s, _, run, charge := failSibling(t)
	report(t, s, charge, 1, grpcapi.TaskStatus_COMPLETE)
	st := stepsOf(t, s, run)["charge"]
	if st.Status != workflow.StepCompensating || st.CompensationTaskID == nil {
		t.Fatalf("charge is %s with compensation %v, want it refunded", st.Status, st.CompensationTaskID)
	}
	dispatch(s)
	report(t, s, *st.CompensationTaskID, 1, grpcapi.TaskStatus_COMPLETE)
	wantRun(t, s, run, db.WorkflowFailed)
}

func TestCancelledStepEndsWithoutRetriesOrCompensation(t *testing.T) {
	for name, stop := range map[string]func(*testing.T, *Server, uuid.UUID){
		"killed": func(t *testing.T, s *Server, charge uuid.UUID) { report(t, s, charge, 1, grpcapi.TaskStatus_FAILED) },
		"worker died": func(t *testing.T, s *Server, charge uuid.UUID) {
			s.workers[1].LastSeen = time.Now().Add(-time.Hour)
			s.recoverLostTasks(context.Background())
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, _, run, charge := failSibling(t)
			stop(t, s, charge)
			wantTask(t, s, charge, db.StatusCancelled, 1)
			wantRun(t, s, run, db.WorkflowFailed)
			if st := stepsOf(t, s, run)["charge"]; st.Status != workflow.StepCancelled || st.CompensationTaskID != nil {
				t.Fatalf("charge is %s with compensation %v", st.Status, st.CompensationTaskID)
			}
		})
	}
}

func TestLostKillIsSentAgain(t *testing.T) {
	s, w, run, charge := failSibling(t)
	w.running[charge.String()] = 1 // the kill never arrived
	s.reconcile(context.Background(), run)
	if w.has(charge) {
		t.Fatal("the sweep did not send the kill again")
	}
}
