// Package coordinator is the brain of the cluster: it tracks workers through
// heartbeats, dispatches queued tasks to them, handles retries, drives
// workflow DAGs, and fires cron schedules. Several coordinators may run; one
// is elected leader and does all of this, the rest stand by (see leader.go).
package coordinator

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/metrics"
	"github.com/ChinmayNoob/conductor/pkg/task"
	"github.com/ChinmayNoob/conductor/pkg/text"
	"github.com/ChinmayNoob/conductor/pkg/tracing"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// A worker that misses heartbeats for this long is considered dead.
	workerTimeout = 30 * time.Second

	// A worker that couldn't be reached is considered dead sooner, once it
	// has also missed a heartbeat (they are sent every 10 seconds).
	unreachableTimeout = 15 * time.Second

	// Extra time on top of a task's own timeout before a task with no result
	// is considered lost.
	lostTaskGrace = 30 * time.Second

	// A task picked for dispatch that no worker turns out to have after this
	// long is requeued (e.g. the coordinator crashed mid-dispatch).
	unstartedTimeout = 30 * time.Second
	// The same while some worker doesn't list its tasks in heartbeats (it
	// runs an older version), so nobody can tell whether it has the task.
	unstartedTimeoutUnlisted = 5 * time.Minute
	// How long a new leader waits for every worker to say what it runs before
	// it requeues anything: two heartbeats and some.
	takeoverGrace = 25 * time.Second
	// A heartbeat may have been written this long before it arrives. It says
	// nothing about tasks accepted since.
	heartbeatDelay = 6 * time.Second

	// Notifications wake the dispatcher; this is only a safety net.
	maxDispatchSleep = 5 * time.Second
)

type Worker struct {
	ID        uint32
	Address   string
	LastSeen  time.Time
	IsHealthy bool
	Draining  bool
	// Unreachable is set when a dispatch to the worker fails, and cleared by
	// its next heartbeat. It gets no new tasks meanwhile, but one failed call
	// doesn't make the tasks it is running lost.
	Unreachable bool
	// Full is set when the worker turned a task down, so it runs more than the
	// leader knew. It gets no new tasks until its next heartbeat or result.
	Full bool
	// ListsTasks is set once a heartbeat has listed the worker's tasks.
	ListsTasks bool
	Slots      int
	Labels     map[string]string
	// Exclusive holds the labels (some of Labels) a task must require to
	// run here: a dedicated worker.
	Exclusive map[string]string
	inFlight  int
	client    grpcapi.WorkerServiceClient // nil for a process with code, which nobody calls (see code.go)
	conn      grpcapi.Conn
	recorded  time.Time // when a process with code was last written down
}

func (w *Worker) available() bool {
	return w.IsHealthy && !w.Unreachable && !w.Full && !w.Draining && w.client != nil && w.inFlight < w.Slots
}

// accepts reports whether the worker may run a task with these
// requirements: it has every required label, and the task requires its
// exclusive labels.
func (w *Worker) accepts(req map[string]string) bool {
	return db.WorkerMatch{Labels: w.Labels, Exclusive: w.Exclusive}.Accepts(req)
}

func (w *Worker) status() string {
	switch {
	case !w.IsHealthy, w.Unreachable:
		return "unhealthy"
	case w.Draining:
		return "draining"
	}
	return "healthy"
}

// dispatchedTask records which worker runs which attempt of a task, so the
// worker's slot can be freed and its tasks recovered if it dies.
type dispatchedTask struct {
	workerID uint32
	attempt  int
	deadline time.Time
	// acceptedAt is when the worker took the task; zero while it is being sent.
	acceptedAt time.Time
	// started is set once the database says the task has started, reported
	// once its result has arrived.
	started, reported bool
	// For metrics.
	namespace, queue string
	dispatchedAt     time.Time
}

type Options struct {
	// ID and Address identify this coordinator; Address is where callers
	// are redirected when it leads.
	ID      string
	Address string
	// Listen reports notifications from the database (see db.Listen). Without
	// it the leader polls.
	Listen func(ctx context.Context, notified func(channel string)) error
	// Dial connects to workers.
	Dial grpcapi.Dialer
	// PriorityAging raises a waiting task's priority one level per interval.
	PriorityAging time.Duration
	// Retention is how long finished tasks and runs are kept; 0 is forever.
	Retention time.Duration
	// Log is where the coordinator logs; nil is the default logger.
	Log *slog.Logger
}

type Server struct {
	grpcapi.UnimplementedCoordinatorServiceServer

	db   *db.DB
	opts Options
	log  *slog.Logger

	mu           sync.RWMutex
	epoch        int64         // 0 when not leading
	ready        bool          // leading, and the state in memory is complete
	electedAt    time.Time     // when this coordinator last became leader
	fencedOut    chan struct{} // closed when a fenced write finds a newer leader
	leaderAddr   string        // the current leader, for redirects
	workers      map[uint32]*Worker
	inFlight     map[uuid.UUID]dispatchedTask
	lastWorkerID uint32

	sends  sync.WaitGroup // dispatches in progress
	writer taskWriter
	// reconciling lets calls about the same workflow run share a pass.
	reconciling rounds
	wake        chan struct{}
	wakeSched   chan struct{}
	wakeHooks   chan struct{}
	wakeWait    chan struct{}
	leading     context.Context // ends when this coordinator stops leading
	codeWaiters []*codeWaiter   // requests that wait for a turn of code
}

// NewServer creates a coordinator. Call Run to campaign and, once elected,
// dispatch.
func NewServer(database *db.DB, opts Options) *Server {
	s := &Server{
		db:        database,
		opts:      opts,
		log:       cmp.Or(opts.Log, slog.Default()),
		workers:   make(map[uint32]*Worker),
		inFlight:  make(map[uuid.UUID]dispatchedTask),
		wake:      make(chan struct{}, 1),
		wakeSched: make(chan struct{}, 1),
		wakeHooks: make(chan struct{}, 1),
		wakeWait:  make(chan struct{}, 1),
	}
	s.writer.s = s
	return s
}

// Run campaigns for leadership and leads whenever elected, until ctx ends.
func (s *Server) Run(ctx context.Context) {
	go func() {
		// Not at the same moment, or both reach for the one open connection.
		if sleep(ctx, loopStagger) {
			s.presenceLoop(ctx)
		}
	}()
	s.campaign(ctx)
	s.log.Info("Coordinator stopped")
}

func (s *Server) recoveryLoop(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for rouse(ctx, ticker.C, nil) {
		s.recoverLostTasks(ctx)
		s.requeueUnstarted(ctx)
	}
}

// requeueUnstarted puts back tasks that were picked but that no worker has.
// They are left by a leader that died between picking a task and recording
// that a worker accepted it. If a worker did accept one, it says so in its
// heartbeat (see syncTasks), so a new leader first gives them time to.
func (s *Server) requeueUnstarted(ctx context.Context) {
	timeout := unstartedTimeout
	s.mu.RLock()
	settling := time.Since(s.electedAt) < takeoverGrace
	for _, w := range s.workers {
		if w.IsHealthy && !w.ListsTasks {
			timeout = unstartedTimeoutUnlisted
		}
	}
	s.mu.RUnlock()
	if settling {
		return
	}
	tasks, err := s.db.ListUnstartedTasks(ctx, timeout)
	if err != nil {
		if ctx.Err() == nil {
			s.log.Error("Failed to list unstarted tasks", "error", err)
		}
		return
	}
	requeued := 0
	for _, t := range tasks {
		if _, ok := s.tracked(t.ID, t.Attempt); ok {
			continue // a worker has it; only writing that down failed
		}
		s.requeueTask(ctx, t.ID, t.Attempt)
		requeued++
	}
	if requeued > 0 {
		s.log.Warn("Requeued tasks no worker has", "count", requeued)
		s.wakeDispatcher()
	}
}

// compareIDs orders tasks. Going through them in the same order every time
// makes a run of the simulation repeat (see test/sim).
func compareIDs(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) }

type lostTask struct {
	attempt int
	reason  string
}

// loseTasks fails attempts that will never report. One that can't be recorded
// stays tracked, so the next round tries again.
func (s *Server) loseTasks(ctx context.Context, lost map[uuid.UUID]lostTask) {
	for _, taskID := range slices.SortedFunc(maps.Keys(lost), compareIDs) {
		l := lost[taskID]
		s.log.Warn("Task lost", "task_id", taskID, "attempt", l.attempt, "reason", l.reason)
		d, _ := s.tracked(taskID, l.attempt)
		if _, err := s.failTask(ctx, taskID, l.attempt, d, "", "task lost: "+l.reason, nil, retryAdvice{}); err != nil {
			s.log.Error("Failed to recover lost task", "task_id", taskID, "error", err)
			continue
		}
		s.releaseTask(taskID, l.attempt)
		metrics.TasksLost.Inc()
	}
	if len(lost) > 0 {
		s.wakeDispatcher()
	}
}

// recoverLostTasks marks workers that stopped heartbeating as unhealthy and
// fails the tasks they were running, along with any task that ran far past its
// timeout without a result. Failing them sends them through the normal retry
// (or workflow compensation) path instead of leaving them stuck forever.
func (s *Server) recoverLostTasks(ctx context.Context) {
	now := time.Now()
	lost := make(map[uuid.UUID]lostTask)
	var died []uint32

	s.mu.Lock()
	for id, worker := range s.workers {
		timeout := workerTimeout
		if worker.Unreachable {
			timeout = unreachableTimeout
		}
		if worker.IsHealthy && now.Sub(worker.LastSeen) > timeout {
			s.log.Warn("Worker missed heartbeats, marking unhealthy", "worker_id", id)
			worker.IsHealthy = false
			died = append(died, id)
		}
	}
	for taskID, t := range s.inFlight {
		if w, ok := s.workers[t.workerID]; !ok || !w.IsHealthy {
			lost[taskID] = lostTask{t.attempt, fmt.Sprintf("worker %d became unhealthy", t.workerID)}
		} else if now.After(t.deadline) {
			// The task itself is recovered from the database below; here we
			// only free the worker's slot.
			s.releaseTaskLocked(taskID)
		}
	}
	s.mu.Unlock()

	slices.Sort(died)
	for _, id := range died {
		if err := s.db.SetWorkerStatus(ctx, int64(id), "unhealthy"); err != nil {
			s.log.Warn("Failed to record worker status", "worker_id", id, "error", err)
		}
	}

	// Catches tasks the in-memory bookkeeping doesn't know about, e.g. ones
	// running on a worker that died while another coordinator led.
	overdue, err := s.db.ListOverdueTasks(ctx, lostTaskGrace)
	if err != nil && ctx.Err() == nil {
		s.log.Error("Failed to list overdue tasks", "error", err)
	}
	for _, t := range overdue {
		if _, ok := lost[t.ID]; !ok {
			lost[t.ID] = lostTask{t.Attempt, "no result reported within the task timeout"}
		}
	}
	s.findOrphanedTurns(ctx, lost)

	s.loseTasks(ctx, lost)
	s.forgetCode(died)
}

// dispatchLoop hands out tasks whenever something may have become runnable:
// a notification, a worker freeing up, or the next delayed task coming due.
func (s *Server) dispatchLoop(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()

	for rouse(ctx, timer.C, s.wake) {
		drain(s.wake)
		began := time.Now()
		s.dispatchTasks(ctx)

		// Sleep until the next delayed task (or retry) is due. One that came
		// due since the round began may have been too late for it: then there
		// is another round at once.
		wait := maxDispatchSleep
		if next, err := s.db.NextTaskDue(ctx, time.Since(began)); err == nil && next != nil {
			wait = min(max(*next, 10*time.Millisecond), maxDispatchSleep)
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(wait)
	}
}

// drain takes back a wake-up that hasn't been noticed yet, right before the
// work it asks for is done anyway.
func drain(wake chan struct{}) {
	select {
	case <-wake:
	default:
	}
}

// wakeDispatcher runs a dispatch round now.
func (s *Server) wakeDispatcher() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// wakeScheduler checks schedules now.
func (s *Server) wakeScheduler() {
	select {
	case s.wakeSched <- struct{}{}:
	default:
	}
}

// wakeWebhooks looks for stored webhook events now.
func (s *Server) wakeWebhooks() {
	select {
	case s.wakeHooks <- struct{}{}:
	default:
	}
}

// wakeWaits looks again at when the next wait ends.
func (s *Server) wakeWaits() {
	select {
	case s.wakeWait <- struct{}{}:
	default:
	}
}

// maxBatch caps how many tasks one pick query claims.
const maxBatch = 64

// dispatchTasks hands out queued tasks until the queue is empty or no free
// worker can run what's left. Each round claims a batch sized to the free
// slots in one query and sends the tasks to their workers in the background:
// slots are reserved before sending, so the next round can start at once.
func (s *Server) dispatchTasks(ctx context.Context) {
	for ctx.Err() == nil {
		// Only claim tasks some free worker can run, so tasks aren't picked
		// just to be put back.
		kinds, free := s.freeCapacity()
		if free == 0 {
			return
		}
		want := min(free, maxBatch)
		var tasks []*db.Task
		err := s.fencedStmt(ctx, func(q *db.DB) error {
			var err error
			tasks, err = q.PickTasks(ctx, db.PickOptions{Workers: kinds}, want)
			return err
		})
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, errNotLeader) {
				s.log.Error("Failed to pick tasks", "error", err)
			}
			return
		}

		for _, t := range tasks {
			if t.PickedAt != nil {
				metrics.DispatchLatency.Observe(t.PickedAt.Sub(latest(t.CreatedAt, t.ScheduledAt)).Seconds())
			}
			worker := s.chooseWorker(t.Requirements)
			if worker == nil {
				// No free worker has its labels (another task in the batch
				// took the last matching slot).
				s.requeueTask(ctx, t.ID, t.Attempt)
				continue
			}
			// Reserve the slot now so the next task sees it taken.
			s.trackTask(t, worker)
			s.sends.Add(1)
			go func() {
				defer s.sends.Done()
				// Not cut short when the leader steps down: whether the worker
				// took the task has to be written down (see lead).
				s.sendTask(context.WithoutCancel(ctx), worker, t)
			}()
		}
		if len(tasks) < want {
			return
		}
	}
}

// freeCapacity returns the distinct kinds (labels and exclusive labels) of
// workers with a free slot, and the total number of free slots.
func (s *Server) freeCapacity() ([]db.WorkerMatch, int) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	seen := make(map[string]bool)
	var kinds []db.WorkerMatch
	free := 0
	for _, w := range s.workers {
		if !w.available() {
			continue
		}
		free += w.Slots - w.inFlight
		key := labelKey(w.Labels) + "\x01" + labelKey(w.Exclusive)
		if !seen[key] {
			seen[key] = true
			kinds = append(kinds, db.WorkerMatch{Labels: w.Labels, Exclusive: w.Exclusive})
		}
	}
	return kinds, free
}

func labelKey(labels map[string]string) string {
	keys := slices.Sorted(maps.Keys(labels))
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k + "=" + labels[k] + "\x00")
	}
	return b.String()
}

// chooseWorker picks the next free worker that has the required labels,
// going round-robin in worker ID order.
func (s *Server) chooseWorker(req map[string]string) *Worker {
	s.mu.Lock()
	defer s.mu.Unlock()

	var ids []uint32
	for id, w := range s.workers {
		if w.available() && w.accepts(req) {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	slices.Sort(ids)

	next := ids[0]
	for _, id := range ids {
		if id > s.lastWorkerID {
			next = id
			break
		}
	}
	s.lastWorkerID = next
	return s.workers[next]
}

// sendTask hands a claimed task to its worker. The caller has already
// reserved the worker's slot with trackTask; on failure the slot is freed and
// the task requeued.
func (s *Server) sendTask(ctx context.Context, worker *Worker, t *db.Task) {
	log := s.log.With("task_id", t.ID, "worker_id", worker.ID, "attempt", t.Attempt)
	log.Debug("Dispatching task", "priority", t.Priority)

	// Continue the submitter's trace; the worker's run span follows.
	ctx, span := tracing.Start(tracing.WithTraceParent(ctx, t.TraceParent), "dispatch",
		trace.WithAttributes(attribute.String("conductor.task_id", t.ID.String()),
			attribute.Int("conductor.attempt", t.Attempt), attribute.Int64("conductor.worker_id", int64(worker.ID)),
			attribute.String("conductor.queue", t.Queue)))
	defer span.End()

	rpcCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	files, err := s.filesFor(rpcCtx, t)
	if err != nil {
		log.Warn("Can't get a task's files", "error", err)
		var missing noFilesError
		if errors.As(err, &missing) { // for every attempt
			d, _ := s.tracked(t.ID, t.Attempt)
			_, err = s.failTask(context.WithoutCancel(ctx), t.ID, t.Attempt, d, "", missing.Error(), nil, retryAdvice{permanent: true})
			if err != nil {
				log.Error("Failed to update task status", "error", err)
			}
		}
		s.releaseTask(t.ID, t.Attempt)
		if err != nil {
			s.requeueTask(ctx, t.ID, t.Attempt)
			return // the database has trouble: no need to hurry
		}
		s.wakeDispatcher()
		return
	}

	resp, err := worker.client.SubmitTask(rpcCtx, &grpcapi.TaskRequest{
		TaskId:         t.ID.String(),
		Type:           t.Type,
		Data:           t.Data,
		SpecJson:       t.Spec,
		Env:            t.Env,
		TimeoutSeconds: int32(t.TimeoutSeconds),
		RetryCount:     int32(t.RetryCount),
		Attempt:        int32(t.Attempt),
		Files:          files,
	})

	if err != nil {
		log.Warn("Failed to dispatch task, skipping worker until its next heartbeat", "error", err)
		metrics.DispatchRejected.Inc()
		s.releaseTask(t.ID, t.Attempt)
		s.requeueTask(ctx, t.ID, t.Attempt)
		s.mu.Lock()
		worker.Unreachable = true
		s.mu.Unlock()
		s.wakeDispatcher()
		return
	}
	if !resp.Success {
		log.Info("Worker rejected task", "reason", resp.Message)
		metrics.DispatchRejected.Inc()
		s.releaseTask(t.ID, t.Attempt)
		s.requeueTask(ctx, t.ID, t.Attempt)
		s.mu.Lock()
		worker.Full = true
		s.mu.Unlock()
		s.wakeDispatcher()
		return
	}

	// The worker has the task: record it as started. A result may already
	// have arrived for a fast task, in which case this changes nothing.
	s.updateTracked(t.ID, t.Attempt, func(d *dispatchedTask) { d.acceptedAt = time.Now() })
	started, err := s.writer.started(db.StartReport{ID: t.ID, Attempt: t.Attempt, WorkerID: int64(worker.ID)})
	switch {
	case errors.Is(err, errNotLeader) || errors.Is(err, db.ErrFenced):
	case err != nil:
		// The worker's heartbeats list the task until this is recorded.
		log.Warn("Failed to mark task started", "error", err)
	case started:
		s.updateTracked(t.ID, t.Attempt, func(d *dispatchedTask) { d.started = true })
	default:
		// Usually its result is already in. If not, the task was cancelled
		// while it was on its way to the worker.
		if d, ok := s.tracked(t.ID, t.Attempt); ok && !d.reported {
			s.killOnWorker(ctx, t.ID)
		}
	}
	metrics.TasksDispatched.WithLabelValues(t.Namespace, t.Queue).Inc()
	log.Info("Task dispatched")
}

// requeueTask puts back a task whose dispatch failed. It does nothing if the
// task has moved on to a later attempt.
func (s *Server) requeueTask(ctx context.Context, taskID uuid.UUID, attempt int) {
	ctx = context.WithoutCancel(ctx)
	var cancelled db.TaskResult
	err := s.fenced(ctx, func(tx *db.DB) error {
		var err error
		cancelled, err = tx.RequeueTask(ctx, taskID, attempt)
		return err
	})
	if err != nil {
		s.log.Error("Failed to requeue task", "task_id", taskID, "error", err)
	} else if cancelled.Updated {
		s.afterTask(ctx, cancelled)
	}
}

func (s *Server) trackTask(t *db.Task, worker *Worker) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Free the slot of an earlier attempt that is still tracked, or it would
	// leak: its own report no longer matches.
	s.releaseTaskLocked(t.ID)
	now := time.Now()
	s.inFlight[t.ID] = dispatchedTask{
		workerID:     worker.ID,
		attempt:      t.Attempt,
		deadline:     now.Add(time.Duration(t.TimeoutSeconds)*time.Second + lostTaskGrace),
		namespace:    t.Namespace,
		queue:        t.Queue,
		dispatchedAt: now,
	}
	worker.inFlight++
}

func latest(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// releaseTask frees the worker slot held by an attempt of a task and returns
// what was tracked about it. It is a no-op (returning the zero value) if that
// attempt isn't tracked: a late report from an earlier attempt must not free
// the slot of the one running now.
func (s *Server) releaseTask(taskID uuid.UUID, attempt int) dispatchedTask {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.inFlight[taskID]; ok && t.attempt != attempt {
		return dispatchedTask{}
	}
	return s.releaseTaskLocked(taskID)
}

func (s *Server) releaseTaskLocked(taskID uuid.UUID) dispatchedTask {
	t, ok := s.inFlight[taskID]
	if !ok {
		return dispatchedTask{}
	}
	delete(s.inFlight, taskID)
	if w, ok := s.workers[t.workerID]; ok {
		w.Full = false
		w.inFlight = max(w.inFlight-1, 0)
	}
	return t
}

// tracked returns what is known about an attempt that was dispatched and
// hasn't finished.
func (s *Server) tracked(taskID uuid.UUID, attempt int) (dispatchedTask, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.inFlight[taskID]
	if !ok || t.attempt != attempt {
		return dispatchedTask{}, false
	}
	return t, true
}

// updateTracked changes what is known about an attempt, if it is tracked, and
// returns it.
func (s *Server) updateTracked(taskID uuid.UUID, attempt int, change func(*dispatchedTask)) dispatchedTask {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.inFlight[taskID]
	if !ok || t.attempt != attempt {
		return dispatchedTask{}
	}
	change(&t)
	s.inFlight[taskID] = t
	return t
}

// observeResult records a task attempt's outcome.
func observeResult(d dispatchedTask, result string) {
	metrics.TaskResults.WithLabelValues(d.namespace, d.queue, result).Inc()
	if !d.dispatchedAt.IsZero() {
		metrics.TaskRunTime.Observe(time.Since(d.dispatchedAt).Seconds())
	}
}

// --- Task submission and cancellation ---

func namespaceOf(ns string) string {
	if ns == "" {
		return "default"
	}
	return ns
}

// checkNamespace returns the namespace, or a gRPC error if it doesn't exist
// or is over its pending-task quota.
func (s *Server) checkNamespace(ctx context.Context, name string, adding bool) (*db.Namespace, error) {
	ns, err := s.db.GetNamespace(ctx, name)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to load namespace")
	}
	if ns == nil {
		return nil, status.Errorf(codes.NotFound, "namespace %q does not exist", name)
	}
	if adding && ns.MaxPendingTasks != nil {
		n, err := s.db.CountPendingTasks(ctx, name)
		if err != nil {
			return nil, status.Error(codes.Internal, "failed to count pending tasks")
		}
		if n >= *ns.MaxPendingTasks {
			return nil, status.Errorf(codes.ResourceExhausted,
				"namespace %q has %d pending tasks, its limit", name, n)
		}
	}
	return ns, nil
}

func (s *Server) SubmitTask(ctx context.Context, req *grpcapi.ClientTaskRequest) (*grpcapi.ClientTaskResponse, error) {
	ns := namespaceOf(req.Namespace)
	if _, err := s.checkNamespace(ctx, ns, true); err != nil {
		return nil, err
	}

	var tmpl task.Template
	if err := json.Unmarshal(req.TemplateJson, &tmpl); err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid task: "+err.Error())
	}
	n, err := tmpl.NewTask(ns)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if req.ScheduledAt > 0 {
		n.ScheduledAt = time.Unix(req.ScheduledAt, 0).UTC()
	}
	n.IdempotencyKey = req.IdempotencyKey
	n.TraceParent = tracing.TraceParent(ctx)
	if n.Type == workflow.TypeLLM {
		if msg, err := s.llmBudgetError(ctx, s.db, ns); err != nil {
			return nil, status.Error(codes.Internal, "failed to check the namespace's model budget")
		} else if msg != "" {
			return nil, status.Error(codes.ResourceExhausted, msg)
		}
	}

	t, created, err := s.db.CreateTask(ctx, n)
	if err != nil {
		s.log.Error("Failed to create task", "error", err)
		return nil, status.Error(codes.Internal, "failed to create task")
	}
	if created {
		s.log.Info("Task created", "task_id", t.ID, "namespace", ns, "queue", t.Queue, "type", t.Type)
		s.wakeDispatcher()
	}
	return &grpcapi.ClientTaskResponse{TaskId: t.ID.String(), Created: created}, nil
}

// CancelTask cancels a task. A queued task is simply never dispatched; a
// running one is killed on its worker. A workflow step's task is asked to
// stop, and counts as cancelled once its worker says it did.
func (s *Server) CancelTask(ctx context.Context, req *grpcapi.CancelTaskRequest) (*grpcapi.CancelTaskResponse, error) {
	taskID, err := uuid.Parse(req.TaskId)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid task ID")
	}
	t, err := s.db.GetTask(ctx, taskID)
	if err != nil {
		return nil, status.Error(codes.Internal, "failed to look up task")
	}
	if t == nil || t.Namespace != namespaceOf(req.Namespace) {
		return nil, status.Error(codes.NotFound, "task not found")
	}
	if t.Type == workflow.TypeCode {
		return nil, status.Error(codes.FailedPrecondition, "this task is a turn of a workflow that is code: cancel the run instead")
	}

	var before *db.Task
	err = s.fenced(ctx, func(tx *db.DB) error {
		var err error
		if t.WorkflowID != nil && t.AgentRunID == nil {
			before, err = tx.RequestTaskCancel(ctx, taskID)
		} else {
			before, err = tx.CancelTask(ctx, taskID)
		}
		return err
	})
	if err != nil {
		s.log.Error("Failed to cancel task", "task_id", taskID, "error", err)
		return nil, status.Error(codes.Internal, "failed to cancel task")
	}
	if before == nil {
		return &grpcapi.CancelTaskResponse{Cancelled: false}, nil // already finished
	}

	s.log.Info("Task cancelled", "task_id", taskID, "was", before.Status)
	if before.PickedAt != nil {
		s.killOnWorker(ctx, taskID)
	}
	if before.WorkflowID != nil {
		s.reconcile(context.WithoutCancel(ctx), *before.WorkflowID)
	}
	return &grpcapi.CancelTaskResponse{Cancelled: true}, nil
}

// killOnWorker asks the worker running a task to kill it. Its slot is freed
// when the worker reports the (now ignored) result.
func (s *Server) killOnWorker(ctx context.Context, taskID uuid.UUID) {
	s.mu.RLock()
	t, ok := s.inFlight[taskID]
	var w *Worker
	if ok {
		w = s.workers[t.workerID]
	}
	s.mu.RUnlock()
	if w != nil {
		s.killAttempt(ctx, w.ID, taskID, t.attempt)
	}
}

func (s *Server) killAttempt(ctx context.Context, workerID uint32, taskID uuid.UUID, attempt int) {
	s.mu.RLock()
	w := s.workers[workerID]
	s.mu.RUnlock()
	if w == nil || w.client == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := w.client.CancelTask(ctx, &grpcapi.CancelTaskRequest{TaskId: taskID.String(), Attempt: int32(attempt)}); err != nil {
		s.log.Warn("Failed to cancel task on worker", "task_id", taskID, "worker_id", w.ID, "error", err)
	}
}

// GetTaskOutput returns a running attempt's output so far, read from the
// worker running it. It reports running=false when this leader doesn't know
// the attempt as running; the caller then reads the stored output.
func (s *Server) GetTaskOutput(ctx context.Context, req *grpcapi.TaskOutputRequest) (*grpcapi.TaskOutputResponse, error) {
	taskID, err := uuid.Parse(req.TaskId)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid task ID")
	}
	s.mu.RLock()
	var w *Worker
	if d, ok := s.inFlight[taskID]; ok && d.attempt == int(req.Attempt) {
		w = s.workers[d.workerID]
	}
	s.mu.RUnlock()
	if w == nil || w.client == nil {
		return &grpcapi.TaskOutputResponse{NextOffset: req.Offset}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := w.client.GetTaskOutput(ctx, req)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "the worker running the task is unreachable")
	}
	return resp, nil
}

// --- Worker-facing RPCs ---

func (s *Server) SendHeartbeat(ctx context.Context, req *grpcapi.HeartbeatRequest) (*grpcapi.HeartbeatResponse, error) {
	s.mu.Lock()
	worker, exists := s.workers[req.WorkerId]
	if exists && worker.client == nil {
		s.mu.Unlock()
		return nil, status.Error(codes.AlreadyExists, "a process with code has this worker ID")
	}
	if !exists || worker.Address != req.Address {
		conn, err := s.opts.Dial(req.Address)
		if err != nil {
			s.mu.Unlock()
			s.log.Error("Failed to connect to worker", "worker_id", req.WorkerId, "address", req.Address, "error", err)
			return nil, status.Error(codes.InvalidArgument, "invalid worker address")
		}
		if exists {
			worker.conn.Close()
			worker.conn, worker.client, worker.Address = conn, grpcapi.NewWorkerServiceClient(conn), req.Address
		} else {
			worker = &Worker{
				ID:      req.WorkerId,
				Address: req.Address,
				client:  grpcapi.NewWorkerServiceClient(conn),
				conn:    conn,
			}
			s.workers[req.WorkerId] = worker
		}
		s.log.Info("Worker registered", "worker_id", req.WorkerId, "address", req.Address,
			"slots", req.Slots, "labels", req.Labels)
	}

	if req.Draining && !worker.Draining {
		s.log.Info("Worker is draining", "worker_id", req.WorkerId)
	}
	becameAvailable := !worker.available()
	worker.LastSeen = time.Now()
	worker.IsHealthy = true
	worker.Unreachable, worker.Full = false, false
	worker.ListsTasks = req.ListsTasks
	worker.Draining = req.Draining
	worker.Slots = max(int(req.Slots), 1)
	worker.Labels = req.Labels
	worker.Exclusive = nil
	for _, k := range req.ExclusiveLabels {
		if worker.Exclusive == nil {
			worker.Exclusive = make(map[string]string)
		}
		worker.Exclusive[k] = req.Labels[k]
	}
	becameAvailable = becameAvailable && worker.available()
	record := db.WorkerRecord{
		ID: int64(worker.ID), Address: worker.Address, Labels: worker.Labels,
		Slots: worker.Slots, Running: int(req.Running), Status: worker.status(), Exclusive: worker.Exclusive,
	}
	s.mu.Unlock()

	if err := s.db.UpsertWorker(ctx, record); err != nil {
		s.log.Warn("Failed to record worker", "worker_id", req.WorkerId, "error", err)
	}
	if req.ListsTasks {
		s.syncTasks(context.WithoutCancel(ctx), req.WorkerId, req.Tasks)
	}
	if becameAvailable {
		s.wakeDispatcher()
	}
	return &grpcapi.HeartbeatResponse{Acknowledged: true}, nil
}

// syncTasks compares the tasks a worker says it has with the ones dispatched
// to it, and settles the differences.
func (s *Server) syncTasks(ctx context.Context, workerID uint32, tasks []*grpcapi.HeldTask) {
	type held struct {
		id      uuid.UUID
		attempt int
	}
	has := make(map[held]bool, len(tasks))
	for _, t := range tasks {
		if id, err := uuid.Parse(t.TaskId); err == nil {
			has[held{id, int(t.Attempt)}] = true
		}
	}

	lost := make(map[uuid.UUID]lostTask)
	var unknown []held
	settled := func(d dispatchedTask) bool {
		return !d.acceptedAt.IsZero() && time.Since(d.acceptedAt) > heartbeatDelay && !d.reported
	}
	s.mu.RLock()
	for id, d := range s.inFlight {
		if d.workerID == workerID && settled(d) && !has[held{id, d.attempt}] {
			lost[id] = lostTask{d.attempt, fmt.Sprintf("worker %d no longer has it; it may have restarted", workerID)}
		}
	}
	for h := range has {
		if d, ok := s.inFlight[h.id]; !ok || d.attempt != h.attempt || (settled(d) && !d.started) {
			unknown = append(unknown, h)
		}
	}
	s.mu.RUnlock()

	slices.SortFunc(unknown, func(a, b held) int { return compareIDs(a.id, b.id) })
	s.loseTasks(ctx, lost)
	for _, h := range unknown {
		var t *db.DispatchedTask
		err := s.fencedStmt(ctx, func(q *db.DB) error {
			var err error
			t, err = q.AdoptTask(ctx, h.id, h.attempt, int64(workerID))
			return err
		})
		switch {
		case err != nil:
			s.log.Warn("Failed to take over a running task", "task_id", h.id, "worker_id", workerID, "error", err)
		case t != nil:
			s.log.Info("Took over a running task", "task_id", h.id, "worker_id", workerID, "attempt", h.attempt)
			s.trackRunning(*t)
		default:
			// It was cancelled, or was given up on and retried: its result
			// would be ignored, so free the slot. (If it just finished, this
			// does nothing.)
			s.killAttempt(ctx, workerID, h.id, h.attempt)
		}
	}
}

// trackRunning tracks a task that the database says is running.
func (s *Server) trackRunning(t db.DispatchedTask) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.workers[uint32(*t.WorkerID)]
	if !ok {
		return false
	}
	s.releaseTaskLocked(t.ID)
	s.inFlight[t.ID] = dispatchedTask{
		workerID:   w.ID,
		attempt:    t.Attempt,
		deadline:   t.StartedAt.Add(time.Duration(t.TimeoutSeconds)*time.Second + lostTaskGrace),
		acceptedAt: time.Now(),
		started:    true,
		namespace:  t.Namespace,
		queue:      t.Queue,
	}
	w.inFlight++
	return true
}

// UpdateTaskStatus handles task status updates from workers. Reports for
// any attempt other than the task's current one are ignored.
func (s *Server) UpdateTaskStatus(ctx context.Context, req *grpcapi.UpdateTaskStatusRequest) (*grpcapi.UpdateTaskStatusResponse, error) {
	taskID, err := uuid.Parse(req.TaskId)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid task ID")
	}
	// Finish state transitions even if the worker's RPC deadline passes.
	ctx = context.WithoutCancel(ctx)
	attempt := int(req.Attempt)
	log := s.log.With("task_id", taskID, "attempt", attempt)
	// Workers clean what they report; older ones may still send NULs.
	req.Output, req.ErrorMessage, req.Outputs = text.Clean(req.Output), text.Clean(req.ErrorMessage), text.CleanMap(req.Outputs)

	if u := req.LlmUsage; u != nil && (u.InputTokens > 0 || u.OutputTokens > 0) {
		// Fact-driven, so not fenced: the tokens were spent whatever happens
		// to the report, even for a stale attempt.
		if err := s.db.RecordUsage(ctx, taskID, db.LLMUsage{
			Model: u.Model, InputTokens: u.InputTokens, OutputTokens: u.OutputTokens, CostUSD: u.CostUsd,
		}); err != nil {
			log.Warn("Failed to record model usage", "error", err)
		}
		metrics.LLMTokens.WithLabelValues(u.Model, "input").Add(float64(u.InputTokens))
		metrics.LLMTokens.WithLabelValues(u.Model, "output").Add(float64(u.OutputTokens))
		metrics.LLMCost.WithLabelValues(u.Model).Add(u.CostUsd)
	}

	// The attempt stays tracked until its result is stored: if that fails, the
	// worker reports again.
	d := s.updateTracked(taskID, attempt, func(d *dispatchedTask) { d.reported = true })
	shouldRetry := false
	switch req.Status {
	case grpcapi.TaskStatus_STARTED:
		// The coordinator marks tasks started when a worker accepts them;
		// workers before Phase 3 also report it. Nothing to do.

	case grpcapi.TaskStatus_COMPLETE:
		var r db.TaskResult
		report := db.CompleteReport{
			ID: taskID, Attempt: attempt, WorkerID: int64(d.workerID), Output: req.Output, Outputs: req.Outputs,
		}
		if run := s.sandboxRunOf(req); run != nil {
			r, err = s.completeSandbox(ctx, report, run)
		} else {
			r, err = s.writer.completed(report)
		}
		if err == nil {
			s.releaseTask(taskID, attempt)
			if r.Updated {
				observeResult(d, "completed")
				log.Info("Task completed")
				s.afterTask(ctx, r)
			} else {
				observeResult(d, "stale")
				log.Info("Ignoring COMPLETE report: not the current attempt")
			}
		}
		s.wakeDispatcher()

	case grpcapi.TaskStatus_FAILED:
		advice := retryAdvice{after: time.Duration(req.RetryAfterSeconds) * time.Second, permanent: req.Permanent}
		shouldRetry, err = s.failTask(ctx, taskID, attempt, d, req.Output, req.ErrorMessage, s.sandboxRunOf(req), advice)
		if err == nil {
			s.releaseTask(taskID, attempt)
		}
		s.wakeDispatcher()

	default:
		return nil, status.Errorf(codes.InvalidArgument, "unexpected status %v", req.Status)
	}

	if err != nil {
		log.Error("Failed to update task status", "error", err)
		s.updateTracked(taskID, attempt, func(d *dispatchedTask) { d.reported = false })
		if db.IsRefused(err) {
			return nil, status.Error(codes.InvalidArgument, "the result can't be stored")
		}
		return nil, status.Error(codes.Unavailable, "failed to update task status; retry")
	}
	return &grpcapi.UpdateTaskStatusResponse{ShouldRetry: shouldRetry}, nil
}

// failTask records a failed attempt. The task is requeued if it has retries
// left; otherwise it is marked FAILED and its workflow, if any, advances
// (which starts compensation). It returns whether the task will be retried.
func (s *Server) failTask(ctx context.Context, taskID uuid.UUID, attempt int, d dispatchedTask, output, errMsg string, run *sandboxRun, advice retryAdvice) (bool, error) {
	log := s.log.With("task_id", taskID, "attempt", attempt)

	var retrying bool
	var r db.TaskResult
	err := s.fenced(ctx, func(tx *db.DB) error {
		var err error
		if !advice.permanent {
			if retrying, err = tx.RetryTaskAfter(ctx, taskID, attempt, output, errMsg, advice.after); err != nil || retrying {
				return err
			}
		}
		r, err = tx.MarkTaskFailed(ctx, taskID, attempt, int64(d.workerID), output, errMsg)
		if err != nil || run == nil || !r.Updated {
			return err
		}
		return tx.SaveSandboxRun(ctx, taskID, attempt, run.result, run.files)
	})
	if err != nil {
		return false, err
	}
	if retrying {
		observeResult(d, "retried")
		log.Warn("Task failed, will retry", "error", errMsg, "min_delay", advice.after)
		return true, nil
	}
	if !r.Updated {
		observeResult(d, "stale")
		log.Info("Ignoring failure: not the current attempt")
		return false, nil
	}
	if r.Status == db.StatusCancelled {
		observeResult(d, "cancelled")
		log.Info("Task stopped after its cancellation")
	} else {
		observeResult(d, "failed")
		log.Error("Task failed permanently", "error", errMsg)
	}
	s.afterTask(ctx, r)
	return false, nil
}

// retryAdvice is the worker's view of a failure: wait at least after before
// retrying (a provider's Retry-After), or don't retry at all.
type retryAdvice struct {
	after     time.Duration
	permanent bool
}

// llmBudgetError explains why a namespace may not start another llm task
// today, or returns "".
func (s *Server) llmBudgetError(ctx context.Context, q *db.DB, namespace string) (string, error) {
	n, err := q.GetNamespace(ctx, namespace)
	if err != nil || n == nil || (n.MaxLLMTokensPerDay == nil && n.MaxLLMCostPerDay == nil) {
		return "", err
	}
	now := time.Now().UTC()
	spend, err := q.NamespaceSpend(ctx, namespace, time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC))
	if err != nil {
		return "", err
	}
	switch {
	case n.MaxLLMTokensPerDay != nil && spend.Tokens >= *n.MaxLLMTokensPerDay:
		return fmt.Sprintf("namespace %s has used its daily model budget (%d of %d tokens)",
			namespace, spend.Tokens, *n.MaxLLMTokensPerDay), nil
	case n.MaxLLMCostPerDay != nil && spend.CostUSD >= *n.MaxLLMCostPerDay:
		return fmt.Sprintf("namespace %s has used its daily model budget ($%.4f of $%.4f)",
			namespace, spend.CostUSD, *n.MaxLLMCostPerDay), nil
	}
	return "", nil
}

// afterTask moves on whatever a finished task belonged to: an agent run
// (which reconciles its workflow when it ends) or a workflow run.
func (s *Server) afterTask(ctx context.Context, r db.TaskResult) {
	switch {
	case r.AgentRunID != nil:
		s.advanceAgent(ctx, *r.AgentRunID)
	case r.WorkflowID != nil:
		s.reconcile(ctx, *r.WorkflowID)
	}
}
