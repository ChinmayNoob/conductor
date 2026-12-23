package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/metrics"
	"github.com/ChinmayNoob/conductor/pkg/task"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Workflows as code (docs/adr/0007-workflows-as-code.md).
//
// The function of such a workflow runs in somebody's process, in turns. A turn
// is a task like any other, except that no worker is sent it: a process asks
// for one, through the API. Otherwise the process is a worker. It is in the
// same registry, says what it has with every request, and when it falls
// silent its turns are lost like the tasks of a dead worker.

const (
	// codeAddress begins the address of a worker that is a process with code.
	// Nobody can call it: it calls.
	codeAddress = "code://"
	// maxCodePoll is how long a process may be kept waiting for a turn. It
	// counts as alive meanwhile, so it is well below workerTimeout.
	maxCodePoll = 20 * time.Second
	// How often a waiting request looks for turns that nobody told it of.
	codePollCheck = 5 * time.Second
	// A process whose connection closed, and that doesn't ask again within
	// this time, is dead. One that is alive asks again at once.
	codeGoneAfter = 3 * time.Second
	// How often a process that keeps asking is written down as seen.
	codeRecordInterval = 5 * time.Second
)

// codeWaiter is a request that waits for a turn.
type codeWaiter struct {
	worker uint32
	serves map[string]bool // labels, see workflow.CodeLabel
	wake   chan struct{}
}

// forgetCode drops processes with code that died. Unlike a worker, none comes
// back under the same name.
func (s *Server) forgetCode(ids []uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		if w := s.workers[id]; w != nil && !w.IsHealthy && strings.HasPrefix(w.Address, codeAddress) {
			delete(s.workers, id)
		}
	}
}

// PollCode notes that a process with code is alive and which turns it has, and
// waits a while until there is another for it.
func (s *Server) PollCode(ctx context.Context, req *grpcapi.PollCodeRequest) (*grpcapi.PollCodeResponse, error) {
	ns := namespaceOf(req.Namespace)
	address := codeAddress + ns + "/" + req.App + "/" + req.Instance
	h := fnv.New32a()
	h.Write([]byte(address))
	id := max(h.Sum32(), 1)
	if req.Gone {
		s.codeGone(id)
		return &grpcapi.PollCodeResponse{}, nil
	}

	var kinds []db.WorkerMatch
	waiter := &codeWaiter{worker: id, serves: make(map[string]bool), wake: make(chan struct{}, 1)}
	for _, v := range req.Serves {
		label := workflow.CodeLabel(ns, v.Workflow, workflow.CodeSpec{App: req.App, Version: int(v.Version)})
		waiter.serves[label] = true
		kinds = append(kinds, db.WorkerMatch{Labels: turnLabels(label)})
	}
	record, err := s.registerCode(id, address, req)
	if err != nil {
		return nil, err
	}
	if record != nil {
		if err := s.db.UpsertWorker(ctx, *record); err != nil {
			s.log.Warn("Failed to record worker", "worker_id", id, "error", err)
		}
	}
	s.syncTasks(context.WithoutCancel(ctx), id, req.Held)

	s.mu.Lock()
	s.codeWaiters = append(s.codeWaiters, waiter)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.codeWaiters = slices.DeleteFunc(s.codeWaiters, func(w *codeWaiter) bool { return w == waiter })
		s.mu.Unlock()
	}()

	patience := time.NewTimer(min(time.Duration(req.WaitSeconds*float64(time.Second)), maxCodePoll))
	defer patience.Stop()
	for {
		if !s.isLeader() {
			return nil, status.Error(codes.Unavailable, "leadership changed; retry")
		}
		turns, err := s.claimTurns(ctx, id, kinds)
		if err != nil {
			return nil, rpcError(err)
		}
		if len(turns) > 0 {
			return &grpcapi.PollCodeResponse{Turns: turns}, nil
		}
		check := codePollCheck
		if next, err := s.db.NextTurnDue(ctx); err == nil && next != nil {
			check = min(max(*next, 10*time.Millisecond), check)
		}
		select {
		case <-waiter.wake:
			continue // meanwhile there was news; it counts even if the time is up
		default:
		}
		again := time.NewTimer(check)
		select {
		case <-ctx.Done():
			again.Stop()
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-patience.C:
			again.Stop()
			return &grpcapi.PollCodeResponse{}, nil
		case <-waiter.wake:
			again.Stop()
		case <-again.C:
		}
	}
}

func turnLabels(label string) map[string]string {
	return map[string]string{"type." + workflow.TypeCode: "true", "code": label}
}

// registerCode notes a process in the registry of workers. It returns what to
// write down, if that is due.
func (s *Server) registerCode(id uint32, address string, req *grpcapi.PollCodeRequest) (*db.WorkerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, known := s.workers[id]
	if known && w.Address != address {
		return nil, status.Error(codes.AlreadyExists, "another worker has the same ID: start with another instance name")
	}
	if !known {
		w = &Worker{ID: id, Address: address, ListsTasks: true}
		s.workers[id] = w
		s.log.Info("Process with code registered", "worker_id", id, "address", address, "slots", req.Slots)
	}
	changed := !w.IsHealthy || w.Draining != req.Draining
	w.LastSeen, w.IsHealthy, w.Unreachable, w.Full = time.Now(), true, false, false
	w.Draining, w.Slots = req.Draining, max(int(req.Slots), 1)
	w.Labels = map[string]string{"type." + workflow.TypeCode: "true", "app": req.App}
	if !changed && time.Since(w.recorded) < codeRecordInterval {
		return nil, nil
	}
	w.recorded = w.LastSeen
	return &db.WorkerRecord{ID: int64(id), Address: address, Labels: w.Labels, Slots: w.Slots, Running: len(req.Held), Status: w.status()}, nil
}

// findOrphanedTurns adds the turns that the leader doesn't track to lost.
// Their process was silent already when this leader took over, so it isn't
// among the workers whose heartbeats are watched. Other tasks end up like that
// too, and are found when their timeout is over; a turn has none to speak of.
// At first, every process gets time to say what it has.
func (s *Server) findOrphanedTurns(ctx context.Context, lost map[uuid.UUID]lostTask) {
	s.mu.RLock()
	settling := time.Since(s.electedAt) < takeoverGrace
	s.mu.RUnlock()
	if settling {
		return
	}
	turns, err := s.db.ListStartedTurns(ctx)
	if err != nil && ctx.Err() == nil {
		s.log.Error("Failed to list turns", "error", err)
	}
	for _, t := range turns {
		if _, ok := s.tracked(t.ID, t.Attempt); !ok {
			lost[t.ID] = lostTask{t.Attempt, "its process hasn't been heard of since another leader took over"}
		}
	}
}

// codeGone deals with a process that closed its connection while it waited for
// a turn. If it was killed, its turns shouldn't have to wait until it has
// missed its heartbeats. If only the connection broke, it asks again at once.
func (s *Server) codeGone(id uint32) {
	s.mu.RLock()
	ctx, w := s.leading, s.workers[id]
	var seen time.Time
	if w != nil {
		seen = w.LastSeen
	}
	s.mu.RUnlock()
	if w == nil || ctx == nil {
		return
	}
	go func() {
		if !sleep(ctx, codeGoneAfter) {
			return
		}
		s.mu.Lock()
		dead := w.LastSeen.Equal(seen) && !slices.ContainsFunc(s.codeWaiters, func(c *codeWaiter) bool { return c.worker == id })
		if dead {
			w.LastSeen = time.Time{} // as if it had been silent for long
		}
		s.mu.Unlock()
		if dead {
			s.recoverLostTasks(ctx)
		}
	}()
}

// claimTurns hands a process as many turns as it has room for.
func (s *Server) claimTurns(ctx context.Context, id uint32, kinds []db.WorkerMatch) ([]*grpcapi.HeldTask, error) {
	s.mu.RLock()
	w, room := s.workers[id], 0
	if w != nil && !w.Draining {
		room = w.Slots - w.inFlight
	}
	s.mu.RUnlock()
	if room <= 0 {
		return nil, nil
	}
	var tasks []*db.Task
	err := s.fencedStmt(ctx, func(q *db.DB) error {
		var err error
		tasks, err = q.PickTurns(ctx, kinds, room)
		return err
	})
	if err != nil {
		return nil, err
	}
	var out []*grpcapi.HeldTask
	for _, t := range tasks {
		s.trackTask(t, w)
		if ctx.Err() != nil {
			// Nobody is there any more to take it.
			s.releaseTask(t.ID, t.Attempt)
			s.requeueTask(ctx, t.ID, t.Attempt)
			continue
		}
		started, err := s.writer.started(db.StartReport{ID: t.ID, Attempt: t.Attempt, WorkerID: int64(id)})
		if err != nil || !started {
			s.releaseTask(t.ID, t.Attempt)
			if err != nil {
				s.log.Warn("Failed to mark turn started", "task_id", t.ID, "error", err)
				s.requeueTask(ctx, t.ID, t.Attempt)
			}
			continue
		}
		s.updateTracked(t.ID, t.Attempt, func(d *dispatchedTask) { d.acceptedAt, d.started = time.Now(), true })
		metrics.TasksDispatched.WithLabelValues(t.Namespace, t.Queue).Inc()
		s.log.Info("Turn claimed", "task_id", t.ID, "workflow_id", t.WorkflowID, "worker_id", id)
		out = append(out, &grpcapi.HeldTask{TaskId: t.ID.String(), Attempt: int32(t.Attempt)})
	}
	return out, nil
}

// wakeCode lets the requests that wait for a turn of this code look for one;
// without a label, all of them.
func (s *Server) wakeCode(label string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, w := range s.codeWaiters {
		if label == "" || w.serves[label] {
			w.rouse()
		}
	}
}

// wakeCodeOf does so for one process, which has room again.
func (s *Server) wakeCodeOf(worker uint32) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, w := range s.codeWaiters {
		if w.worker == worker {
			w.rouse()
		}
	}
}

func (w *codeWaiter) rouse() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func turnOf(taskID string, attempt int32, namespace string) (db.Turn, error) {
	id, err := uuid.Parse(taskID)
	if err != nil {
		return db.Turn{}, status.Error(codes.InvalidArgument, "invalid turn ID")
	}
	return db.Turn{TaskID: id, Attempt: int(attempt), Namespace: namespaceOf(namespace)}, nil
}

// codeError is rpcError for calls of a process about its turn.
func codeError(err error) error {
	if errors.Is(err, db.ErrStaleTurn) {
		return status.Error(codes.FailedPrecondition, db.ErrStaleTurn.Error())
	}
	return rpcError(err)
}

// StartCodeStep starts a step that goes on without the process: a wait, or a
// task for a worker. (A step that is a function of the process is only written
// down, by the API: see db.StartCodeStep.) Repeating it changes nothing.
func (s *Server) StartCodeStep(ctx context.Context, req *grpcapi.StartCodeStepRequest) (*grpcapi.StartCodeStepResponse, error) {
	turn, err := turnOf(req.TaskId, req.Attempt, req.Namespace)
	if err != nil {
		return nil, err
	}
	resp := &grpcapi.StartCodeStepResponse{}
	createdTask := false
	err = s.fenced(ctx, func(tx *db.DB) error {
		resp.Reset()
		createdTask = false
		wf, err := tx.LockTurn(ctx, turn)
		if err != nil {
			return err
		}
		if wf.CancelRequested || wf.Status != db.WorkflowRunning {
			resp.Cancelled = true
			return nil
		}
		step := db.CodeStep{Number: int(req.Number), Kind: req.Kind, Name: req.Name, Call: req.Call, ArgsHash: req.ArgsHash, HasUndo: req.HasUndo}
		found, exists, err := tx.FindCodeStep(ctx, turn, step)
		if err != nil || exists {
			resp.Conflict = found.Conflict
			return err
		}
		if req.Kind == workflow.CodeTask {
			createdTask = true
			return s.startCodeTask(ctx, tx, wf, step, req.TaskJson)
		}
		return s.startCodeWait(ctx, tx, wf, step, req)
	})
	if err != nil {
		return nil, codeError(err)
	}
	if createdTask {
		s.wakeDispatcher()
	}
	if req.Seconds > 0 {
		s.wakeWaits()
	}
	return resp, nil
}

func (s *Server) startCodeWait(ctx context.Context, tx *db.DB, wf *db.Workflow, step db.CodeStep, req *grpcapi.StartCodeStepRequest) error {
	wait := db.Wait{Kind: step.Kind, Timeout: time.Duration(req.Seconds * float64(time.Second))}
	switch step.Kind {
	case workflow.CodeSleep:
		wait.Timeout = max(wait.Timeout, time.Millisecond) // 0 would be forever
	case workflow.CodeApproval:
		wait.Message = req.Message
	case workflow.CodeSignal:
		wait.Signal = req.Signal
	default:
		return status.Errorf(codes.InvalidArgument, "unknown kind of step %q", step.Kind)
	}
	id, err := tx.AddCodeStep(ctx, wf.ID, step, wait, nil)
	if err != nil || step.Kind != workflow.CodeSignal {
		return err
	}
	return takeSignal(ctx, tx, wf.ID, id, req.Signal)
}

func (s *Server) startCodeTask(ctx context.Context, tx *db.DB, wf *db.Workflow, step db.CodeStep, template []byte) error {
	var tmpl task.Template
	if err := json.Unmarshal(template, &tmpl); err != nil {
		return status.Error(codes.InvalidArgument, "invalid task: "+err.Error())
	}
	n, err := tmpl.NewTask(wf.Namespace)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if n.Type == workflow.TypeLLM {
		if msg, err := s.llmBudgetError(ctx, tx, wf.Namespace); err != nil {
			return err
		} else if msg != "" {
			return status.Error(codes.ResourceExhausted, msg)
		}
	}
	n.WorkflowID, n.TraceParent = &wf.ID, wf.TraceParent
	t, _, err := tx.CreateTask(ctx, n)
	if err != nil {
		if db.IsRefused(err) {
			return status.Error(codes.InvalidArgument, "the task can't be stored")
		}
		return err
	}
	_, err = tx.AddCodeStep(ctx, wf.ID, step, db.Wait{}, &t.ID)
	return err
}

// How a turn can end.
const (
	turnWaiting   = "waiting"
	turnCompleted = "completed"
	turnFailed    = "failed"
	turnUndone    = "undone"
	turnDiverged  = "diverged"
	turnReleased  = "released"
)

// EndCodeTurn takes a turn back from a process, with what came of it. If the
// answer gets lost and the process asks again, the turn isn't its any more:
// then it knows that it was heard.
func (s *Server) EndCodeTurn(ctx context.Context, req *grpcapi.EndCodeTurnRequest) (*grpcapi.EndCodeTurnResponse, error) {
	turn, err := turnOf(req.TaskId, req.Attempt, req.Namespace)
	if err != nil {
		return nil, err
	}
	ctx = context.WithoutCancel(ctx)
	resp := &grpcapi.EndCodeTurnResponse{}
	var wf *db.Workflow
	var toKill []uuid.UUID
	err = s.fenced(ctx, func(tx *db.DB) error {
		resp.Reset()
		toKill = nil
		var err error
		if wf, err = tx.LockTurn(ctx, turn); err != nil {
			return err
		}
		if req.Outcome == turnCompleted && (wf.CancelRequested || wf.Status != db.WorkflowRunning) {
			resp.Cancelled = true // it may have work to undo
			return nil
		}
		if req.Outcome == turnWaiting && req.WakeSeconds <= 0 {
			if err := canEndAlone(ctx, tx, wf.ID, req.Waiting); err != nil {
				return err
			}
		}
		// The turn before the run: the history shows them in this order.
		if _, err := tx.MarkTaskCompleted(ctx, turn.TaskID, turn.Attempt, 0, req.Outcome, nil); err != nil {
			return err
		}
		waiting := make([]int, len(req.Waiting))
		for i, n := range req.Waiting {
			waiting[i] = int(n)
		}
		if err := tx.SuspendRun(ctx, wf.ID, waiting, time.Duration(req.WakeSeconds*float64(time.Second))); err != nil {
			return err
		}
		switch req.Outcome {
		case turnWaiting, turnReleased:
			return nil
		case turnCompleted:
			if err := tx.SetCodeResult(ctx, wf.ID, req.ResultJson); err != nil {
				return err
			}
			toKill, err = finishCode(ctx, tx, wf, db.WorkflowCompleted, "")
			return err
		case turnFailed:
			// What comes next is for reconcile to say.
			if wf.Status != db.WorkflowRunning {
				return nil
			}
			msg := req.Error
			if wf.CancelRequested {
				msg = "cancelled"
			}
			wf.Status = db.WorkflowCompensating
			return tx.UpdateWorkflowStatus(ctx, wf.ID, wf.Status, msg)
		case turnUndone:
			end := db.WorkflowFailed
			if wf.CancelRequested {
				end = db.WorkflowCancelled
			}
			toKill, err = finishCode(ctx, tx, wf, end, wf.ErrorMessage)
			return err
		case turnDiverged:
			toKill, err = finishCode(ctx, tx, wf, db.WorkflowFailed, req.Error)
			return err
		}
		return status.Errorf(codes.InvalidArgument, "a turn can't end as %q", req.Outcome)
	})
	if err != nil {
		return nil, codeError(err)
	}
	if resp.Cancelled {
		return resp, nil
	}
	d := s.releaseTask(turn.TaskID, turn.Attempt)
	observeResult(d, "completed")
	s.log.Info("Turn ended", "task_id", turn.TaskID, "workflow_id", wf.ID, "outcome", req.Outcome, "error", req.Error)
	for _, id := range toKill {
		s.killOnWorker(ctx, id)
	}
	if wf.Status.Terminal() {
		metrics.WorkflowsFinished.WithLabelValues(wf.Namespace, string(wf.Status)).Inc()
	} else {
		s.reconcile(ctx, wf.ID)
	}
	if req.WakeSeconds > 0 {
		s.wakeWaits()
	}
	s.wakeCodeOf(d.workerID)
	return resp, nil
}

// canEndAlone refuses to wait for a step that only a process can end, unless
// it is said when the next turn is to start. No turn would ever come.
func canEndAlone(ctx context.Context, tx *db.DB, id uuid.UUID, waiting []int32) error {
	steps, err := tx.CodeStepStates(ctx, id)
	if err != nil {
		return err
	}
	for _, st := range steps {
		if st.Kind == workflow.CodeRun && st.Status == workflow.StepRunning && slices.Contains(waiting, int32(st.Number)) {
			return status.Errorf(codes.InvalidArgument, "step %s ends in a turn only: say when the next one is to start (wake_seconds)", st.Name)
		}
	}
	return nil
}

// finishCode ends a run of code. Steps that still go on are cut off, and the
// tasks among them that are to be killed are returned.
func finishCode(ctx context.Context, tx *db.DB, wf *db.Workflow, end db.WorkflowStatus, msg string) ([]uuid.UUID, error) {
	steps, err := tx.CodeStepStates(ctx, wf.ID)
	if err != nil {
		return nil, err
	}
	var toKill []uuid.UUID
	for _, st := range steps {
		if st.Status != workflow.StepRunning || st.TaskID == nil {
			continue
		}
		before, err := tx.RequestTaskCancel(ctx, *st.TaskID)
		if err != nil {
			return nil, err
		}
		if before != nil && before.PickedAt != nil {
			toKill = append(toKill, *st.TaskID)
		}
	}
	if err := tx.CutOffSteps(ctx, wf.ID); err != nil {
		return nil, err
	}
	wf.Status, wf.ErrorMessage = end, msg
	return toKill, tx.UpdateWorkflowStatus(ctx, wf.ID, end, msg)
}

// codePass is what is left to do once a pass over a run of code has committed.
type codePass struct {
	toKill      []uuid.UUID
	wake        string // the label of a turn that was started
	createdTask bool
	finished    db.WorkflowStatus
}

// advanceCode is reconcile for a run of code: it asks workflow.ReconcileCode
// what to do until there is nothing left.
func (s *Server) advanceCode(ctx context.Context, tx *db.DB, wf *db.Workflow, def *workflow.Definition) (codePass, error) {
	var pass codePass
	log := s.log.With("workflow_id", wf.ID)
	for range 20 {
		run, err := tx.GetCodeRun(ctx, wf.ID)
		if err != nil {
			return pass, err
		}
		if run == nil {
			return pass, errors.New("a run of code has no record of its turns")
		}
		steps, err := tx.CodeStepStates(ctx, wf.ID)
		if err != nil {
			return pass, err
		}
		state := workflow.CodeRunState{Status: string(wf.Status), Error: wf.ErrorMessage, CancelRequested: wf.CancelRequested,
			Turn: run.TaskStatus, TurnHeld: run.Held, Waiting: run.Waiting, Crashes: run.Crashes}
		for _, st := range steps {
			state.Steps = append(state.Steps, codeStepState(st))
		}
		plan := workflow.ReconcileCode(state)
		if plan.Empty() {
			for _, st := range steps {
				if st.Stopping && st.Status == workflow.StepRunning && st.Outcome == "" {
					pass.toKill = append(pass.toKill, *st.TaskID) // again, in case it got lost
				}
			}
			return pass, tx.TouchWorkflow(ctx, wf.ID)
		}

		for _, st := range plan.Settle {
			if err := tx.SettleCodeStep(ctx, wf.ID, st.Number, st.Status); err != nil {
				return pass, err
			}
		}
		// Said first, as it is why the rest happens. But a run has ended only
		// once its steps have.
		final := plan.SetStatus != "" && db.WorkflowStatus(plan.SetStatus).Terminal()
		if plan.SetStatus != "" && !final {
			wf.Status, wf.ErrorMessage = db.WorkflowStatus(plan.SetStatus), plan.Error
			if err := tx.UpdateWorkflowStatus(ctx, wf.ID, wf.Status, wf.ErrorMessage); err != nil {
				return pass, err
			}
		}
		for _, st := range steps {
			if !slices.Contains(plan.Stop, st.Number) {
				continue
			}
			if st.WaitKind != "" {
				if _, err := tx.Decide(ctx, st.ID, db.Decision{Status: "CANCELLED", Error: "cancelled"}); err != nil {
					return pass, err
				}
			} else if st.TaskID != nil {
				if _, err := tx.RequestTaskCancel(ctx, *st.TaskID); err != nil {
					return pass, err
				}
			}
		}
		if plan.DropTurn {
			if _, err := tx.CancelTask(ctx, *run.TaskID); err != nil {
				return pass, err
			}
		}
		if plan.StartTurn {
			crashes := 0
			if run.TaskStatus == string(db.StatusFailed) {
				crashes = run.Crashes + 1
			}
			if pass.wake, err = startTurn(ctx, tx, wf, def, run.Turn+1, crashes, plan.Delay); err != nil {
				return pass, err
			}
			log.Info("Turn queued", "turn", run.Turn+1, "crashes", crashes)
		}
		if final {
			kill, err := finishCode(ctx, tx, wf, db.WorkflowStatus(plan.SetStatus), plan.Error)
			log.Info("Workflow status changed", "status", plan.SetStatus, "error", plan.Error)
			pass.toKill, pass.finished = append(pass.toKill, kill...), wf.Status
			return pass, err
		}
	}
	return pass, fmt.Errorf("workflow did not settle")
}

func codeStepState(st *db.CodeStepState) workflow.CodeStepState {
	return workflow.CodeStepState{Number: st.Number, Kind: st.Kind, Status: st.Status, Outcome: st.Outcome,
		Stopping: st.Stopping, ToUndo: st.HasUndo && !st.Inherited}
}

func startTurn(ctx context.Context, tx *db.DB, wf *db.Workflow, def *workflow.Definition, turn, crashes int, delay time.Duration) (string, error) {
	label := workflow.CodeLabel(wf.Namespace, wf.Type, *def.Code)
	n := db.NewTask{
		Namespace: wf.Namespace,
		// The app is the queue, so a limit on that queue is one on the app.
		Queue: def.Code.App, Type: workflow.TypeCode, Data: fmt.Sprintf("turn %d of %s", turn, wf.Type),
		Requirements: turnLabels(label), Priority: db.DefaultTask("").Priority,
		// A turn that is lost is followed by another one instead of a retry.
		RetryDelaySeconds: 1, TimeoutSeconds: int(workflow.TurnTimeout.Seconds()),
		WorkflowID: &wf.ID, TraceParent: wf.TraceParent, AgentTurn: turn, AgentRole: "turn",
	}
	if delay > 0 {
		now, err := tx.Now(ctx)
		if err != nil {
			return "", err
		}
		n.ScheduledAt = now.Add(delay)
	}
	t, _, err := tx.CreateTask(ctx, n)
	if err != nil {
		return "", err
	}
	return label, tx.StartTurn(ctx, wf.ID, turn, t.ID, crashes)
}

// forkCode starts a run of code from the journal of another one, up to a step.
func (s *Server) forkCode(ctx context.Context, tx *db.DB, wf *db.Workflow, def *workflow.Definition, n db.NewWorkflow, from string, changes json.RawMessage) (uuid.UUID, bool, error) {
	input := make(map[string]json.RawMessage)
	if err := json.Unmarshal(wf.Input, &input); err != nil {
		return uuid.Nil, false, err
	}
	if len(changes) > 0 {
		if err := json.Unmarshal(changes, &input); err != nil {
			return uuid.Nil, false, status.Error(codes.InvalidArgument, "input must be a JSON object")
		}
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return uuid.Nil, false, err
	}
	if n.Input, err = def.PrepareCodeInput(raw); err != nil {
		return uuid.Nil, false, status.Error(codes.InvalidArgument, "invalid workflow input: "+err.Error())
	}
	steps, err := tx.CodeStepStates(ctx, wf.ID)
	if err != nil {
		return uuid.Nil, false, err
	}
	at := slices.IndexFunc(steps, func(st *db.CodeStepState) bool { return st.Name == from })
	if at < 0 {
		return uuid.Nil, false, status.Errorf(codes.InvalidArgument, "the run has no step %q", from)
	}
	states := make([]workflow.CodeStepState, len(steps))
	for i, st := range steps {
		states[i] = codeStepState(st)
	}
	n.Fork = &db.Fork{From: wf.ID, Step: from, Steps: workflow.PlanCodeFork(states, steps[at].Number)}
	return s.createRun(ctx, tx, def, n)
}
