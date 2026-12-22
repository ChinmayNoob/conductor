package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const order = `{name: order, code: {app: shop, version: 1}}`

// process is somebody's process with the function of the workflow "order". The
// test does by hand what the function would.
type process struct {
	t    *testing.T
	s    *Server
	name string
	turn *grpcapi.HeldTask // the one it has
}

func newCodeLeader(t *testing.T) *Server {
	t.Helper()
	s := newLeader(t)
	s.ready = true
	s.leading = t.Context()
	return s
}

func newProcess(t *testing.T, s *Server, name string) *process {
	return &process{t: t, s: s, name: name}
}

func (p *process) request() *grpcapi.PollCodeRequest {
	req := &grpcapi.PollCodeRequest{App: "shop", Instance: p.name, Slots: 1, Serves: []*grpcapi.CodeVersion{{Workflow: "order", Version: 1}}}
	if p.turn != nil {
		req.Held = append(req.Held, p.turn)
	}
	return req
}

// poll asks for a turn and reports whether it got one.
func (p *process) poll(adjust ...func(*grpcapi.PollCodeRequest)) bool {
	p.t.Helper()
	req := p.request()
	for _, f := range adjust {
		f(req)
	}
	resp, err := p.s.PollCode(context.Background(), req)
	check(p.t, err)
	if len(resp.Turns) > 1 {
		p.t.Fatalf("got %d turns with one slot", len(resp.Turns))
	}
	if len(resp.Turns) == 0 {
		return false
	}
	p.turn = resp.Turns[0]
	return true
}

func (p *process) mustPoll() {
	p.t.Helper()
	if !p.poll() {
		p.t.Fatal("got no turn")
	}
}

func (p *process) holds() db.Turn {
	return db.Turn{TaskID: uuid.MustParse(p.turn.TaskId), Attempt: int(p.turn.Attempt), Namespace: "default"}
}

func codeStep(number int, name string, adjust ...func(*db.CodeStep)) db.CodeStep {
	s := db.CodeStep{Number: number, Kind: "run", Name: name, Call: name + "()", ArgsHash: "h", Attempt: 1}
	for _, f := range adjust {
		f(&s)
	}
	return s
}

func withUndo(s *db.CodeStep) { s.HasUndo = true }

// do starts and completes a step, as ctx.run does.
func (p *process) do(number int, name string, adjust ...func(*db.CodeStep)) {
	p.t.Helper()
	started, err := p.s.db.StartCodeStep(context.Background(), p.holds(), codeStep(number, name, adjust...))
	check(p.t, err)
	if started.Cancelled || started.Conflict != "" {
		p.t.Fatalf("step %s didn't start: %+v", name, started)
	}
	p.report(number, "COMPLETED")
}

func (p *process) report(number int, st string) {
	p.t.Helper()
	check(p.t, p.s.db.ReportCodeStep(context.Background(), p.holds(),
		db.CodeStepReport{Number: number, Status: st, Result: json.RawMessage(fmt.Sprintf(`{"z": %d, "a": 1}`, number))}))
}

func (p *process) start(number int, kind, name string, adjust ...func(*grpcapi.StartCodeStepRequest)) *grpcapi.StartCodeStepResponse {
	p.t.Helper()
	req := &grpcapi.StartCodeStepRequest{TaskId: p.turn.TaskId, Attempt: p.turn.Attempt, Number: int32(number), Kind: kind, Name: name, Call: name}
	for _, f := range adjust {
		f(req)
	}
	resp, err := p.s.StartCodeStep(context.Background(), req)
	check(p.t, err)
	return resp
}

func (p *process) end(outcome string, adjust ...func(*grpcapi.EndCodeTurnRequest)) *grpcapi.EndCodeTurnResponse {
	p.t.Helper()
	req := &grpcapi.EndCodeTurnRequest{TaskId: p.turn.TaskId, Attempt: p.turn.Attempt, Outcome: outcome}
	for _, f := range adjust {
		f(req)
	}
	resp, err := p.s.EndCodeTurn(context.Background(), req)
	check(p.t, err)
	if !resp.Cancelled {
		p.turn = nil
	}
	return resp
}

func waitingFor(steps ...int32) func(*grpcapi.EndCodeTurnRequest) {
	return func(r *grpcapi.EndCodeTurnRequest) { r.Waiting = steps }
}

func failedWith(msg string) func(*grpcapi.EndCodeTurnRequest) {
	return func(r *grpcapi.EndCodeTurnRequest) { r.Error = msg }
}

// kill makes the process as good as dead: the leader gives its turn to others.
func (p *process) kill() {
	for _, w := range p.s.workers {
		if w.Address == codeAddress+"default/shop/"+p.name {
			w.LastSeen = time.Now().Add(-time.Hour)
		}
	}
	p.s.recoverLostTasks(context.Background())
}

// now makes turns that wait for a while startable.
func now(t *testing.T, s *Server) {
	t.Helper()
	execSQL(t, s, `UPDATE tasks SET scheduled_at = NOW() - interval '1 second' WHERE type = 'code' AND picked_at IS NULL`)
}

func journal(t *testing.T, s *Server, run uuid.UUID) string {
	t.Helper()
	steps, err := s.db.ReadJournal(context.Background(), run)
	check(t, err)
	var out []string
	for _, st := range steps {
		out = append(out, st.Name+" "+st.Status)
	}
	return strings.Join(out, ", ")
}

func wantJournal(t *testing.T, s *Server, run uuid.UUID, want string) {
	t.Helper()
	if got := journal(t, s, run); got != want {
		t.Fatalf("the journal is\n %s\nwant\n %s", got, want)
	}
}

func isStale(err error) bool {
	return errors.Is(err, db.ErrStaleTurn) || status.Code(err) == codes.FailedPrecondition
}

func TestCodeRunsToItsEnd(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	p.do(0, "reserve")
	p.do(1, "ship")
	p.end("completed", func(r *grpcapi.EndCodeTurnRequest) { r.ResultJson = []byte(`{"z":1,"a":[2]}`) })
	wantRun(t, s, run, db.WorkflowCompleted)
	wantJournal(t, s, run, "reserve COMPLETED, ship COMPLETED")
	steps, err := s.db.ReadJournal(t.Context(), run)
	check(t, err)
	if string(steps[1].Result) != `{"z": 1, "a": 1}` {
		t.Errorf("a result came back as %s: its keys must keep their order", steps[1].Result)
	}
	code, err := s.db.GetCodeRun(t.Context(), run)
	check(t, err)
	if string(code.Result) != `{"z":1,"a":[2]}` || code.Turn != 1 {
		t.Errorf("the run has %+v", code)
	}
	if p.poll() {
		t.Error("there is another turn")
	}
}

// The heart of it: a killed process's run goes on elsewhere, with what it had
// done, and nothing that the dead one still says counts.
func TestCodeGoesOnElsewhereAfterACrash(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	a, b := newProcess(t, s, "a"), newProcess(t, s, "b")
	a.mustPoll()
	a.do(0, "reserve")
	_, err := s.db.StartCodeStep(t.Context(), a.holds(), codeStep(1, "pack"))
	check(t, err)
	a.kill()
	if b.poll() {
		t.Fatal("a lost turn was followed by the next one at once")
	}
	now(t, s)
	b.mustPoll()
	wantJournal(t, s, run, "reserve COMPLETED, pack RUNNING")

	ctx := t.Context()
	if _, err := s.db.StartCodeStep(ctx, a.holds(), codeStep(1, "pack")); !isStale(err) {
		t.Errorf("the dead process started a step: %v", err)
	}
	if err := s.db.ReportCodeStep(ctx, a.holds(), db.CodeStepReport{Number: 1, Status: "COMPLETED"}); !isStale(err) {
		t.Errorf("the dead process completed a step: %v", err)
	}
	if _, err := s.StartCodeStep(ctx, &grpcapi.StartCodeStepRequest{TaskId: a.turn.TaskId, Attempt: a.turn.Attempt, Number: 2, Kind: "sleep", Name: "nap", Seconds: 1}); !isStale(err) {
		t.Errorf("the dead process sleeps: %v", err)
	}
	if _, err := s.EndCodeTurn(ctx, &grpcapi.EndCodeTurnRequest{TaskId: a.turn.TaskId, Attempt: a.turn.Attempt, Outcome: "completed"}); !isStale(err) {
		t.Errorf("the dead process ended the run: %v", err)
	}

	b.do(1, "pack", func(s *db.CodeStep) { s.Attempt = 2 })
	b.end("completed")
	wantRun(t, s, run, db.WorkflowCompleted)
}

// Answers get lost, and requests are sent again.
func TestCodeWritesCanBeRepeated(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	for range 2 {
		started, err := s.db.StartCodeStep(t.Context(), p.holds(), codeStep(0, "reserve"))
		check(t, err)
		if started.Cancelled || started.Conflict != "" {
			t.Fatalf("%+v", started)
		}
	}
	for range 2 {
		p.report(0, "COMPLETED")
	}
	for range 2 {
		if r := p.start(1, "sleep", "nap", func(r *grpcapi.StartCodeStepRequest) { r.Seconds = 60 }); r.Conflict != "" {
			t.Fatalf("%+v", r)
		}
	}
	wantJournal(t, s, run, "reserve COMPLETED, nap RUNNING")
	held := p.turn
	p.end("waiting", waitingFor(1))
	_, err := s.EndCodeTurn(t.Context(), &grpcapi.EndCodeTurnRequest{TaskId: held.TaskId, Attempt: held.Attempt, Outcome: "waiting", Waiting: []int32{1}})
	if !isStale(err) {
		t.Errorf("ending a turn twice: %v", err)
	}
	// A step that is done stays done, whatever comes later.
	if err := s.db.ReportCodeStep(t.Context(), db.Turn{TaskID: uuid.MustParse(held.TaskId), Attempt: 1, Namespace: "default"},
		db.CodeStepReport{Number: 0, Status: "FAILED"}); !isStale(err) {
		t.Errorf("a step was changed after its turn: %v", err)
	}
}

// Nobody would ever start the turn that the step needs.
func TestWaitingForAStepThatNeedsATurn(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	_, err := s.db.StartCodeStep(t.Context(), p.holds(), codeStep(0, "reserve"))
	check(t, err)
	req := &grpcapi.EndCodeTurnRequest{TaskId: p.turn.TaskId, Attempt: p.turn.Attempt, Outcome: "waiting", Waiting: []int32{0}}
	if _, err := s.EndCodeTurn(t.Context(), req); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("the run waits forever: %v", err)
	}
	wantRun(t, s, run, db.WorkflowRunning)
	req.WakeSeconds = 0.01
	_, err = s.EndCodeTurn(t.Context(), req) // the turn is still held
	check(t, err)
}

func TestCodeThatChangedIsNoticed(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	p.do(0, "reserve")
	for name, step := range map[string]db.CodeStep{
		"name":      codeStep(0, "ship"),
		"kind":      codeStep(0, "reserve", func(s *db.CodeStep) { s.Kind = "sleep" }),
		"arguments": codeStep(0, "reserve", func(s *db.CodeStep) { s.ArgsHash = "other" }),
	} {
		started, err := s.db.StartCodeStep(t.Context(), p.holds(), step)
		check(t, err)
		if started.Conflict != "reserve()" {
			t.Errorf("another %s: %+v", name, started)
		}
	}
	unknown, err := s.db.StartCodeStep(t.Context(), p.holds(), codeStep(0, "reserve", func(s *db.CodeStep) { s.ArgsHash = "" }))
	check(t, err)
	if unknown.Conflict != "" {
		t.Errorf("arguments that can't be compared: %+v", unknown)
	}
	if r := p.start(0, "signal", "paid", func(r *grpcapi.StartCodeStepRequest) { r.Signal = "paid" }); r.Conflict != "reserve()" {
		t.Errorf("a wait instead of a step: %+v", r)
	}
	p.end("diverged", failedWith("the code does ship() where the journal has reserve()"))
	wantRun(t, s, run, db.WorkflowFailed)
}

func TestCodeWaitsWithoutAProcess(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()

	p.start(0, "approval", "ship_it", func(r *grpcapi.StartCodeStepRequest) { r.Message = "Ship it?" })
	p.end("waiting", waitingFor(0))
	if p.poll() {
		t.Fatal("got a turn while the run waits")
	}
	_, err := s.DecideStep(t.Context(), &grpcapi.DecideStepRequest{WorkflowId: run.String(), Step: "ship_it", Comment: "no box", DecidedBy: "kim"})
	check(t, err)
	p.mustPoll()

	// This one was there before anybody waited for it.
	_, err = s.SignalWorkflow(t.Context(), &grpcapi.SignalRequest{WorkflowId: run.String(), Name: "paid", PayloadJson: []byte(`{"z": 1.50, "a": {"b": 2}}`)})
	check(t, err)
	p.start(1, "signal", "paid", func(r *grpcapi.StartCodeStepRequest) { r.Signal = "paid" })
	p.end("waiting", waitingFor(1))
	p.mustPoll()

	p.start(2, "sleep", "nap", func(r *grpcapi.StartCodeStepRequest) { r.Seconds = 3600 })
	p.start(3, "signal", "never", func(r *grpcapi.StartCodeStepRequest) { r.Signal, r.Seconds = "never", 1800 })
	p.end("waiting", waitingFor(2, 3))
	s.endWaits(t.Context())
	if p.poll() {
		t.Fatal("woke up early")
	}
	execSQL(t, s, `UPDATE workflow_steps SET wait_deadline = NOW() WHERE name = 'never'`)
	s.endWaits(t.Context())
	if p.poll() {
		t.Fatal("woke up while it also waits for another step")
	}
	execSQL(t, s, `UPDATE workflow_steps SET wait_deadline = NOW() WHERE name = 'nap'`)
	s.endWaits(t.Context())
	p.mustPoll()

	wantJournal(t, s, run, "ship_it FAILED, paid COMPLETED, nap COMPLETED, never FAILED")
	steps, err := s.db.ReadJournal(t.Context(), run)
	check(t, err)
	if got := string(steps[0].Result); !strings.Contains(got, `"approved" : false`) || !strings.Contains(got, `"by" : "kim"`) || !strings.Contains(got, `"comment" : "no box"`) {
		t.Errorf("the approval came to %s", got)
	}
	if got := string(steps[1].Result); !strings.Contains(got, `1.50`) {
		t.Errorf("the signal came to %s", got)
	}
	if len(steps[3].Result) != 0 {
		t.Errorf("a signal that never came has %s", steps[3].Result)
	}
	p.end("completed")
	wantRun(t, s, run, db.WorkflowCompleted)
}

func TestCodeRetriesLater(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	_, err := s.db.StartCodeStep(t.Context(), p.holds(), codeStep(0, "pay"))
	check(t, err)
	check(t, s.db.ReportCodeStep(t.Context(), p.holds(), db.CodeStepReport{Number: 0, Status: "RUNNING", Error: "no route", Failures: 1, RetryIn: time.Hour}))
	p.end("waiting", waitingFor(0), func(r *grpcapi.EndCodeTurnRequest) { r.WakeSeconds = 3600 })
	s.endWaits(t.Context())
	if p.poll() {
		t.Fatal("it is an hour until then")
	}
	execSQL(t, s, `UPDATE code_runs SET wake_at = NOW()`)
	s.endWaits(t.Context())
	p.mustPoll()
	steps, err := s.db.ReadJournal(t.Context(), run)
	check(t, err)
	if steps[0].Failures != 1 || steps[0].RetryIn < 3500 {
		t.Errorf("the step has %+v", steps[0])
	}
	p.do(0, "pay", func(s *db.CodeStep) { s.Attempt = 2 })
	p.end("completed")
	wantRun(t, s, run, db.WorkflowCompleted)
}

func TestCodeRunsTasksOnWorkers(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	join(s, 1, 5)
	s.workers[2].Draining = true
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	for i, command := range []string{"build", "fail"} {
		p.start(i, "task", command, func(r *grpcapi.StartCodeStepRequest) {
			r.TaskJson = fmt.Appendf(nil, `{"command": %q, "max_retries": 0}`, command)
		})
	}
	_, err := s.StartCodeStep(t.Context(), &grpcapi.StartCodeStepRequest{TaskId: p.turn.TaskId, Attempt: p.turn.Attempt, Number: 2, Kind: "task", Name: "bad", TaskJson: []byte(`{}`)})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("a task without a command: %v", err)
	}
	p.end("waiting", waitingFor(0, 1))
	wantRan(t, play(t, s), "build", "fail")
	p.mustPoll()
	wantJournal(t, s, run, "build COMPLETED, fail FAILED")
	steps, err := s.db.ReadJournal(t.Context(), run)
	check(t, err)
	if !strings.Contains(string(steps[0].Result), run.String()) || steps[1].Error != "exit 1" {
		t.Errorf("the steps have %s and %q", steps[0].Result, steps[1].Error)
	}
	p.end("completed")
}

func TestFailedCodeIsUndone(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	p.do(0, "reserve", withUndo)
	p.do(1, "look")
	p.start(2, "approval", "ok", func(r *grpcapi.StartCodeStepRequest) { r.Message = "ok?" })
	p.end("failed", failedWith("ValueError: no"))
	wantRun(t, s, run, db.WorkflowCompensating)
	wantJournal(t, s, run, "reserve COMPLETED, look COMPLETED, ok CANCELLED")

	p.mustPoll()
	started, err := s.db.StartCodeStep(t.Context(), p.holds(), codeStep(3, "more"))
	check(t, err)
	if !started.Cancelled {
		t.Error("a run that is undone started another step")
	}
	p.report(0, "COMPENSATING")
	p.report(0, "COMPENSATED")
	p.end("undone")
	wantRun(t, s, run, db.WorkflowFailed)
	wantJournal(t, s, run, "reserve COMPENSATED, look COMPLETED, ok CANCELLED")
	wf, err := s.db.GetWorkflow(t.Context(), run)
	check(t, err)
	if wf.ErrorMessage != "ValueError: no" {
		t.Errorf("the run says %q", wf.ErrorMessage)
	}
}

func cancelRun(t *testing.T, s *Server, run uuid.UUID) {
	t.Helper()
	_, err := s.CancelWorkflow(t.Context(), &grpcapi.CancelWorkflowRequest{WorkflowId: run.String()})
	check(t, err)
}

func TestCancellingCode(t *testing.T) {
	t.Parallel()
	t.Run("that nobody runs", func(t *testing.T) {
		t.Parallel()
		s := newCodeLeader(t)
		run := startRun(t, s, order)
		cancelRun(t, s, run)
		wantRun(t, s, run, db.WorkflowCancelled)
		if newProcess(t, s, "a").poll() {
			t.Error("its turn is still there")
		}
	})
	t.Run("that waits", func(t *testing.T) {
		t.Parallel()
		s := newCodeLeader(t)
		run := startRun(t, s, order)
		p := newProcess(t, s, "a")
		p.mustPoll()
		p.do(0, "look")
		p.start(1, "sleep", "nap", func(r *grpcapi.StartCodeStepRequest) { r.Seconds = 3600 })
		p.end("waiting", waitingFor(1))
		cancelRun(t, s, run)
		wantRun(t, s, run, db.WorkflowCancelled)
		wantJournal(t, s, run, "look COMPLETED, nap CANCELLED")
	})
	t.Run("that is at its end", func(t *testing.T) {
		t.Parallel()
		s := newCodeLeader(t)
		run := startRun(t, s, order)
		p := newProcess(t, s, "a")
		p.mustPoll()
		p.do(0, "reserve", withUndo)
		cancelRun(t, s, run)
		if !p.end("completed").Cancelled {
			t.Fatal("a cancelled run was completed")
		}
		p.report(0, "COMPENSATED")
		p.end("undone")
		wantRun(t, s, run, db.WorkflowCancelled)
	})
}

func TestCodeThatKillsItsProcessesIsGivenUp(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	for i := range workflow.MaxCodeCrashes {
		p := newProcess(t, s, fmt.Sprint("p", i))
		now(t, s)
		p.mustPoll()
		p.kill()
	}
	wantRun(t, s, run, db.WorkflowFailed)
	if n := len(s.workers); n != 2 {
		t.Errorf("%d workers are remembered, want the 2 that aren't dead processes", n)
	}
}

// Only processes that have the version of the code that a run began with get
// it, and only those of its namespace.
func TestWhoGetsTheTurnsOfCode(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	startRun(t, s, order)
	p := newProcess(t, s, "a")
	for name, adjust := range map[string]func(*grpcapi.PollCodeRequest){
		"another namespace": func(r *grpcapi.PollCodeRequest) { r.Namespace = "other" },
		"another app":       func(r *grpcapi.PollCodeRequest) { r.App = "bank" },
		"another version":   func(r *grpcapi.PollCodeRequest) { r.Serves[0].Version = 2 },
		"another workflow":  func(r *grpcapi.PollCodeRequest) { r.Serves[0].Workflow = "refund" },
		"no room":           func(r *grpcapi.PollCodeRequest) { r.Draining = true },
	} {
		if p.poll(adjust) {
			t.Errorf("%s: got the turn", name)
		}
	}
	p.mustPoll()
	stranger := p.holds()
	stranger.Namespace = "other"
	if _, err := s.db.StartCodeStep(t.Context(), stranger, codeStep(0, "x")); !isStale(err) {
		t.Errorf("a key of another namespace wrote to the journal: %v", err)
	}
	if _, err := s.EndCodeTurn(t.Context(), &grpcapi.EndCodeTurnRequest{Namespace: "other", TaskId: p.turn.TaskId, Attempt: p.turn.Attempt, Outcome: "completed"}); !isStale(err) {
		t.Errorf("a key of another namespace ended the turn: %v", err)
	}
	if _, err := s.CancelTask(t.Context(), &grpcapi.CancelTaskRequest{TaskId: p.turn.TaskId}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("a turn can be cancelled as a task: %v", err)
	}
}

func TestWaitingForATurnOfCode(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	p := newProcess(t, s, "a")
	got := make(chan bool)
	go func() { got <- p.poll(func(r *grpcapi.PollCodeRequest) { r.WaitSeconds = 20 }) }()
	time.Sleep(200 * time.Millisecond)
	began := time.Now()
	startRun(t, s, order)
	if !<-got {
		t.Fatal("got no turn")
	}
	if d := time.Since(began); d > 2*time.Second {
		t.Errorf("the turn took %s to arrive", d)
	}
}

// A process that hangs up while it waits, and doesn't come back, is dead: its
// turns needn't wait for its heartbeats to be missed.
func TestProcessThatHungUp(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	startRun(t, s, order)
	a, b := newProcess(t, s, "a"), newProcess(t, s, "b")
	a.mustPoll()
	hangUp := func(p *process) {
		_, err := s.PollCode(t.Context(), &grpcapi.PollCodeRequest{App: "shop", Instance: p.name, Gone: true})
		check(t, err)
	}
	lost := func() bool {
		time.Sleep(codeGoneAfter + 500*time.Millisecond)
		now(t, s)
		return b.poll()
	}
	hangUp(a)
	a.poll() // it only lost the connection
	if lost() {
		t.Fatal("a process that asked again was taken for dead")
	}
	hangUp(a)
	if !lost() {
		t.Error("the turn of a dead process is still its")
	}
}

func TestNewLeaderKeepsTurnsOfCode(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	next := successor(t, s)
	next.ready = true
	next.leading = t.Context()
	if _, err := s.EndCodeTurn(t.Context(), &grpcapi.EndCodeTurnRequest{TaskId: p.turn.TaskId, Attempt: p.turn.Attempt, Outcome: "completed"}); err == nil {
		t.Error("a deposed leader ended a run")
	}
	next.rebuild(t.Context())
	p.s = next
	if p.poll() {
		t.Error("it got another turn, with one slot that is taken")
	}
	p.do(0, "reserve")
	p.end("completed")
	wantRun(t, s, run, db.WorkflowCompleted)
}

// The process was silent when the leader changed, so the new one doesn't know
// it. Once every process has had time to say what it has, a turn that nobody
// spoke for is lost, also if its process is back meanwhile without it.
func TestNewLeaderLosesTurnsNobodySpeaksFor(t *testing.T) {
	t.Parallel()
	for _, back := range []bool{false, true} {
		s := newCodeLeader(t)
		run := startRun(t, s, order)
		newProcess(t, s, "a").mustPoll()
		execSQL(t, s, `UPDATE workers SET last_seen = NOW() - INTERVAL '1 minute'`)

		next := successor(t, s)
		next.ready, next.leading, next.electedAt = true, t.Context(), time.Now()
		next.rebuild(t.Context())
		if back {
			newProcess(t, next, "a").poll()
		}
		turn := func() (int, string) {
			t.Helper()
			r, err := next.db.GetCodeRun(t.Context(), run)
			check(t, err)
			return r.Turn, r.TaskStatus
		}
		next.recoverLostTasks(t.Context())
		if n, st := turn(); n != 1 || st != "STARTED" {
			t.Fatalf("turn %d was %s before its process could say that it has it", n, st)
		}
		next.electedAt = time.Now().Add(-takeoverGrace)
		next.recoverLostTasks(t.Context())
		if n, st := turn(); n != 2 || st != "QUEUED" {
			t.Errorf("back %v: turn %d is %s, want a second one", back, n, st)
		}
	}
}

func TestForkingCode(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	p.do(0, "reserve", withUndo)
	p.do(1, "pack")
	p.do(2, "ship")
	p.end("failed", failedWith("boom"))
	if _, err := fork(s, run, "pack"); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("forked a run that isn't over: %v", err)
	}
	p.mustPoll()
	p.end("undone") // but it left reserve as it was
	if _, err := fork(s, run, "nothing"); status.Code(err) != codes.InvalidArgument {
		t.Errorf("forked at a step that isn't there: %v", err)
	}
	second, err := fork(s, run, "ship")
	check(t, err)
	wantJournal(t, s, second, "reserve COMPLETED, pack COMPLETED")
	p.mustPoll()
	p.do(2, "ship")
	p.end("failed", failedWith("boom again"))
	// What it took over isn't its to undo.
	wantRun(t, s, second, db.WorkflowFailed)

	version := saveVersion(t, s, `{name: order, code: {app: shop, version: 2}}`)
	third, err := fork(s, second, "pack", func(r *grpcapi.ForkWorkflowRequest) { r.Version, r.InputJson = version, `{"id": 7}` })
	check(t, err)
	wantJournal(t, s, third, "reserve COMPLETED")
	if p.poll() {
		t.Error("a process with version 1 got a run of version 2")
	}
	if !p.poll(func(r *grpcapi.PollCodeRequest) { r.Serves[0].Version = 2 }) {
		t.Fatal("no turn for version 2")
	}
	wf, err := s.db.GetWorkflow(t.Context(), third)
	check(t, err)
	if string(wf.Input) != `{"id": 7}` {
		t.Errorf("its input is %s", wf.Input)
	}
	yaml := saveVersion(t, s, `{name: order, steps: [{name: ship, run: "true"}]}`)
	if _, err := fork(s, second, "ship", func(r *grpcapi.ForkWorkflowRequest) { r.Version = yaml }); status.Code(err) != codes.InvalidArgument {
		t.Errorf("code was forked into a list of steps: %v", err)
	}
}

func TestOldCodeDoesNotBecomeTheLatest(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	one := saveVersion(t, s, order)
	two := saveVersion(t, s, `{name: order, code: {app: shop, version: 2}}`)
	if again := saveVersion(t, s, order); again != one || two != one+1 {
		t.Errorf("versions %d, %d and then %d", one, two, again)
	}
	_, _, err := s.db.SaveDefinition(t.Context(), "default", "order", []byte(`{"name":"order","description":"x","code":{"app":"shop","version":1}}`))
	if !errors.Is(err, db.ErrOldCode) {
		t.Errorf("a changed version 1 was saved after version 2: %v", err)
	}
	latest, err := s.db.GetDefinition(t.Context(), "default", "order", 0)
	check(t, err)
	if latest.Version != int(two) {
		t.Errorf("version %d is the latest", latest.Version)
	}
}

func TestHistoryOfCode(t *testing.T) {
	t.Parallel()
	s := newCodeLeader(t)
	run := startRun(t, s, order)
	p := newProcess(t, s, "a")
	p.mustPoll()
	p.do(0, "reserve")
	p.start(1, "sleep", "nap", func(r *grpcapi.StartCodeStepRequest) { r.Seconds = 60 })
	p.end("waiting", waitingFor(1))
	entries, err := s.db.ListHistory(t.Context(), run, 0, 100)
	check(t, err)
	var got []string
	for i := range entries {
		text := entries[i].Text()
		if strings.Contains(text, "nap sleeps until") {
			text = "nap sleeps"
		}
		if strings.Contains(text, "goes on with the function") {
			text = "turn 1: goes on"
		}
		got = append(got, text)
	}
	want := []string{"the run started", "turn 1: waits for a process", "turn 1: handed out", "turn 1: goes on",
		"reserve started", "reserve completed", "nap sleeps", "turn 1: over"}
	if !slices.Equal(got, want) {
		t.Errorf("the history says\n %s\nwant\n %s", strings.Join(got, "\n "), strings.Join(want, "\n "))
	}
}
