package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
)

// Workflows as code (docs/adr/0007-workflows-as-code.md): what a process that
// has the functions needs. It asks for turns, and writes down what the
// function does in the run's journal.
//
// Whoever writes says which claim of the turn it holds, and the write counts
// only while that is the current one. A process that was taken for dead can
// come back as late as it likes: all it gets to hear is 409.

const (
	maxCodeSlots     = 1000
	maxCodeServed    = 1000 // functions, each with a version
	maxCodeWait      = 20   // seconds
	maxCodeText      = 1000 // of the line that says what a step does
	maxCodeError     = 10000
	codeGoneDeadline = 10 * time.Second
)

var codeInstanceRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type codePollRequest struct {
	App       string           `json:"app" doc:"The program that has the functions: code.app of their definitions."`
	Instance  string           `json:"instance" doc:"Tells the processes of an app apart. A process that starts again takes a new one."`
	Workflows []codeServedJSON `json:"workflows" doc:"The functions it has."`
	Slots     int              `json:"slots" doc:"How many turns it takes at once."`
	Held      []heldTurnJSON   `json:"held,omitempty" doc:"The turns it is working on. One that is missing here counts as lost, and another process gets it."`
	// A process waits in one request at a time, also while it has no room:
	// that is its heartbeat, and a closed connection tells that it is dead.
	WaitSeconds float64 `json:"wait_seconds,omitempty" doc:"Answer after this time at the latest, at most 20."`
	Draining    bool    `json:"draining,omitempty" doc:"It is about to stop and takes no more turns."`
}

type codeServedJSON struct {
	Name    string `json:"name"`
	Version int    `json:"version" doc:"code.version of the definition."`
}

type heldTurnJSON struct {
	ID    uuid.UUID `json:"id"`
	Lease int       `json:"lease"`
}

type codePollJSON struct {
	Turns []turnJSON `json:"turns"`
}

// turnJSON is all that a process needs to go on with a run.
type turnJSON struct {
	ID              uuid.UUID         `json:"id"`
	Lease           int               `json:"lease" doc:"Names this claim of the turn. All that is sent about the turn has to repeat it."`
	WorkflowID      uuid.UUID         `json:"workflow_id"`
	Workflow        string            `json:"workflow"`
	Version         int               `json:"version" doc:"code.version of the definition."`
	Input           json.RawMessage   `json:"input"`
	Status          db.WorkflowStatus `json:"status" doc:"RUNNING, or COMPENSATING if the steps are to be undone."`
	Error           string            `json:"error,omitempty" doc:"Why they are to be undone."`
	CancelRequested bool              `json:"cancel_requested"`
	CreatedAt       time.Time         `json:"created_at"`
	Steps           []journalStepJSON `json:"steps" doc:"What the function has done so far, in order."`
}

type journalStepJSON struct {
	Number         int             `json:"number"`
	Kind           string          `json:"kind"`
	Name           string          `json:"name"`
	Call           string          `json:"call,omitempty"`
	ArgsHash       string          `json:"args_hash,omitempty"`
	HasUndo        bool            `json:"has_undo,omitempty"`
	Status         db.StepStatus   `json:"status"`
	Result         json.RawMessage `json:"result,omitempty"`
	Error          string          `json:"error,omitempty"`
	Attempt        int             `json:"attempt" doc:"How often its function was called."`
	Failures       int             `json:"failures" doc:"How often that failed."`
	RetryInSeconds float64         `json:"retry_in_seconds,omitempty"`
	Inherited      bool            `json:"inherited,omitempty" doc:"Whether the run took it over from the one it was forked from."`
}

func (r *codePollRequest) validate() error {
	switch {
	case !nameRe.MatchString(r.App):
		return errors.New("app must be lowercase letters, digits, '-' or '_' (max 63)")
	case !codeInstanceRe.MatchString(r.Instance):
		return errors.New("instance must be letters, digits, '.', '-' or '_' (max 128)")
	case r.Slots < 1 || r.Slots > maxCodeSlots:
		return fmt.Errorf("slots must be between 1 and %d", maxCodeSlots)
	case r.WaitSeconds < 0 || r.WaitSeconds > maxCodeWait:
		return fmt.Errorf("wait_seconds must be between 0 and %d", maxCodeWait)
	case len(r.Workflows) > maxCodeServed:
		return fmt.Errorf("a process serves at most %d functions", maxCodeServed)
	case len(r.Held) > maxCodeSlots:
		return fmt.Errorf("a process holds at most %d turns", maxCodeSlots)
	}
	for _, w := range r.Workflows {
		if !nameRe.MatchString(w.Name) || w.Version < 1 {
			return fmt.Errorf("workflow %q, version %d: not a name and a version from 1", w.Name, w.Version)
		}
	}
	return nil
}

// handlePollCode notes that a process is alive and hands it turns, waiting a
// while if there are none.
func (s *Server) handlePollCode(w http.ResponseWriter, r *http.Request) {
	var req codePollRequest
	if !s.decode(w, r, &req) {
		return
	}
	if err := req.validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if rec, ok := w.(*statusRecorder); ok {
		rec.streamed = true // it takes as long as it was asked to
	}
	ns := namespace(r)
	in := &grpcapi.PollCodeRequest{Namespace: ns, App: req.App, Instance: req.Instance, Slots: int32(req.Slots),
		WaitSeconds: req.WaitSeconds, Draining: req.Draining}
	for _, v := range req.Workflows {
		in.Serves = append(in.Serves, &grpcapi.CodeVersion{Workflow: v.Name, Version: int32(v.Version)})
	}
	for _, h := range req.Held {
		in.Held = append(in.Held, &grpcapi.HeldTask{TaskId: h.ID.String(), Attempt: int32(h.Lease)})
	}

	ctx, cancel := s.untilClosing(r.Context())
	defer cancel()
	resp, err := s.coordinator.PollCode(ctx, in)
	closing := ctx.Err() != nil && r.Context().Err() == nil
	switch {
	case closing:
		resp = &grpcapi.PollCodeResponse{} // another replica will know more
	case r.Context().Err() != nil:
		s.reportGone(ns, req.App, req.Instance)
		return
	case err != nil:
		s.writeRPCError(w, err)
		return
	}
	out := codePollJSON{Turns: make([]turnJSON, 0, len(resp.Turns))}
	for _, t := range resp.Turns {
		turn, err := s.loadTurn(r.Context(), t)
		if err != nil {
			// The process won't list the turns among those it has, so they
			// are handed out again before long.
			s.internalError(w, "Failed to load a turn", err)
			return
		}
		out.Turns = append(out.Turns, *turn)
	}
	writeJSON(w, http.StatusOK, out)
}

// reportGone tells the leader that a process hung up while it waited. That is
// what happens when it is killed; the leader finds out whether it was.
func (s *Server) reportGone(ns, app, instance string) {
	ctx, cancel := context.WithTimeout(context.Background(), codeGoneDeadline)
	defer cancel()
	if _, err := s.coordinator.PollCode(ctx, &grpcapi.PollCodeRequest{Namespace: ns, App: app, Instance: instance, Gone: true}); err != nil {
		s.log.Debug("Failed to report that a process hung up", "error", err)
	}
}

// loadTurn reads the run and its journal, once the claim of the turn is
// committed: from now on only the process that gets them adds to the journal.
func (s *Server) loadTurn(ctx context.Context, held *grpcapi.HeldTask) (*turnJSON, error) {
	id, err := uuid.Parse(held.TaskId)
	if err != nil {
		return nil, err
	}
	t, err := s.db.GetTask(ctx, id)
	if err != nil {
		return nil, err
	}
	if t == nil || t.WorkflowID == nil {
		return nil, fmt.Errorf("turn %s is gone", id)
	}
	wf, err := s.db.GetWorkflow(ctx, *t.WorkflowID)
	if err != nil {
		return nil, err
	}
	if wf == nil {
		return nil, fmt.Errorf("the run of turn %s is gone", id)
	}
	def, err := workflow.FromJSON(wf.Definition)
	if err != nil {
		return nil, err
	}
	if def.Code == nil {
		return nil, fmt.Errorf("run %s isn't code", wf.ID)
	}
	steps, err := s.db.ReadJournal(ctx, wf.ID)
	if err != nil {
		return nil, err
	}
	out := &turnJSON{ID: id, Lease: int(held.Attempt), WorkflowID: wf.ID, Workflow: wf.Type, Version: def.Code.Version, Input: wf.Input,
		Status: wf.Status, Error: wf.ErrorMessage, CancelRequested: wf.CancelRequested, CreatedAt: wf.CreatedAt,
		Steps: make([]journalStepJSON, len(steps))}
	for i, st := range steps {
		out.Steps[i] = journalStepJSON{Number: st.Number, Kind: st.Kind, Name: st.Name, Call: st.Call, ArgsHash: st.ArgsHash,
			HasUndo: st.HasUndo, Status: db.StepStatus(st.Status), Result: st.Result, Error: st.Error, Attempt: st.Attempt, Failures: st.Failures,
			RetryInSeconds: st.RetryIn, Inherited: st.Inherited}
	}
	return out, nil
}

type startCodeStepRequest struct {
	Lease    int    `json:"lease"`
	Number   int    `json:"number" doc:"Counts the run's steps, from 0."`
	Kind     string `json:"kind" doc:"run (a function the process is about to call), sleep, approval, signal or task."`
	Name     string `json:"name" doc:"Unique in the run."`
	Call     string `json:"call,omitempty" doc:"What it does, for people, such as pack(\"box-1\")."`
	ArgsHash string `json:"args_hash,omitempty" doc:"A step is only the same as one in the journal if this is the same too."`
	HasUndo  bool   `json:"has_undo,omitempty" doc:"Whether the code can undo it."`
	Attempt  int    `json:"attempt,omitempty" doc:"For kind run: which call of the function this is, from 1."`

	Seconds float64         `json:"seconds,omitempty" doc:"How long to sleep, or to wait at most. 0 is no limit."`
	Message string          `json:"message,omitempty" doc:"The question to approve."`
	Signal  string          `json:"signal,omitempty" doc:"The name of the signal to wait for."`
	Task    json.RawMessage `json:"task,omitempty" doc:"The task to run on a worker, as for POST /v1/tasks."`
}

type startedCodeStepJSON struct {
	Cancelled bool   `json:"cancelled,omitempty" doc:"The run was cancelled meanwhile. The step wasn't started."`
	Conflict  string `json:"conflict,omitempty" doc:"The step that the journal has in this place, if it is another one. The code has changed, or isn't deterministic."`
}

func (r *startCodeStepRequest) validate() error {
	switch {
	case r.Number < 0 || r.Number >= workflow.MaxCodeSteps:
		return fmt.Errorf("a run has at most %d steps", workflow.MaxCodeSteps)
	case !workflow.ValidCodeStep(r.Name):
		return errors.New("a step's name must be letters, digits, '.', '-' or '_' (max 100)")
	case len(r.ArgsHash) > 128:
		return errors.New("args_hash must have at most 128 characters")
	case r.Seconds < 0 || r.Seconds > workflow.MaxCodeWait.Seconds():
		return fmt.Errorf("seconds must be between 0 and %.0f", workflow.MaxCodeWait.Seconds())
	}
	switch r.Kind {
	case workflow.CodeRun:
		if r.Attempt < 1 {
			return errors.New("attempt must be 1 or more")
		}
	case workflow.CodeSleep:
	case workflow.CodeApproval:
		if strings.TrimSpace(r.Message) == "" || len(r.Message) > maxCodeText {
			return fmt.Errorf("message must have between 1 and %d characters", maxCodeText)
		}
	case workflow.CodeSignal:
		if !signalNameRe.MatchString(r.Signal) {
			return errors.New("signal names are letters, digits, '-' or '_'")
		}
	case workflow.CodeTask:
		if len(r.Task) == 0 {
			return errors.New("task is required")
		}
	default:
		return fmt.Errorf("unknown kind %q", r.Kind)
	}
	return nil
}

// handleStartCodeStep adds a step to the journal of a run. For a function of
// the process that is one statement, right here; what goes on without the
// process is for the leader to start.
func (s *Server) handleStartCodeStep(w http.ResponseWriter, r *http.Request) {
	var req startCodeStepRequest
	if !s.decode(w, r, &req) {
		return
	}
	if err := req.validate(); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	req.Call, req.Message = plain(req.Call, maxCodeText), plain(req.Message, maxCodeText)
	if req.Kind != workflow.CodeRun {
		resp, err := s.coordinator.StartCodeStep(r.Context(), &grpcapi.StartCodeStepRequest{
			TaskId: r.PathValue("id"), Attempt: int32(req.Lease), Namespace: namespace(r), Number: int32(req.Number), Kind: req.Kind,
			Name: req.Name, Call: req.Call, ArgsHash: req.ArgsHash, HasUndo: req.HasUndo, Seconds: req.Seconds,
			Message: req.Message, Signal: req.Signal, TaskJson: req.Task,
		})
		if err != nil {
			s.writeRPCError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, startedCodeStepJSON{Cancelled: resp.Cancelled, Conflict: resp.Conflict})
		return
	}
	turn, ok := turnOf(w, r, req.Lease)
	if !ok {
		return
	}
	started, err := s.db.StartCodeStep(r.Context(), turn, db.CodeStep{Number: req.Number, Kind: req.Kind, Name: req.Name,
		Call: req.Call, ArgsHash: req.ArgsHash, HasUndo: req.HasUndo, Attempt: req.Attempt})
	if err != nil {
		s.journalError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, startedCodeStepJSON{Cancelled: started.Cancelled, Conflict: started.Conflict})
}

type reportCodeStepRequest struct {
	Lease          int             `json:"lease"`
	Status         db.StepStatus   `json:"status" doc:"COMPLETED, FAILED, RUNNING (it failed and will be tried again), COMPENSATING (about to be undone), COMPENSATED or COMPENSATION_FAILED."`
	Result         json.RawMessage `json:"result,omitempty"`
	Error          string          `json:"error,omitempty"`
	Failures       int             `json:"failures,omitempty" doc:"How often its function has failed by now."`
	RetryInSeconds float64         `json:"retry_in_seconds,omitempty" doc:"With RUNNING: when it will be tried again."`
}

// handleReportCodeStep records what became of a step. After that the step's
// function is never called again.
func (s *Server) handleReportCodeStep(w http.ResponseWriter, r *http.Request) {
	var req reportCodeStepRequest
	if !s.decode(w, r, &req) {
		return
	}
	number, err := strconv.Atoi(r.PathValue("number"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "the number of a step must be a number")
		return
	}
	switch req.Status {
	case "COMPLETED", "FAILED", "RUNNING", "COMPENSATING", "COMPENSATED", "COMPENSATION_FAILED":
	default:
		writeError(w, http.StatusBadRequest, fmt.Sprintf("a step can't be reported as %q", req.Status))
		return
	}
	if !checkCodeResult(w, req.Result) {
		return
	}
	turn, ok := turnOf(w, r, req.Lease)
	if !ok {
		return
	}
	err = s.db.ReportCodeStep(r.Context(), turn, db.CodeStepReport{Number: number, Status: string(req.Status), Result: req.Result,
		Error: plain(req.Error, maxCodeError), Failures: req.Failures, RetryIn: time.Duration(req.RetryInSeconds * float64(time.Second))})
	if err != nil {
		s.journalError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type endCodeTurnRequest struct {
	Lease       int             `json:"lease"`
	Outcome     string          `json:"outcome" doc:"waiting (for steps to end), completed or failed (the function returned or raised), undone (all that could be), diverged (the code doesn't match the journal) or released (the process stops; another goes on)."`
	Error       string          `json:"error,omitempty"`
	Result      json.RawMessage `json:"result,omitempty" doc:"With completed: what the function returned."`
	Waiting     []int           `json:"waiting,omitempty" doc:"With waiting: the numbers of the steps. The next turn starts when all have ended."`
	WakeSeconds float64         `json:"wake_seconds,omitempty" doc:"With waiting: start the next turn after this time, whatever has ended. Needed to wait for a step of kind run, which ends in a turn only."`
}

type endedCodeTurnJSON struct {
	Cancelled bool `json:"cancelled,omitempty" doc:"The function returned, but the run was cancelled meanwhile. The turn goes on, with undoing the steps."`
}

func (s *Server) handleEndCodeTurn(w http.ResponseWriter, r *http.Request) {
	var req endCodeTurnRequest
	if !s.decode(w, r, &req) {
		return
	}
	if !checkCodeResult(w, req.Result) {
		return
	}
	if req.Outcome == "waiting" && len(req.Waiting) == 0 {
		writeError(w, http.StatusBadRequest, "waiting must say for which steps")
		return
	}
	in := &grpcapi.EndCodeTurnRequest{TaskId: r.PathValue("id"), Attempt: int32(req.Lease), Namespace: namespace(r),
		Outcome: req.Outcome, Error: plain(req.Error, maxCodeError), ResultJson: req.Result, WakeSeconds: req.WakeSeconds}
	for _, n := range req.Waiting {
		in.Waiting = append(in.Waiting, int32(n))
	}
	resp, err := s.coordinator.EndCodeTurn(r.Context(), in)
	if err != nil {
		s.writeRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, endedCodeTurnJSON{Cancelled: resp.Cancelled})
}

// turnOf reads which turn a request is about.
func turnOf(w http.ResponseWriter, r *http.Request, lease int) (db.Turn, bool) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid turn ID")
		return db.Turn{}, false
	}
	return db.Turn{TaskID: id, Attempt: lease, Namespace: namespace(r)}, true
}

func (s *Server) journalError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, db.ErrStaleTurn):
		writeError(w, http.StatusConflict, err.Error())
	case db.IsRefused(err):
		writeError(w, http.StatusBadRequest, "the database can't store this step: "+err.Error())
	default:
		s.internalError(w, "Failed to write to a journal", err)
	}
}

func checkCodeResult(w http.ResponseWriter, result json.RawMessage) bool {
	if len(result) > workflow.MaxCodeResult {
		writeError(w, http.StatusRequestEntityTooLarge,
			fmt.Sprintf("the result has %d bytes as JSON; at most %d are kept", len(result), workflow.MaxCodeResult))
		return false
	}
	return true
}

// plain makes what a program wrote fit to be stored: Postgres takes no NUL
// characters.
func plain(s string, limit int) string {
	s = strings.ReplaceAll(s, "\x00", "\uFFFD")
	if len(s) > limit {
		s = strings.ToValidUTF8(s[:limit], "") + "…"
	}
	return s
}

// --- Showing them ---

// codeStateJSON is what a run of code has besides its steps.
type codeStateJSON struct {
	App         string          `json:"app"`
	Version     int             `json:"version" doc:"Of the code. Only processes that serve this version go on with the run."`
	Turn        int             `json:"turn" doc:"Counts the times that a process took the run, from its start or from where it had to wait."`
	State       string          `json:"state,omitempty" doc:"running (a process has it), queued (waits for a process that serves it) or waiting (for one of its steps). Omitted once the run has ended."`
	Result      json.RawMessage `json:"result,omitempty" doc:"What the function returned. Omitted if it is larger than 16 KiB."`
	ResultBytes int             `json:"result_bytes,omitempty"`
}

// maxShownResult is how large a result may be to be shown with a run.
const maxShownResult = 16 << 10

// codeState describes a run of code, or returns nil if it isn't one.
func (s *Server) codeState(ctx context.Context, wf *db.Workflow) (*codeStateJSON, error) {
	def, err := workflow.FromJSON(wf.Definition)
	if err != nil || def.Code == nil {
		return nil, nil // a definition that can't be read is no reason to hide the run
	}
	run, err := s.db.GetCodeRun(ctx, wf.ID)
	if err != nil || run == nil {
		return nil, err
	}
	out := &codeStateJSON{App: def.Code.App, Version: def.Code.Version, Turn: run.Turn, ResultBytes: len(run.Result)}
	if len(run.Result) <= maxShownResult {
		out.Result = run.Result
	}
	live := run.TaskStatus == string(db.StatusQueued) || run.TaskStatus == string(db.StatusStarted)
	switch {
	case wf.Status.Terminal():
	case live && run.Held:
		out.State = "running"
	case live:
		out.State = "queued"
	default:
		out.State = "waiting"
	}
	return out, nil
}
