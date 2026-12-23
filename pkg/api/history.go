package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/history"
	"github.com/google/uuid"
)

// historyJSON is one page of what happened to a run.
type historyJSON struct {
	Recording history.Recording  `json:"recording" doc:"full; partial if the run was already going when Conductor began to record history, with the state it was in then as a start; or none if it had finished by then."`
	Total     int                `json:"total" doc:"The entries of the whole history so far. A client that follows a run and has fewer after the last page missed one that was committed late, and should read again from the start."`
	Entries   []historyEntryJSON `json:"entries"`
}

type historyEntryJSON struct {
	Seq       int64      `json:"seq" doc:"Orders the entries, and names this moment in GET /v1/workflows/{id}/history/{seq}. The numbers of one run have gaps."`
	At        time.Time  `json:"at"`
	Event     string     `json:"event" doc:"What happened to what, such as run.started, step.completed, item.failed, task.retrying, agent.turn or signal.received."`
	Text      string     `json:"text" doc:"The same in words."`
	Status    string     `json:"status,omitempty" doc:"What the run, step, item, task or agent is from then on."`
	Step      string     `json:"step,omitempty"`
	Item      *int       `json:"item,omitempty" doc:"The index of the item, in a step with for_each."`
	Undo      bool       `json:"undo,omitempty" doc:"Whether the task compensates the step."`
	TaskID    *uuid.UUID `json:"task_id,omitempty"`
	Attempt   int        `json:"attempt,omitempty"`
	WorkerID  int64      `json:"worker_id,omitempty"`
	Error     string     `json:"error,omitempty" doc:"Cut off after 500 characters; the task has it all."`
	DecidedBy string     `json:"decided_by,omitempty"`
}

func toHistoryEntryJSON(e *history.Entry) historyEntryJSON {
	out := historyEntryJSON{Seq: e.Seq, At: e.At, Event: e.Event, Text: e.Text(), Status: e.Status, Step: e.Step, Item: e.Item,
		Undo: e.Undo, TaskID: e.TaskID, Attempt: e.Attempt, WorkerID: e.WorkerID, Error: e.Error}
	if e.Event == "step.decided" {
		out.DecidedBy = e.Detail.By
	}
	return out
}

// asOfJSON is the moment of its history that a run is shown at.
type asOfJSON struct {
	Seq int64     `json:"seq"`
	At  time.Time `json:"at"`
}

// stepAttemptJSON is one attempt of a step's task, as far as it had got.
type stepAttemptJSON struct {
	Attempt   int           `json:"attempt"`
	Status    db.TaskStatus `json:"status" doc:"QUEUED while it is on its way to a worker."`
	WorkerID  int64         `json:"worker_id,omitempty"`
	Error     string        `json:"error,omitempty"`
	PickedAt  time.Time     `json:"picked_at"`
	StartedAt *time.Time    `json:"started_at,omitempty"`
	EndedAt   *time.Time    `json:"ended_at,omitempty"`
}

func (s *Server) handleListHistory(w http.ResponseWriter, r *http.Request) {
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	after, err := int64(0), error(nil)
	if v := r.URL.Query().Get("after"); v != "" {
		if after, err = strconv.ParseInt(v, 10, 64); err != nil || after < 0 {
			writeError(w, http.StatusBadRequest, "after must be the seq of an entry")
			return
		}
	}
	wf := s.requireWorkflow(w, r)
	if wf == nil {
		return
	}
	// Counted first: an entry that is added in between is then in excess, and
	// not missing.
	extent, err := s.db.GetHistoryExtent(r.Context(), wf.ID)
	if err != nil {
		s.internalError(w, "Failed to count history", err)
		return
	}
	entries, err := s.db.ListHistory(r.Context(), wf.ID, after, limit)
	if err != nil {
		s.internalError(w, "Failed to list history", err)
		return
	}
	out := historyJSON{Recording: extent.Recording, Total: extent.Entries, Entries: make([]historyEntryJSON, len(entries))}
	for i := range entries {
		out.Entries[i] = toHistoryEntryJSON(&entries[i])
	}
	writeJSON(w, http.StatusOK, out)
}

// requireWorkflow loads the run in the path, or answers that there is none.
func (s *Server) requireWorkflow(w http.ResponseWriter, r *http.Request) *db.Workflow {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid workflow ID")
		return nil
	}
	wf, err := s.db.GetWorkflow(r.Context(), id)
	if err != nil {
		s.internalError(w, "Failed to get workflow", err)
		return nil
	}
	if wf == nil || wf.Namespace != namespace(r) {
		writeError(w, http.StatusNotFound, "workflow not found")
		return nil
	}
	return wf
}

// handleGetWorkflowAt shows a run as it was right after one of its changes.
func (s *Server) handleGetWorkflowAt(w http.ResponseWriter, r *http.Request) {
	seq, err := strconv.ParseInt(r.PathValue("seq"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "seq must be a number")
		return
	}
	wf := s.requireWorkflow(w, r)
	if wf == nil {
		return
	}
	then := s.replayUntil(w, r, wf.ID, seq)
	if then == nil {
		return
	}
	steps, err := s.db.GetStepStates(r.Context(), wf.ID)
	if err != nil {
		s.internalError(w, "Failed to get workflow steps", err)
		return
	}
	writeJSON(w, http.StatusOK, workflowAt(wf, steps, then))
}

// replayUntil returns a run as it was right after an entry of its history,
// or answers that there is no such entry.
func (s *Server) replayUntil(w http.ResponseWriter, r *http.Request, id uuid.UUID, seq int64) *history.Run {
	entries, err := s.db.HistoryUntil(r.Context(), id, seq)
	if err != nil {
		s.internalError(w, "Failed to read history", err)
		return nil
	}
	if len(entries) == 0 || entries[len(entries)-1].Seq != seq {
		s.noSuchMoment(w, r, id)
		return nil
	}
	return history.Replay(entries)
}

func (s *Server) noSuchMoment(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	extent, err := s.db.GetHistoryExtent(r.Context(), id)
	if err != nil {
		s.internalError(w, "Failed to count history", err)
		return
	}
	msg := "the workflow's history has no entry with this seq"
	if extent.Recording == history.RecordedNone {
		msg = "the workflow has no history: it finished before Conductor began to record it"
	}
	writeError(w, http.StatusNotFound, msg)
}

// workflowAt is a run as its history says it was. What never changes comes
// from the run as it is now: its input, its steps' order and names, and the
// outputs of the steps that had completed by then.
func workflowAt(wf *db.Workflow, now []*db.StepState, then *history.Run) workflowJSON {
	past := *wf
	past.Status, past.ErrorMessage, past.CancelRequested = db.WorkflowStatus(then.Status), then.Error, then.CancelRequested
	past.UpdatedAt = then.At
	out := toWorkflowJSON(&past, now, nil)
	out.AsOf = &asOfJSON{Seq: then.Seq, At: then.At}
	steps := out.Steps
	out.Steps = nil
	for i := range steps {
		was := then.Steps[steps[i].Name]
		if was == nil && steps[i].Kind != "" {
			continue // the code hadn't come to it: nobody knew of it yet
		}
		out.Steps = append(out.Steps, stepAt(&steps[i], was))
	}
	return out
}

func stepAt(now *stepJSON, then *history.Step) stepJSON {
	out := stepJSON{Name: now.Name, DependsOn: now.DependsOn, Status: "PENDING"}
	if then == nil {
		return out
	}
	out.Status, out.TaskStatus, out.Error = db.StepStatus(then.Status), then.TaskStatus(), then.Error()
	out.StartedAt, out.EndedAt, out.InheritedFrom = then.StartedAt, then.EndedAt, then.InheritedFrom
	out.Items = then.ItemCounts()
	if then.HasResult() {
		out.Outputs, out.Result, out.ResultBytes = now.Outputs, now.Result, now.ResultBytes
	}
	out.Kind, out.Call, out.Attempt, out.RetryAt = now.Kind, now.Call, then.Attempt, then.RetryAt
	if t := then.Task; t != nil {
		out.TaskID = &t.ID
		for _, a := range t.Attempts {
			out.Attempts = append(out.Attempts, stepAttemptJSON{Attempt: a.Number, Status: db.TaskStatus(a.Status), WorkerID: a.WorkerID,
				Error: a.Error, PickedAt: a.PickedAt, StartedAt: a.StartedAt, EndedAt: a.EndedAt})
		}
	}
	if c := then.Compensation; c != nil {
		out.CompensationTaskID, out.CompensationTaskStatus = &c.ID, c.Status
	}
	if v := then.Wait; v != nil {
		out.Wait = &waitJSON{Kind: v.Kind, Message: v.Message, Deadline: v.Deadline, DecidedBy: v.By,
			Waiting: then.Status == "RUNNING" && v.Decision == ""}
	}
	if a := then.Agent; a != nil {
		out.AgentRunID, out.Agent = &a.ID, &agentStateJSON{Turn: a.Turn, Phase: a.Phase, ToolCalls: a.ToolCalls}
	}
	return out
}

// itemsAt is the items of a step as they were. Before the step had any, there
// are none.
func itemsAt(now []itemJSON, then *history.Step) []itemJSON {
	if then == nil || len(then.Items) == 0 {
		return []itemJSON{}
	}
	out := make([]itemJSON, 0, len(now))
	for _, it := range now[:min(len(now), len(then.Items))] {
		was := &then.Items[it.Index]
		past := itemJSON{Index: it.Index, Value: it.Value, Status: db.StepStatus(was.Status), Error: was.Error()}
		if was.HasResult() {
			past.Outputs = it.Outputs
		}
		if t := was.Task; t != nil {
			past.TaskID, past.TaskStatus = &t.ID, t.Status
		}
		if c := was.Compensation; c != nil {
			past.CompensationTaskID, past.CompensationTaskStatus = &c.ID, c.Status
		}
		if a := was.Agent; a != nil {
			past.AgentRunID, past.TaskStatus = &a.ID, a.Status
		}
		out = append(out, past)
	}
	return out
}

// --- Forks ---

// forkOriginJSON is the run that another branched off from.
type forkOriginJSON struct {
	ID      uuid.UUID `json:"id"`
	Step    string    `json:"step" doc:"The step from which on everything ran anew."`
	Deleted bool      `json:"deleted,omitempty" doc:"Whether the original run is gone. Only told when getting one run."`
}

// forkJSON is a run that branched off.
type forkJSON struct {
	ID        uuid.UUID         `json:"id"`
	Step      string            `json:"step"`
	Status    db.WorkflowStatus `json:"status"`
	CreatedAt time.Time         `json:"created_at"`
}

// maxForks is how many forks a run lists.
const maxForks = 100

// addLineage tells which run this one is from, and which are from it.
func (s *Server) addLineage(ctx context.Context, out *workflowJSON) error {
	if o := out.ForkedFrom; o != nil {
		original, err := s.db.GetWorkflow(ctx, o.ID)
		if err != nil {
			return err
		}
		o.Deleted = original == nil
	}
	forks, err := s.db.ListForks(ctx, out.ID, maxForks)
	for _, f := range forks {
		out.Forks = append(out.Forks, forkJSON{ID: f.ID, Step: f.Step, Status: f.Status, CreatedAt: f.CreatedAt})
	}
	return err
}

type forkRequest struct {
	FromStep       string          `json:"from_step" doc:"This step and everything after it run anew. What else had completed, and was not undone, keeps its result."`
	Version        int             `json:"version,omitempty" doc:"The definition's version; the original run's if omitted."`
	Input          json.RawMessage `json:"input,omitempty" doc:"An object with the inputs to change. The others stay as they were."`
	IdempotencyKey string          `json:"idempotency_key,omitempty" doc:"Forking again with the same key returns the first fork instead of starting another."`
}

func (s *Server) handleForkWorkflow(w http.ResponseWriter, r *http.Request) {
	var req forkRequest
	if !s.decode(w, r, &req) {
		return
	}
	if req.FromStep == "" {
		writeError(w, http.StatusBadRequest, "from_step is required")
		return
	}
	resp, err := s.coordinator.ForkWorkflow(r.Context(), &grpcapi.ForkWorkflowRequest{
		WorkflowId:     r.PathValue("id"),
		Namespace:      namespace(r),
		FromStep:       req.FromStep,
		Version:        int32(req.Version),
		InputJson:      string(req.Input),
		IdempotencyKey: idempotencyKey(req.IdempotencyKey),
	})
	if err != nil {
		s.writeRPCError(w, err)
		return
	}
	s.respondWithWorkflow(w, r, resp.WorkflowId, createdOr(resp.Created))
}
