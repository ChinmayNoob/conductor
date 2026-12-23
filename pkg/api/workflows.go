package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/grpcapi"
	"github.com/ChinmayNoob/conductor/pkg/tracing"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
	"gopkg.in/yaml.v3"
)

// --- Definitions ---

type definitionJSON struct {
	Name        string                    `json:"name"`
	Version     int                       `json:"version"`
	Description string                    `json:"description,omitempty"`
	Steps       int                       `json:"steps"`
	Code        *workflow.CodeSpec        `json:"code,omitempty" doc:"For a workflow that is code: where the function is. It has no steps beforehand."`
	Inputs      map[string]workflow.Input `json:"inputs,omitempty" doc:"Omitted if the workflow declares none and so accepts any."`
	Tool        bool                      `json:"tool,omitempty" doc:"Whether AI tools see it as a tool of its own, over MCP."`
	CreatedAt   time.Time                 `json:"created_at"`
	Definition  *workflow.Definition      `json:"definition,omitempty"`
}

func toDefinitionJSON(d *db.Definition, full bool) (definitionJSON, error) {
	def, err := workflow.FromJSON(d.Spec)
	if err != nil {
		return definitionJSON{}, err
	}
	out := definitionJSON{Name: d.Name, Version: d.Version, Description: def.Description, Steps: len(def.Steps), Code: def.Code,
		Inputs: def.Inputs, Tool: def.Tool, CreatedAt: d.CreatedAt}
	if full {
		out.Definition = def
	}
	return out, nil
}

// handleSaveDefinition stores a workflow definition sent as YAML or JSON.
// Re-sending an unchanged definition returns the existing version (200)
// instead of creating a new one (201).
func (s *Server) handleSaveDefinition(w http.ResponseWriter, r *http.Request) {
	body, ok := s.readBody(w, r)
	if !ok {
		return
	}
	def, err := workflow.Parse(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	spec, err := json.Marshal(def)
	if err != nil {
		s.internalError(w, "Failed to encode definition", err)
		return
	}
	stored, created, err := s.db.SaveDefinition(r.Context(), namespace(r), def.Name, spec)
	if errors.Is(err, db.ErrOldCode) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		s.internalError(w, "Failed to save definition", err)
		return
	}
	out, err := toDefinitionJSON(stored, true)
	if err != nil {
		s.internalError(w, "Failed to decode definition", err)
		return
	}
	writeJSON(w, createdOr(created), out)
}

func (s *Server) handleListDefinitions(w http.ResponseWriter, r *http.Request) {
	defs, err := s.db.ListDefinitions(r.Context(), namespace(r))
	if err != nil {
		s.internalError(w, "Failed to list definitions", err)
		return
	}
	out := make([]definitionJSON, 0, len(defs))
	for _, d := range defs {
		j, err := toDefinitionJSON(d, false)
		if err != nil {
			s.internalError(w, "Failed to decode definition", err)
			return
		}
		out = append(out, j)
	}
	writeJSON(w, http.StatusOK, out)
}

// handleGetDefinition returns a definition (?version=N, default latest).
// With ?format=yaml it returns just the definition as YAML.
func (s *Server) handleGetDefinition(w http.ResponseWriter, r *http.Request) {
	version := 0
	if v := r.URL.Query().Get("version"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "version must be a positive integer")
			return
		}
		version = n
	}
	d, err := s.db.GetDefinition(r.Context(), namespace(r), r.PathValue("name"), version)
	if err != nil {
		s.internalError(w, "Failed to get definition", err)
		return
	}
	if d == nil {
		writeError(w, http.StatusNotFound, "workflow definition not found")
		return
	}
	out, err := toDefinitionJSON(d, true)
	if err != nil {
		s.internalError(w, "Failed to decode definition", err)
		return
	}
	if r.URL.Query().Get("format") == "yaml" {
		b, err := yaml.Marshal(out.Definition)
		if err != nil {
			s.internalError(w, "Failed to encode YAML", err)
			return
		}
		w.Header().Set("Content-Type", "application/yaml")
		_, _ = w.Write(b)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// --- Runs ---

type workflowJSON struct {
	ID              uuid.UUID         `json:"id"`
	Namespace       string            `json:"namespace"`
	Workflow        string            `json:"workflow"`
	Version         *int              `json:"version,omitempty"`
	Status          db.WorkflowStatus `json:"status"`
	Input           json.RawMessage   `json:"input"`
	ErrorMessage    string            `json:"error_message,omitempty"`
	CancelRequested bool              `json:"cancel_requested"`
	IdempotencyKey  string            `json:"idempotency_key,omitempty"`
	TraceID         string            `json:"trace_id,omitempty"`
	Spend           *spendJSON        `json:"llm_spend,omitempty"`
	CreatedAt       time.Time         `json:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at"`
	ForkedFrom      *forkOriginJSON   `json:"forked_from,omitempty" doc:"For a run that branched off from another."`
	Forks           []forkJSON        `json:"forks,omitempty" doc:"The latest runs that branched off from this one. Only told when getting one run."`
	Code            *codeStateJSON    `json:"code,omitempty" doc:"For a workflow that is code. Only told when getting one run."`
	AsOf            *asOfJSON         `json:"as_of,omitempty" doc:"Set when this is not the run as it is, but as it was."`
	Steps           []stepJSON        `json:"steps,omitempty"`
}

type stepJSON struct {
	Name                   string            `json:"name"`
	Status                 db.StepStatus     `json:"status"`
	DependsOn              []string          `json:"depends_on,omitempty"`
	TaskID                 *uuid.UUID        `json:"task_id,omitempty"`
	TaskStatus             string            `json:"task_status,omitempty"`
	Error                  string            `json:"error,omitempty"`
	Outputs                map[string]string `json:"outputs,omitempty"`
	CompensationTaskID     *uuid.UUID        `json:"compensation_task_id,omitempty"`
	CompensationTaskStatus string            `json:"compensation_task_status,omitempty"`
	Wait                   *waitJSON         `json:"wait,omitempty"` // approval and signal steps
	AgentRunID             *uuid.UUID        `json:"agent_run_id,omitempty"`
	Agent                  *agentStateJSON   `json:"agent,omitempty" doc:"For an agent step: how far its agent is."`
	Items                  map[string]int    `json:"items,omitempty" doc:"For a step with for_each: how many of its items have each status."`
	InheritedFrom          *uuid.UUID        `json:"inherited_from,omitempty" doc:"The run that did the step's work, if a fork took over its result."`
	// Steps of code.
	Kind        string          `json:"kind,omitempty" doc:"For a step of a workflow that is code: run, sleep, approval, signal or task."`
	Call        string          `json:"call,omitempty" doc:"What it does, such as pack(\"box-1\")."`
	Attempt     int             `json:"attempt,omitempty" doc:"For kind run: how often its function was called."`
	RetryAt     *time.Time      `json:"retry_at,omitempty" doc:"When a function that failed is called again."`
	Result      json.RawMessage `json:"result,omitempty" doc:"What the function got back. Omitted if it is larger than 16 KiB."`
	ResultBytes int             `json:"result_bytes,omitempty"`
	// Only of a run as it was: the present has the task for these.
	StartedAt *time.Time        `json:"started_at,omitempty" doc:"Only of a run as it was at a point of its history."`
	EndedAt   *time.Time        `json:"ended_at,omitempty" doc:"Only of a run as it was at a point of its history."`
	Attempts  []stepAttemptJSON `json:"attempts,omitempty" doc:"Only of a run as it was at a point of its history."`
}

// waitJSON is what a waiting step waits for, and how it was decided.
type waitJSON struct {
	Kind      string     `json:"kind"`              // approval, signal or sleep
	Message   string     `json:"message,omitempty"` // approval: the question; signal: its name
	Deadline  *time.Time `json:"deadline,omitempty"`
	Waiting   bool       `json:"waiting"`
	DecidedBy string     `json:"decided_by,omitempty"`
}

// agentStateJSON is how far an agent is. Its conversation is a route of its
// own.
type agentStateJSON struct {
	Turn      int    `json:"turn"`
	Phase     string `json:"phase" doc:"think (a model call) or act (tool calls)."`
	ToolCalls int    `json:"tool_calls"`
}

func agentOf(st *db.StepState) *agentStateJSON {
	if st.AgentTurn == 0 {
		return nil
	}
	return &agentStateJSON{Turn: st.AgentTurn, Phase: st.AgentPhase, ToolCalls: st.AgentToolCalls}
}

func toWorkflowJSON(wf *db.Workflow, steps []*db.StepState, items map[uuid.UUID]map[string]int) workflowJSON {
	out := workflowJSON{
		ID: wf.ID, Namespace: wf.Namespace, Workflow: wf.Type, Version: wf.DefinitionVersion, Status: wf.Status,
		Input: wf.Input, ErrorMessage: wf.ErrorMessage, CancelRequested: wf.CancelRequested,
		IdempotencyKey: userKey(wf.IdempotencyKey), TraceID: tracing.TraceID(wf.TraceParent),
		CreatedAt: wf.CreatedAt, UpdatedAt: wf.UpdatedAt,
	}
	if wf.ForkedFrom != nil {
		out.ForkedFrom = &forkOriginJSON{ID: *wf.ForkedFrom, Step: wf.ForkedAt}
	}
	deps := map[string][]string{}
	if def, err := workflow.FromJSON(wf.Definition); err == nil && wf.Definition != nil {
		for _, st := range def.Steps {
			deps[st.Name] = st.DependsOn
		}
	}
	for _, st := range steps {
		if st.Kind != "" {
			st.Outputs = nil // they are in the result
		}
		out.Steps = append(out.Steps, stepJSON{
			Name: st.Name, Status: st.Status, DependsOn: deps[st.Name], TaskID: st.TaskID,
			TaskStatus: st.TaskStatus, Error: st.TaskError, Outputs: st.Outputs,
			CompensationTaskID: st.CompensationTaskID, CompensationTaskStatus: st.CompensationStatus,
			Wait: waitOf(st), AgentRunID: st.AgentRunID, Agent: agentOf(st), Items: items[st.ID], InheritedFrom: st.InheritedFrom,
			Kind: st.Kind, Call: st.Call, Attempt: st.Attempt, RetryAt: st.RetryAt, Result: st.Result, ResultBytes: st.ResultBytes,
		})
	}
	return out
}

type createWorkflowRequest struct {
	Workflow       string          `json:"workflow" doc:"The definition's name."`
	Version        int             `json:"version,omitempty" doc:"The definition's version; the latest if omitted."`
	Input          json.RawMessage `json:"input,omitempty" doc:"An object with the workflow's inputs."`
	IdempotencyKey string          `json:"idempotency_key,omitempty" doc:"Starting again with the same key returns the first run instead of starting another."`
}

func (s *Server) handleCreateWorkflow(w http.ResponseWriter, r *http.Request) {
	var req createWorkflowRequest
	if !s.decode(w, r, &req) {
		return
	}
	if req.Workflow == "" {
		writeError(w, http.StatusBadRequest, "workflow (the definition name) is required")
		return
	}
	resp, err := s.coordinator.SubmitWorkflow(r.Context(), &grpcapi.WorkflowRequest{
		Namespace:      namespace(r),
		Name:           req.Workflow,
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

func (s *Server) respondWithWorkflow(w http.ResponseWriter, r *http.Request, rawID string, code int) {
	id, err := uuid.Parse(rawID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid workflow ID")
		return
	}
	out, err := s.loadWorkflow(r.Context(), namespace(r), id)
	if err != nil {
		s.internalError(w, "Failed to get workflow", err)
		return
	}
	if out == nil {
		writeError(w, http.StatusNotFound, "workflow not found")
		return
	}
	writeJSON(w, code, out)
}

// loadWorkflow reads a run's detail view, or nil if the namespace has no
// such run.
func (s *Server) loadWorkflow(ctx context.Context, ns string, id uuid.UUID) (*workflowJSON, error) {
	wf, err := s.db.GetWorkflow(ctx, id)
	if err != nil || wf == nil || wf.Namespace != ns {
		return nil, err
	}
	steps, err := s.db.GetStepStates(ctx, id)
	if err != nil {
		return nil, err
	}
	items, err := s.db.CountItems(ctx, id)
	if err != nil {
		return nil, err
	}
	spend, err := s.db.WorkflowSpend(ctx, id)
	if err != nil {
		return nil, err
	}
	out := toWorkflowJSON(wf, steps, items)
	if spend.Tokens > 0 {
		out.Spend = &spendJSON{Tokens: spend.Tokens, CostUSD: spend.CostUSD}
	}
	if out.Code, err = s.codeState(ctx, wf); err != nil {
		return nil, err
	}
	return &out, s.addLineage(ctx, &out)
}

func (s *Server) handleGetWorkflow(w http.ResponseWriter, r *http.Request) {
	s.respondWithWorkflow(w, r, r.PathValue("id"), http.StatusOK)
}

// itemJSON is one item of a step with for_each.
type itemJSON struct {
	Index                  int               `json:"index"`
	Value                  json.RawMessage   `json:"value"`
	Status                 db.StepStatus     `json:"status"`
	TaskID                 *uuid.UUID        `json:"task_id,omitempty"`
	TaskStatus             string            `json:"task_status,omitempty"`
	Error                  string            `json:"error,omitempty"`
	Outputs                map[string]string `json:"outputs,omitempty"`
	CompensationTaskID     *uuid.UUID        `json:"compensation_task_id,omitempty"`
	CompensationTaskStatus string            `json:"compensation_task_status,omitempty"`
	AgentRunID             *uuid.UUID        `json:"agent_run_id,omitempty"`
}

func (s *Server) handleListItems(w http.ResponseWriter, r *http.Request) {
	seq := int64(0)
	if at := r.URL.Query().Get("at"); at != "" {
		var err error
		if seq, err = strconv.ParseInt(at, 10, 64); err != nil || seq < 1 {
			writeError(w, http.StatusBadRequest, "at must be the seq of an entry of the run's history")
			return
		}
	}
	wf := s.requireWorkflow(w, r)
	if wf == nil {
		return
	}
	steps, err := s.db.GetWorkflowSteps(r.Context(), wf.ID)
	if err != nil {
		s.internalError(w, "Failed to get workflow steps", err)
		return
	}
	at := slices.IndexFunc(steps, func(st *db.WorkflowStep) bool { return st.Name == r.PathValue("step") })
	if at < 0 {
		writeError(w, http.StatusNotFound, "the workflow has no such step")
		return
	}
	items, err := s.db.GetStepItems(r.Context(), steps[at].ID, true)
	if err != nil {
		s.internalError(w, "Failed to list step items", err)
		return
	}
	out := make([]itemJSON, len(items))
	for i, it := range items {
		out[i] = itemJSON{Index: it.Index, Value: it.Value, Status: db.StepStatus(it.Status), TaskID: it.TaskID, TaskStatus: it.TaskStatus,
			Error: it.Error, Outputs: it.Outputs, CompensationTaskID: it.CompensationTaskID,
			CompensationTaskStatus: it.CompensationStatus, AgentRunID: it.AgentRunID}
	}
	if seq > 0 {
		then := s.replayUntil(w, r, wf.ID, seq)
		if then == nil {
			return
		}
		out = itemsAt(out, then.Steps[steps[at].Name])
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleListWorkflows(w http.ResponseWriter, r *http.Request) {
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	workflows, err := s.db.ListWorkflows(r.Context(), db.WorkflowFilter{
		Namespace: namespace(r), Status: db.WorkflowStatus(q.Get("status")), Name: q.Get("workflow"), Limit: limit,
	})
	if err != nil {
		s.internalError(w, "Failed to list workflows", err)
		return
	}
	out := make([]workflowJSON, 0, len(workflows))
	for _, wf := range workflows {
		out = append(out, toWorkflowJSON(wf, nil, nil))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleCancelWorkflow(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusBadRequest, "invalid workflow ID")
		return
	}
	resp, err := s.coordinator.CancelWorkflow(r.Context(), &grpcapi.CancelWorkflowRequest{WorkflowId: id, Namespace: namespace(r)})
	if err != nil {
		s.writeRPCError(w, err)
		return
	}
	if !resp.Cancelled {
		writeError(w, http.StatusConflict, "workflow has already finished")
		return
	}
	s.respondWithWorkflow(w, r, id, http.StatusAccepted)
}

// spendJSON is model usage summed over a workflow run's tasks.
type spendJSON struct {
	Tokens  int64   `json:"tokens"`
	CostUSD float64 `json:"cost_usd"`
}

func waitOf(st *db.StepState) *waitJSON {
	if st.WaitKind == "" {
		return nil
	}
	return &waitJSON{Kind: st.WaitKind, Message: st.WaitMessage, Deadline: st.WaitDeadline,
		Waiting: st.Status == db.StepStatus("RUNNING") && st.TaskStatus == "", DecidedBy: st.DecidedBy}
}

type decisionRequest struct {
	Comment string `json:"comment,omitempty"`
}

// handleDecideStep approves or rejects a waiting approval step.
func (s *Server) handleDecideStep(approve bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req decisionRequest
		if r.ContentLength != 0 && !s.decode(w, r, &req) {
			return
		}
		_, err := s.coordinator.DecideStep(r.Context(), &grpcapi.DecideStepRequest{
			WorkflowId: r.PathValue("id"), Namespace: namespace(r), Step: r.PathValue("step"),
			Approve: approve, Comment: req.Comment, DecidedBy: keyName(r),
		})
		if err != nil {
			s.writeRPCError(w, err)
			return
		}
		s.respondWithWorkflow(w, r, r.PathValue("id"), http.StatusOK)
	}
}

// handleSignal sends a signal (a JSON object) to a run.
func (s *Server) handleSignal(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !signalNameRe.MatchString(name) {
		writeError(w, http.StatusBadRequest, "signal names are letters, digits, '-' or '_'")
		return
	}
	body, ok := s.readBody(w, r)
	if !ok {
		return
	}
	resp, err := s.coordinator.SignalWorkflow(r.Context(), &grpcapi.SignalRequest{
		WorkflowId: r.PathValue("id"), Namespace: namespace(r), Name: name, PayloadJson: body, SentBy: keyName(r),
	})
	if err != nil {
		s.writeRPCError(w, err)
		return
	}
	code := http.StatusOK
	if !resp.Delivered {
		code = http.StatusAccepted // kept until a step waits for it
	}
	writeJSON(w, code, signalJSON{Delivered: resp.Delivered})
}

type signalJSON struct {
	Delivered bool `json:"delivered" doc:"Whether a step was waiting for the signal; otherwise it is kept for one."`
}

type approvalJSON struct {
	WorkflowID uuid.UUID  `json:"workflow_id"`
	Workflow   string     `json:"workflow"`
	Step       string     `json:"step"`
	Message    string     `json:"message"`
	Deadline   *time.Time `json:"deadline,omitempty"`
	OnTimeout  string     `json:"on_timeout,omitempty"`
	Since      time.Time  `json:"since"`
}

// handleListApprovals lists approval steps waiting in the namespace.
func (s *Server) handleListApprovals(w http.ResponseWriter, r *http.Request) {
	list, err := s.db.ListWaiting(r.Context(), namespace(r), db.WaitApproval)
	if err != nil {
		s.internalError(w, "Failed to list approvals", err)
		return
	}
	out := make([]approvalJSON, 0, len(list))
	for _, a := range list {
		out = append(out, approvalJSON{WorkflowID: a.WorkflowID, Workflow: a.Workflow, Step: a.Step,
			Message: a.Message, Deadline: a.Deadline, OnTimeout: a.OnTimeout, Since: a.Since})
	}
	writeJSON(w, http.StatusOK, out)
}

var signalNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$`)

// keyName names the API key that made a request, for the record.
func keyName(r *http.Request) string {
	if k, _ := r.Context().Value(apiKeyCtxKey).(*db.APIKey); k != nil {
		return k.Name
	}
	return ""
}

type agentRunJSON struct {
	ID         uuid.UUID       `json:"id"`
	WorkflowID uuid.UUID       `json:"workflow_id"`
	Status     string          `json:"status"`
	Turn       int             `json:"turn"`
	Phase      string          `json:"phase" doc:"think (a model call) or act (tool calls)."`
	ToolCalls  int             `json:"tool_calls"`
	Answer     string          `json:"answer"`
	Error      string          `json:"error"`
	Deadline   *time.Time      `json:"deadline"`
	Messages   json.RawMessage `json:"messages" doc:"The conversation so far."`
	Tasks      []agentCallJSON `json:"tasks"`
	Spend      spendJSON       `json:"llm_spend"`
	CreatedAt  time.Time       `json:"created_at"`
	UpdatedAt  time.Time       `json:"updated_at"`
}

// agentCallJSON is one model or tool call: a task.
type agentCallJSON struct {
	TaskID     uuid.UUID     `json:"task_id"`
	Turn       int           `json:"turn"`
	Role       string        `json:"role" doc:"llm, tool, or list for an MCP server's tools."`
	ToolCallID string        `json:"tool_call_id,omitempty"`
	Command    string        `json:"command"`
	Status     db.TaskStatus `json:"status"`
	Attempt    int           `json:"attempt"`
}

// handleGetAgentRun shows an agent run: its progress, the conversation, and
// every model and tool call it made (each a task).
func (s *Server) handleGetAgentRun(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid agent run ID")
		return
	}
	run, err := s.db.GetAgentRun(r.Context(), id)
	if err != nil {
		s.internalError(w, "Failed to get agent run", err)
		return
	}
	if run == nil || run.Namespace != namespace(r) {
		writeError(w, http.StatusNotFound, "agent run not found")
		return
	}
	tasks, err := s.db.AgentTasks(r.Context(), id, 0)
	if err != nil {
		s.internalError(w, "Failed to list agent tasks", err)
		return
	}
	spend, err := s.db.AgentRunSpend(r.Context(), id)
	if err != nil {
		s.internalError(w, "Failed to sum agent spend", err)
		return
	}
	calls := make([]agentCallJSON, 0, len(tasks))
	for _, t := range tasks {
		calls = append(calls, agentCallJSON{TaskID: t.ID, Turn: t.AgentTurn, Role: t.AgentRole, ToolCallID: t.ToolCallID,
			Command: t.Data, Status: t.Status, Attempt: t.Attempt})
	}
	writeJSON(w, http.StatusOK, agentRunJSON{
		ID: run.ID, WorkflowID: run.WorkflowID, Status: run.Status, Turn: run.Turn, Phase: run.Phase,
		ToolCalls: run.ToolCalls, Answer: run.Answer, Error: run.Error, Deadline: run.Deadline,
		Messages: run.Messages, Tasks: calls, Spend: spendJSON{Tokens: spend.Tokens, CostUSD: spend.CostUSD},
		CreatedAt: run.CreatedAt, UpdatedAt: run.UpdatedAt,
	})
}
