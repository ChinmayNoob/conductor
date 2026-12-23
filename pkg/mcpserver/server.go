// Package mcpserver lets AI tools such as Claude and Cursor run workflows
// over the Model Context Protocol (MCP).
//
// It is a client of Conductor's HTTP API and has no access of its own: every
// call carries the caller's API key, so a tool can do what the key can do in
// its namespace. The same server runs inside the API at /mcp and, over
// standard input and output, as "conductorctl mcp".
//
// A model can start, follow and cancel runs of workflows that people defined.
// It cannot define workflows or submit tasks, which run arbitrary commands,
// and it cannot approve an approval step: the person using the client is
// asked (see tasks.go), or decides in the dashboard. Nor can it fork a run,
// because a fork keeps the approvals its original got.
package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/ChinmayNoob/conductor/pkg/text"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	instructions = `Conductor runs durable workflows: a run survives crashes, and if a step fails the completed ones are undone.
Use list_workflows to see what can be started and which inputs each needs. Workflows can take minutes or wait for a person: when a call returns before the run has finished, follow it with get_run.
To find out why a run failed, read get_run_history: every attempt, retry, failure and undone step, in order. get_run with as_of shows the run as it was at any of them.
Approval steps are decided by a person, never by you.`

	// callWait is how long starting a run waits for it to finish, for clients
	// that don't support MCP tasks. Many give up on a call after a minute.
	callWait = 20 * time.Second
	maxWait  = 50 * time.Second

	outputLimit = 8 << 10 // of one step output, as the model sees it
)

// New returns an MCP server that acts through c. The tools include one for
// each workflow marked "tool: true" at the time of the call.
func New(ctx context.Context, c *client.Client, version string) (*mcp.Server, error) {
	caps := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	caps.AddExtension(tasksExtension, nil)
	s := mcp.NewServer(&mcp.Implementation{Name: "conductor", Title: "Conductor", Version: version},
		&mcp.ServerOptions{Instructions: instructions, Capabilities: caps})
	h := &handlers{c: c}

	yes, no := true, false
	reads := &mcp.ToolAnnotations{ReadOnlyHint: true, OpenWorldHint: &no}
	mcp.AddTool(s, &mcp.Tool{Name: "list_workflows", Annotations: reads,
		Description: "List the workflows that can be started, with their inputs."}, h.listWorkflows)
	mcp.AddTool(s, &mcp.Tool{Name: "start_workflow", Annotations: &mcp.ToolAnnotations{DestructiveHint: &yes, OpenWorldHint: &yes},
		Description: "Start a run of a workflow. Returns its result, or its run_id if it takes longer."}, h.startWorkflow)
	mcp.AddTool(s, &mcp.Tool{Name: "get_run", Annotations: reads,
		Description: "Get a run's progress, outputs and errors. Set wait_seconds to wait for it to finish instead of asking repeatedly."}, h.getRun)
	mcp.AddTool(s, &mcp.Tool{Name: "get_run_history", Annotations: reads,
		Description: "Get what happened to a run, in order: attempts, retries, errors, waits, decisions and compensation. Use it to find out why a run failed."}, h.getHistory)
	mcp.AddTool(s, &mcp.Tool{Name: "list_runs", Annotations: reads,
		Description: "List recent runs, newest first."}, h.listRuns)
	mcp.AddTool(s, &mcp.Tool{Name: "cancel_run", Annotations: &mcp.ToolAnnotations{DestructiveHint: &yes, IdempotentHint: true, OpenWorldHint: &yes},
		Description: "Cancel a run. Its completed steps are undone."}, h.cancelRun)
	mcp.AddTool(s, &mcp.Tool{Name: "list_approvals", Annotations: reads,
		Description: "List the approval steps waiting for a person's decision."}, h.listApprovals)

	defs, err := c.ListDefinitions(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing workflows: %w", err)
	}
	for _, d := range defs {
		if d.Tool && !slices.Contains(ownTools, d.Name) {
			s.AddTool(&mcp.Tool{Name: d.Name, Description: d.Description, InputSchema: inputSchema(d),
				Annotations: &mcp.ToolAnnotations{DestructiveHint: &yes, OpenWorldHint: &yes}}, h.workflowTool(d.Name))
		}
	}
	if err := h.addTasks(s); err != nil {
		return nil, err
	}
	return s, nil
}

// ownTools can't be the names of workflow tools.
var ownTools = []string{"list_workflows", "start_workflow", "get_run", "get_run_history", "list_runs", "cancel_run", "list_approvals"}

// inputSchema describes a workflow's inputs. Every value reaches a workflow
// as text, so all of them are strings here; numbers are accepted too.
func inputSchema(d client.Definition) map[string]any {
	props := map[string]any{}
	required := []string{}
	for name, in := range d.Inputs {
		p := map[string]any{"type": "string"}
		if in.Description != "" {
			p["description"] = in.Description
		}
		if in.Default != nil {
			p["default"] = *in.Default
		} else if in.Required {
			required = append(required, name)
		}
		props[name] = p
	}
	slices.Sort(required)
	return map[string]any{"type": "object", "properties": props, "required": required, "additionalProperties": d.Inputs == nil}
}

type handlers struct{ c *client.Client }

type workflowInfo struct {
	Name        string           `json:"name"`
	Description string           `json:"description,omitempty"`
	Inputs      map[string]input `json:"inputs,omitempty"`
}

type input struct {
	Description string  `json:"description,omitempty"`
	Required    bool    `json:"required,omitempty"`
	Default     *string `json:"default,omitempty"`
}

type workflowList struct {
	Workflows []workflowInfo `json:"workflows"`
}

func (h *handlers) listWorkflows(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
	defs, err := h.c.ListDefinitions(ctx)
	if err != nil {
		return nil, nil, plain(err)
	}
	out := workflowList{Workflows: []workflowInfo{}}
	for _, d := range defs {
		w := workflowInfo{Name: d.Name, Description: d.Description, Inputs: map[string]input{}}
		for name, in := range d.Inputs {
			w.Inputs[name] = input{Description: in.Description, Required: in.Required && in.Default == nil, Default: in.Default}
		}
		out.Workflows = append(out.Workflows, w)
	}
	return jsonResult(out), nil, nil
}

type startArgs struct {
	Workflow       string         `json:"workflow" jsonschema:"the workflow's name, from list_workflows"`
	Input          map[string]any `json:"input,omitempty" jsonschema:"the workflow's inputs by name"`
	IdempotencyKey string         `json:"idempotency_key,omitempty" jsonschema:"starting again with the same key returns the first run instead of starting another"`
}

func (h *handlers) startWorkflow(ctx context.Context, req *mcp.CallToolRequest, a startArgs) (*mcp.CallToolResult, any, error) {
	r, err := h.start(ctx, req, client.WorkflowRequest{Workflow: a.Workflow, Input: a.Input, IdempotencyKey: a.IdempotencyKey})
	return r, nil, err
}

// workflowTool starts one workflow, with the tool's arguments as its inputs.
func (h *handlers) workflowTool(name string) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		wr := client.WorkflowRequest{Workflow: name}
		if len(req.Params.Arguments) > 0 {
			wr.Input = req.Params.Arguments
		}
		r, err := h.start(ctx, req, wr)
		if err != nil {
			r = &mcp.CallToolResult{}
			r.SetError(err)
		}
		return r, nil
	}
}

// start begins a run. A client that supports tasks gets the run as a task at
// once; for others the call waits a while for the result.
func (h *handlers) start(ctx context.Context, req *mcp.CallToolRequest, wr client.WorkflowRequest) (*mcp.CallToolResult, error) {
	wf, err := h.c.StartWorkflow(ctx, wr)
	if err != nil {
		return nil, plain(err)
	}
	if returnTask(ctx, req, wf) {
		return &mcp.CallToolResult{}, nil // replaced by the task
	}
	if wf, err = h.wait(ctx, wf, callWait); err != nil {
		return nil, plain(err)
	}
	return runResult(wf), nil
}

// wait returns the run once it has finished, needs a person, or time is up.
func (h *handlers) wait(ctx context.Context, wf *client.Workflow, limit time.Duration) (*client.Workflow, error) {
	end := time.Now().Add(min(limit, maxWait))
	for pause := 100 * time.Millisecond; !wf.Done() && len(waiting(wf)) == 0 && time.Now().Before(end); pause = min(2*pause, time.Second) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(pause):
		}
		var err error
		if wf, err = h.c.GetWorkflow(ctx, wf.ID); err != nil {
			return nil, err
		}
	}
	return wf, nil
}

type runArgs struct {
	RunID       string `json:"run_id"`
	WaitSeconds int    `json:"wait_seconds,omitempty" jsonschema:"wait up to this long (at most 50) for the run to finish"`
	AsOf        int64  `json:"as_of,omitempty" jsonschema:"show the run as it was after this entry (its number) of get_run_history"`
}

func (h *handlers) getRun(ctx context.Context, _ *mcp.CallToolRequest, a runArgs) (*mcp.CallToolResult, any, error) {
	if a.AsOf != 0 {
		wf, err := h.c.GetWorkflowAt(ctx, a.RunID, a.AsOf)
		if err != nil {
			return nil, nil, plain(err)
		}
		return pastResult(wf), nil, nil
	}
	wf, err := h.c.GetWorkflow(ctx, a.RunID)
	if err == nil {
		wf, err = h.wait(ctx, wf, time.Duration(max(0, a.WaitSeconds))*time.Second)
	}
	if err != nil {
		return nil, nil, plain(err)
	}
	r := runResult(wf)
	r.IsError = false // asking about a failed run is not a failure
	return r, nil, nil
}

type listRunsArgs struct {
	Workflow string `json:"workflow,omitempty" jsonschema:"only runs of this workflow"`
	Status   string `json:"status,omitempty" jsonschema:"only runs with this status: RUNNING, COMPENSATING, COMPLETED, FAILED or CANCELLED"`
	Limit    int    `json:"limit,omitempty" jsonschema:"at most 100, default 20"`
}

type runInfo struct {
	RunID    string    `json:"run_id"`
	Workflow string    `json:"workflow"`
	Status   string    `json:"status"`
	Error    string    `json:"error,omitempty"`
	Started  time.Time `json:"started"`
}

type runList struct {
	Runs []runInfo `json:"runs"`
}

func (h *handlers) listRuns(ctx context.Context, _ *mcp.CallToolRequest, a listRunsArgs) (*mcp.CallToolResult, any, error) {
	if a.Limit < 1 {
		a.Limit = 20
	}
	wfs, err := h.c.FindWorkflows(ctx, client.WorkflowFilter{Workflow: a.Workflow, Status: strings.ToUpper(a.Status), Limit: min(a.Limit, 100)})
	if err != nil {
		return nil, nil, plain(err)
	}
	out := runList{Runs: []runInfo{}}
	for _, wf := range wfs {
		out.Runs = append(out.Runs, runInfo{RunID: wf.ID, Workflow: wf.Workflow, Status: wf.Status, Error: wf.ErrorMessage, Started: wf.CreatedAt})
	}
	return jsonResult(out), nil, nil
}

type cancelArgs struct {
	RunID string `json:"run_id"`
}

func (h *handlers) cancelRun(ctx context.Context, _ *mcp.CallToolRequest, a cancelArgs) (*mcp.CallToolResult, any, error) {
	wf, err := h.c.CancelWorkflow(ctx, a.RunID)
	if err != nil {
		return nil, nil, plain(err)
	}
	r := runResult(wf)
	r.IsError = false
	return r, nil, nil
}

type approvalInfo struct {
	RunID    string     `json:"run_id"`
	Workflow string     `json:"workflow"`
	Step     string     `json:"step"`
	Question string     `json:"question"`
	Deadline *time.Time `json:"deadline,omitempty"`
}

type approvalList struct {
	Approvals []approvalInfo `json:"approvals"`
	Note      string         `json:"note"`
}

func (h *handlers) listApprovals(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
	list, err := h.c.ListApprovals(ctx)
	if err != nil {
		return nil, nil, plain(err)
	}
	out := approvalList{Approvals: []approvalInfo{}, Note: "A person decides these, in the dashboard or with: conductorctl workflow approve|reject RUN_ID STEP"}
	for _, a := range list {
		out.Approvals = append(out.Approvals, approvalInfo{RunID: a.WorkflowID, Workflow: a.Workflow, Step: a.Step, Question: a.Message, Deadline: a.Deadline})
	}
	return jsonResult(out), nil, nil
}

// run is a workflow run as the model sees it.
type run struct {
	RunID    string                       `json:"run_id"`
	Workflow string                       `json:"workflow"`
	Status   string                       `json:"status"`
	Summary  string                       `json:"summary"`
	Error    string                       `json:"error,omitempty"`
	Steps    map[string]string            `json:"steps"`
	Outputs  map[string]map[string]string `json:"outputs,omitempty"`
	// Of a workflow that is code: what the function returned, and what its
	// steps did.
	Result  json.RawMessage            `json:"result,omitempty"`
	Results map[string]json.RawMessage `json:"step_results,omitempty"`
}

func describe(wf *client.Workflow) run {
	r := run{RunID: wf.ID, Workflow: wf.Workflow, Status: wf.Status, Summary: summary(wf), Error: wf.ErrorMessage,
		Steps: map[string]string{}, Outputs: map[string]map[string]string{}}
	if wf.Code != nil {
		describeCode(&r, wf)
		return r
	}
	for _, s := range wf.Steps {
		r.Steps[s.Name] = s.Progress()
		if len(s.Outputs) > 0 {
			out := make(map[string]string, len(s.Outputs))
			for k, v := range s.Outputs {
				out[k] = text.Truncate(v, outputLimit, "\n[truncated]")
			}
			r.Outputs[s.Name] = out
		}
	}
	return r
}

// maxCodeSteps is how many of a function's steps a model gets to see at once:
// the last ones, which tell where it is.
const maxCodeSteps = 100

func describeCode(r *run, wf *client.Workflow) {
	if len(wf.Code.Result) <= outputLimit {
		r.Result = wf.Code.Result
	}
	r.Results = map[string]json.RawMessage{}
	for _, s := range wf.Steps[max(0, len(wf.Steps)-maxCodeSteps):] {
		r.Steps[s.Name] = strings.TrimSpace(s.Status + " " + s.Call)
		if s.Error != "" {
			r.Steps[s.Name] += ": " + s.Error
		}
		if n := len(s.Result); n > 0 && n <= outputLimit/8 {
			r.Results[s.Name] = s.Result
		}
	}
}

// runResult is the result of a call that ran a workflow: an error if the
// workflow failed, so the model notices.
func runResult(wf *client.Workflow) *mcp.CallToolResult {
	res := jsonResult(describe(wf))
	res.IsError = wf.Status == "FAILED" || wf.Status == "CANCELLED"
	return res
}

// jsonResult returns v as data, and as text for clients that only show that.
func jsonResult(v any) *mcp.CallToolResult {
	b, err := json.Marshal(v)
	if err != nil {
		r := &mcp.CallToolResult{}
		r.SetError(err)
		return r
	}
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}, StructuredContent: v}
}

// summary says in a sentence where a run is.
func summary(wf *client.Workflow) string {
	done := 0
	var running []string
	for _, s := range wf.Steps {
		switch s.Status {
		case "COMPLETED":
			done++
		case "RUNNING":
			if s.Wait == nil {
				name := s.Name
				if len(s.Items) > 0 {
					name += strings.TrimPrefix(s.Progress(), s.Status)
				}
				running = append(running, name)
			}
		}
	}
	progress := fmt.Sprintf("%d of %d steps done", done, len(wf.Steps))
	if wf.Code != nil {
		// How many there will be nobody knows, and only some can be undone.
		progress = fmt.Sprintf("%d steps done", done)
		switch wf.Status {
		case "FAILED":
			return "The run failed: " + wf.ErrorMessage
		case "CANCELLED":
			return "The run was cancelled."
		}
	}
	switch wf.Status {
	case "COMPLETED":
		return "The run completed."
	case "FAILED":
		return "The run failed and its completed steps were undone: " + wf.ErrorMessage
	case "CANCELLED":
		return "The run was cancelled and its completed steps were undone."
	case "COMPENSATING":
		return "The run is undoing its completed steps: " + wf.ErrorMessage
	}
	if w := waiting(wf); len(w) > 0 {
		asks := make([]string, len(w))
		for i, s := range w {
			if asks[i] = fmt.Sprintf("step %s needs a person's approval (%s)", s.Name, s.Wait.Message); s.Wait.Kind != "approval" {
				asks[i] = fmt.Sprintf("step %s waits for the signal %q", s.Name, s.Wait.Message)
			}
		}
		return progress + "; " + strings.Join(asks, "; ") + "."
	}
	if wf.Code != nil && wf.Code.State == "queued" {
		return fmt.Sprintf("%s; waiting for a process that serves version %d of the app %s.", progress, wf.Code.Version, wf.Code.App)
	}
	for _, s := range wf.Steps {
		if s.Wait != nil && s.Wait.Waiting && s.Wait.Deadline != nil && s.Wait.Kind == "sleep" {
			return progress + "; sleeping until " + s.Wait.Deadline.UTC().Format(time.RFC3339) + "."
		}
	}
	if len(running) > 0 {
		return progress + "; running " + strings.Join(running, ", ") + "."
	}
	return progress + "."
}

// waiting lists the steps that wait for a person or a signal.
func waiting(wf *client.Workflow) []client.WorkflowStep {
	var out []client.WorkflowStep
	for _, s := range wf.Steps {
		if s.Wait != nil && s.Wait.Waiting && s.Wait.Kind != "sleep" {
			out = append(out, s)
		}
	}
	return out
}

// plain drops the client's prefix: the model only needs the API's message.
func plain(err error) error {
	var api *client.APIError
	if errors.As(err, &api) {
		return errors.New(api.Message)
	}
	return err
}
