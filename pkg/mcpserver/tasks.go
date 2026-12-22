package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// MCP's Tasks extension, for calls that take long: the server answers a tool
// call with a task, and the client asks how the task is doing until it is
// finished, across restarts of either side.
// https://github.com/modelcontextprotocol/ext-tasks (schema v2)
//
// A run already is such a task, so its ID is the task's ID and there is
// nothing else to store: any API server can answer for any task.
//
// When an approval step waits, its task needs input. The client then asks
// the person using it, not the model, and sends back what they decided.
const tasksExtension = "io.modelcontextprotocol/tasks"

const (
	approvalPrefix = "approval:" // of an input request's key; the step's name follows
	pollInterval   = 2 * time.Second
)

// task is both a new task (resultType "task") and the state of one
// ("complete").
type task struct {
	mcp.ResultBase
	ResultType     string              `json:"resultType"`
	TaskID         string              `json:"taskId"`
	Status         string              `json:"status"`
	StatusMessage  string              `json:"statusMessage,omitempty"`
	CreatedAt      time.Time           `json:"createdAt"`
	LastUpdatedAt  time.Time           `json:"lastUpdatedAt"`
	TTLMs          *int64              `json:"ttlMs"` // null: kept as long as runs are
	PollIntervalMs int64               `json:"pollIntervalMs,omitempty"`
	InputRequests  mcp.InputRequestMap `json:"inputRequests,omitempty"`
	Result         *mcp.CallToolResult `json:"result,omitempty"`
}

type taskParams struct {
	mcp.ParamsBase
	TaskID         string                     `json:"taskId"`
	InputResponses map[string]json.RawMessage `json:"inputResponses,omitempty"`
}

type ack struct {
	mcp.ResultBase
	ResultType string `json:"resultType"`
}

// toTask describes a run as a task. canAsk is whether the client can put a
// question to its user.
func toTask(wf *client.Workflow, resultType string, canAsk bool) *task {
	t := &task{ResultType: resultType, TaskID: wf.ID, Status: "working", StatusMessage: summary(wf),
		CreatedAt: wf.CreatedAt, LastUpdatedAt: wf.UpdatedAt, PollIntervalMs: pollInterval.Milliseconds()}
	switch wf.Status {
	case "COMPLETED", "FAILED":
		// A failed run is a completed call with an error result; a task only
		// fails when the call itself broke.
		t.Status, t.Result = "completed", runResult(wf)
	case "CANCELLED":
		t.Status = "cancelled"
	case "RUNNING":
		if !canAsk {
			break
		}
		for _, s := range waiting(wf) {
			if s.Wait.Kind != "approval" {
				continue
			}
			if t.InputRequests == nil {
				t.InputRequests = mcp.InputRequestMap{}
			}
			t.Status = "input_required"
			t.InputRequests[approvalPrefix+s.Name] = &mcp.ElicitParams{
				Mode:    "form",
				Message: fmt.Sprintf("Workflow %s: %s", wf.Workflow, s.Wait.Message),
				RequestedSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"approve": map[string]any{"type": "boolean", "title": "Approve",
							"description": "If not, the run fails and its completed steps are undone."},
						"comment": map[string]any{"type": "string", "title": "Comment"},
					},
					"required": []string{"approve"},
				},
			}
		}
	}
	return t
}

type taskSlot struct{ task *task }

type taskSlotKey struct{}

// returnTask makes the current tool call return the run as a task, if the
// client supports that.
func returnTask(ctx context.Context, req *mcp.CallToolRequest, wf *client.Workflow) bool {
	slot, _ := ctx.Value(taskSlotKey{}).(*taskSlot)
	caps := req.ClientCapabilities()
	if slot == nil || caps == nil {
		return false
	}
	if _, ok := caps.Extensions[tasksExtension]; !ok {
		return false
	}
	slot.task = toTask(wf, "task", false)
	return true
}

func (h *handlers) addTasks(s *mcp.Server) error {
	// Tool handlers can only return tool results, so they leave a task in the
	// context, and this returns it instead.
	s.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != "tools/call" {
				return next(ctx, method, req)
			}
			slot := &taskSlot{}
			res, err := next(context.WithValue(ctx, taskSlotKey{}, slot), method, req)
			if err == nil && slot.task != nil {
				return slot.task, nil
			}
			return res, err
		}
	})
	if err := mcp.AddReceivingCustomMethod(s, "tasks/get", h.getTask); err != nil {
		return err
	}
	if err := mcp.AddReceivingCustomMethod(s, "tasks/update", h.updateTask); err != nil {
		return err
	}
	return mcp.AddReceivingCustomMethod(s, "tasks/cancel", h.cancelTask)
}

func (h *handlers) getTask(ctx context.Context, ss *mcp.ServerSession, p *taskParams) (*task, error) {
	wf, err := h.c.GetWorkflow(ctx, p.TaskID)
	if err != nil {
		return nil, taskError(p.TaskID, err)
	}
	return toTask(wf, "complete", canAsk(ss, p)), nil
}

// updateTask takes a person's decisions on approval steps. Only an answer
// decides anything: closing the question leaves the step waiting.
func (h *handlers) updateTask(ctx context.Context, _ *mcp.ServerSession, p *taskParams) (*ack, error) {
	for key, raw := range p.InputResponses {
		step, ok := strings.CutPrefix(key, approvalPrefix)
		if !ok {
			continue
		}
		var answer struct {
			Action  string `json:"action"`
			Content struct {
				Approve *bool  `json:"approve"`
				Comment string `json:"comment"`
			} `json:"content"`
		}
		if err := json.Unmarshal(raw, &answer); err != nil {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("inputResponses[%q]: %v", key, err)}
		}
		if answer.Action != "accept" || answer.Content.Approve == nil {
			continue
		}
		decide := h.c.RejectStep
		if *answer.Content.Approve {
			decide = h.c.ApproveStep
		}
		// 409: someone else decided first, which the next tasks/get shows.
		if _, err := decide(ctx, p.TaskID, step, answer.Content.Comment); err != nil && client.StatusCode(err) != 409 {
			return nil, taskError(p.TaskID, err)
		}
	}
	return &ack{ResultType: "complete"}, nil
}

func (h *handlers) cancelTask(ctx context.Context, _ *mcp.ServerSession, p *taskParams) (*ack, error) {
	if _, err := h.c.CancelWorkflow(ctx, p.TaskID); err != nil && client.StatusCode(err) != 409 { // 409: already finished
		return nil, taskError(p.TaskID, err)
	}
	return &ack{ResultType: "complete"}, nil
}

// canAsk reports whether the client can show its user a form.
func canAsk(ss *mcp.ServerSession, p *taskParams) bool {
	if raw, ok := p.GetMeta()[mcp.MetaKeyClientCapabilities]; ok {
		b, err := json.Marshal(raw)
		var caps struct {
			Elicitation *json.RawMessage `json:"elicitation"`
		}
		return err == nil && json.Unmarshal(b, &caps) == nil && caps.Elicitation != nil
	}
	init := ss.InitializeParams()
	return init != nil && init.Capabilities != nil && init.Capabilities.Elicitation != nil
}

func taskError(id string, err error) error {
	if code := client.StatusCode(err); code == 404 || code == 400 {
		return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf("no task %q", id)}
	}
	return plain(err)
}
