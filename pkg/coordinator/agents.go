package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/llm"
	"github.com/ChinmayNoob/conductor/pkg/task"
	"github.com/ChinmayNoob/conductor/pkg/text"
	"github.com/ChinmayNoob/conductor/pkg/tracing"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
)

// Durable agents.
//
// An agent step's run lives in agent_runs: its conversation, turn and
// phase. Each turn is one model call (an llm task) and then the tool calls
// the model asked for (one shell, mcp or sandbox task each). With MCP servers,
// a run first asks them for their tools, and keeps the answer: its tools never
// change under it. advanceAgent moves a run along whenever one of its tasks
// finishes; it is idempotent and runs under the run's row lock, so the sweep
// can call it after a failover too.
//
// Nothing is ever repeated: a task's idempotency key is its place in the run
// (agent:<run>:<turn>:<call>), so re-creating one returns the existing
// task, and a finished call's result is read from its task. Only a call
// that was in flight when its worker died runs again, as its task's retry.

// agentState is what a run needs beyond its conversation: the resolved spec
// and how its tasks are scheduled.
type agentState struct {
	Name       string             `json:"name,omitempty"` // the step's
	Agent      workflow.AgentSpec `json:"agent"`
	Env        map[string]string  `json:"env,omitempty"`
	Queue      string             `json:"queue"`
	Priority   int                `json:"priority"`
	Retries    int                `json:"retries"`
	RetryDelay time.Duration      `json:"retry_delay"`
	Timeout    time.Duration      `json:"timeout"` // per model call
	Labels     map[string]string  `json:"labels,omitempty"`
	MCPTools   []mcpTool          `json:"mcp_tools,omitempty"` // what its MCP servers offer
	// Workspace is the task whose files the next run_code call starts with:
	// the last one that ended by itself. Empty before there is one.
	Workspace string `json:"workspace,omitempty"`
}

// mcpTool is a tool of an MCP server, under the name the model knows.
type mcpTool struct {
	workflow.MCPTool
	As     string `json:"as"`
	Server int    `json:"server"` // index into Agent.MCP
}

const (
	toolOutputLimit = 16 << 10 // what the model sees of a tool's output
	llmRole         = "llm"
)

// startAgent creates an agent step's run and its first tasks: the listings of
// its MCP servers if it has any, otherwise its first model call. In a step
// with for_each the run belongs to one item.
func (s *Server) startAgent(ctx context.Context, tx *db.DB, wf *db.Workflow, step *db.StepState, item *int, spec *workflow.TaskSpec) error {
	name := step.Name
	if item != nil {
		name = itemName(name, *item)
	}
	st := agentState{
		Name: name, Agent: *spec.Agent, Env: spec.Env, Queue: spec.Queue, Priority: spec.Priority, Retries: spec.Retries,
		RetryDelay: spec.RetryDelay, Timeout: spec.Timeout, Labels: spec.Labels,
	}
	var msgs []llm.Message
	if st.Agent.System != "" {
		msgs = append(msgs, llm.Message{Role: "system", Content: st.Agent.System})
	}
	msgs = append(msgs, llm.Message{Role: "user", Content: st.Agent.Prompt})
	rawState, err := json.Marshal(st)
	if err != nil {
		return err
	}
	rawMsgs, err := json.Marshal(msgs)
	if err != nil {
		return err
	}
	deadline := time.Now().Add(time.Duration(st.Agent.MaxDuration))
	phase := db.AgentThink
	if len(st.Agent.MCP) > 0 {
		phase = db.AgentTools
	}
	run, err := tx.CreateAgentRun(ctx, db.AgentRun{
		Namespace: wf.Namespace, WorkflowID: wf.ID, StepID: step.ID, Item: item, Spec: rawState, Messages: rawMsgs, Deadline: &deadline, Phase: phase,
	})
	if err != nil {
		return err
	}
	if phase == db.AgentTools {
		return agentListTools(ctx, tx, wf, run, &st)
	}
	return s.agentModelCall(ctx, tx, wf, run, &st, msgs)
}

// agentModelCall creates the model call for a run's current turn.
func (s *Server) agentModelCall(ctx context.Context, tx *db.DB, wf *db.Workflow, run *db.AgentRun, st *agentState, msgs []llm.Message) error {
	tools := make([]llm.Tool, 0, len(st.Agent.Tools))
	for _, t := range st.Agent.Tools {
		params, err := json.Marshal(t.Parameters)
		if err != nil || t.Parameters == nil {
			params = nil
		}
		tools = append(tools, llm.Tool{Name: t.Name, Description: t.Description, Parameters: params})
	}
	if st.Agent.RunCode != nil {
		tools = append(tools, runCodeTool(st.Agent.RunCode))
	}
	for _, t := range st.MCPTools {
		tools = append(tools, llm.Tool{Name: t.As, Description: t.Description, Parameters: t.Parameters})
	}
	spec, err := json.Marshal(workflow.LLMSpec{
		Model: st.Agent.Model, MaxTokens: st.Agent.MaxTokens, Temperature: st.Agent.Temperature,
		Messages: msgs, Tools: tools,
	})
	if err != nil {
		return err
	}
	n := db.NewTask{
		Namespace: run.Namespace, Queue: st.Queue, Type: workflow.TypeLLM,
		Data: fmt.Sprintf("agent turn %d: %s", run.Turn, summarize(st.Agent.Prompt)),
		Spec: spec, Requirements: task.Requirements(workflow.TypeLLM, st.Labels),
		Priority: st.Priority, MaxRetries: st.Retries,
		RetryDelaySeconds: max(1, int(math.Ceil(st.RetryDelay.Seconds()))),
		TimeoutSeconds:    max(1, int(math.Ceil(st.Timeout.Seconds()))),
		WorkflowID:        &wf.ID, TraceParent: tracing.ChildOf(wf.TraceParent, agentSeed(run.ID)),
		AgentRunID: &run.ID, AgentTurn: run.Turn, AgentRole: db.AgentRoleLLM,
		IdempotencyKey: fmt.Sprintf("agent:%s:%d:%s", run.ID, run.Turn, llmRole),
	}
	_, _, err = tx.CreateTask(ctx, n)
	return err
}

// argEnvRe accepts argument names that make safe environment variable names.
var argEnvRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

// agentTask is what all of a run's tool tasks share.
func agentTask(wf *db.Workflow, run *db.AgentRun, st *agentState, typ, role, id string, labels map[string]string, timeout time.Duration) db.NewTask {
	seed := toolSeed(run, id)
	return db.NewTask{
		Namespace: run.Namespace, Queue: st.Queue, Type: typ,
		Requirements: task.Requirements(typ, labels),
		Priority:     st.Priority, MaxRetries: st.Retries,
		RetryDelaySeconds: max(1, int(math.Ceil(st.RetryDelay.Seconds()))),
		TimeoutSeconds:    max(1, int(math.Ceil(timeout.Seconds()))),
		WorkflowID:        &wf.ID, TraceParent: tracing.ChildOf(wf.TraceParent, seed),
		AgentRunID: &run.ID, AgentTurn: run.Turn, AgentRole: role, ToolCallID: id,
		IdempotencyKey: seed,
	}
}

// agentListTools asks each of a run's MCP servers for its tools.
func agentListTools(ctx context.Context, tx *db.DB, wf *db.Workflow, run *db.AgentRun, st *agentState) error {
	for i := range st.Agent.MCP {
		m := &st.Agent.MCP[i]
		n := agentTask(wf, run, st, workflow.TypeMCP, db.AgentRoleList, m.Name, workflow.MCPLabels(&m.MCPServer, st.Labels), m.AgentTimeout())
		n.IdempotencyKey = fmt.Sprintf("agent:%s:tools:%s", run.ID, m.Name)
		n.TraceParent = tracing.ChildOf(wf.TraceParent, agentSeed(run.ID))
		spec := workflow.MCPSpec{MCPServer: m.MCPServer, List: true, Only: m.Tools}
		if err := createMCPTask(ctx, tx, n, spec, st.Env); err != nil {
			return err
		}
	}
	return nil
}

func createMCPTask(ctx context.Context, tx *db.DB, n db.NewTask, spec workflow.MCPSpec, env map[string]string) error {
	raw, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	n.Spec, n.Env, n.Data = raw, env, workflow.MCPSummary(&spec)
	_, _, err = tx.CreateTask(ctx, n)
	return err
}

var notToolNameRe = regexp.MustCompile(`[^A-Za-z0-9_-]+`)

// nameMCPTools gives a server's tools names the model APIs accept, unlike
// any the run already has.
func nameMCPTools(st *agentState, server int, tools []workflow.MCPTool) {
	for _, t := range tools {
		base := text.Truncate(st.Agent.MCP[server].Name+"__"+notToolNameRe.ReplaceAllString(t.Name, "_"), 60, "")
		as := base
		for n := 2; findTool(st, as) != nil; n++ {
			as = fmt.Sprintf("%s_%d", base, n)
		}
		st.MCPTools = append(st.MCPTools, mcpTool{MCPTool: t, As: as, Server: server})
	}
}

// agentToolCall creates the task for one tool call. The model's arguments
// reach a command only through the environment. Workspace has the files for a
// run_code call.
func agentToolCall(ctx context.Context, tx *db.DB, wf *db.Workflow, run *db.AgentRun, st *agentState, found *agentTool, call llm.ToolCall, workspace string) error {
	if found.sandbox != nil {
		return agentRunCode(ctx, tx, wf, run, st, call, workspace)
	}
	if m := found.mcp; m != nil {
		server := &st.Agent.MCP[m.Server]
		var args map[string]any
		dec := json.NewDecoder(strings.NewReader(call.Arguments))
		dec.UseNumber()
		// Arguments that are no JSON object go on as none: the server's
		// complaint reaches the model, which can correct itself.
		_ = dec.Decode(&args)
		n := agentTask(wf, run, st, workflow.TypeMCP, db.AgentRoleTool, call.ID, workflow.MCPLabels(&server.MCPServer, st.Labels), server.AgentTimeout())
		return createMCPTask(ctx, tx, n, workflow.MCPSpec{
			MCPServer: server.MCPServer, Tool: m.Name, Arguments: args, ForAgent: true}, st.Env)
	}
	tool := found.shell
	env := make(map[string]string, len(st.Env)+8)
	for k, v := range st.Env {
		env[k] = v
	}
	args := call.Arguments
	if strings.TrimSpace(args) == "" {
		args = "{}"
	}
	env["TOOL_NAME"], env["TOOL_CALL_ID"], env["TOOL_ARGS"] = tool.Name, call.ID, args
	var fields map[string]any
	if json.Unmarshal([]byte(args), &fields) == nil {
		for k, v := range fields {
			if !argEnvRe.MatchString(k) {
				continue
			}
			if str, ok := v.(string); ok {
				env["ARG_"+strings.ToUpper(k)] = str
			} else if b, err := json.Marshal(v); err == nil {
				env["ARG_"+strings.ToUpper(k)] = string(b)
			}
		}
	}
	timeout := time.Duration(tool.Timeout)
	if timeout <= 0 {
		timeout = workflow.DefaultToolTimeout
	}
	n := agentTask(wf, run, st, workflow.TypeShell, db.AgentRoleTool, call.ID, st.Labels, timeout)
	n.Data, n.Env = tool.Run, env
	_, _, err := tx.CreateTask(ctx, n)
	return err
}

// advanceAgent moves a run along as far as its finished tasks allow.
func (s *Server) advanceAgent(ctx context.Context, runID uuid.UUID) {
	log := s.log.With("agent_run_id", runID)
	var finished *uuid.UUID // the workflow to reconcile when the run ends
	var toKill []uuid.UUID
	var spans []tracing.Finished
	created, again := false, false

	advance := func(tx *db.DB) error {
		finished, toKill, spans, created, again = nil, nil, nil, false, false // a transaction run again starts over
		run, err := tx.LockAgentRun(ctx, runID)
		if err != nil || run == nil || run.Status != "RUNNING" {
			return err
		}
		var st agentState
		if err := json.Unmarshal(run.Spec, &st); err != nil {
			return fmt.Errorf("invalid agent state: %w", err)
		}
		var msgs []llm.Message
		if err := json.Unmarshal(run.Messages, &msgs); err != nil {
			return fmt.Errorf("invalid agent conversation: %w", err)
		}
		wf, err := tx.GetWorkflow(ctx, run.WorkflowID)
		if err != nil || wf == nil {
			return err
		}
		tasks, err := tx.AgentTasks(ctx, run.ID, run.Turn)
		if err != nil {
			return err
		}
		save := func() error {
			raw, err := json.Marshal(msgs)
			if err != nil {
				return err
			}
			run.Messages = raw
			return tx.SaveAgentRun(ctx, run)
		}
		end := func(status, answer, reason string) error {
			run.Status, run.Answer, run.Error = status, answer, reason
			if status != "COMPLETED" {
				// Stop whatever of this turn still runs.
				for _, t := range tasks {
					if t.Status.Terminal() {
						continue
					}
					before, err := tx.CancelTask(ctx, t.ID)
					if err != nil {
						return err
					}
					if before != nil && before.PickedAt != nil {
						toKill = append(toKill, t.ID)
					}
				}
			}
			finished = &run.WorkflowID
			if run.Phase == db.AgentAct && len(spans) == 0 {
				spans = toolSpans(wf, run, &st, lastCalls(msgs), tasks)
			}
			all, err := tx.AgentTasks(ctx, run.ID, 0)
			if err != nil {
				return err
			}
			spans = append(spans, agentSpan(wf, run, &st, all))
			log.Info("Agent run finished", "status", status, "turns", run.Turn, "tool_calls", run.ToolCalls, "reason", reason)
			return save()
		}

		// Limits, checked whenever the run moves.
		if run.Deadline != nil && time.Now().After(*run.Deadline) {
			return end("FAILED", "", fmt.Sprintf("the agent ran longer than its max_duration (%v)", time.Duration(st.Agent.MaxDuration)))
		}
		if st.Agent.Budget != nil {
			spend, err := tx.AgentRunSpend(ctx, run.ID)
			if err != nil {
				return err
			}
			if reason := st.Agent.Budget.Exceeded(spend.Tokens, spend.CostUSD); reason != "" {
				return end("FAILED", "", "agent "+reason)
			}
		}

		switch run.Phase {
		case db.AgentTools:
			lists := make(map[string]*db.Task, len(tasks))
			for _, t := range tasks {
				if t.AgentRole == db.AgentRoleList {
					lists[t.ToolCallID] = t
				}
			}
			for _, m := range st.Agent.MCP {
				t := lists[m.Name]
				if t == nil { // recreate (idempotent)
					created = true
					return agentListTools(ctx, tx, wf, run, &st)
				}
				if t.Status == db.StatusFailed || t.Status == db.StatusCancelled {
					return end("FAILED", "", fmt.Sprintf("the tools of the MCP server %q could not be listed: %s", m.Name, t.ErrorMessage))
				}
				if t.Status != db.StatusCompleted {
					return nil // still asking
				}
			}
			for i, m := range st.Agent.MCP {
				var tools []workflow.MCPTool
				if err := json.Unmarshal([]byte(lists[m.Name].Outputs["tools"]), &tools); err != nil {
					return end("FAILED", "", fmt.Sprintf("the tools of the MCP server %q could not be read", m.Name))
				}
				nameMCPTools(&st, i, tools)
			}
			raw, err := json.Marshal(st)
			if err != nil {
				return err
			}
			if err := tx.SaveAgentSpec(ctx, run.ID, raw); err != nil {
				return err
			}
			run.Phase = db.AgentThink
			if err := save(); err != nil {
				return err
			}
			log.Info("Agent found its MCP tools", "servers", len(st.Agent.MCP), "tools", len(st.MCPTools))
			created = true
			return s.agentModelCall(ctx, tx, wf, run, &st, msgs)

		case db.AgentThink:
			var call *db.Task
			for _, t := range tasks {
				if t.AgentRole == db.AgentRoleLLM {
					call = t
				}
			}
			if call == nil { // e.g. creating it failed last time
				created = true
				return s.agentModelCall(ctx, tx, wf, run, &st, msgs)
			}
			switch call.Status {
			case db.StatusFailed:
				return end("FAILED", "", "the model call failed: "+call.ErrorMessage)
			case db.StatusCancelled:
				return end("FAILED", "", "the model call was cancelled")
			case db.StatusCompleted:
			default:
				return nil // still thinking
			}
			var reply llm.Message
			if err := json.Unmarshal([]byte(call.Outputs["message"]), &reply); err != nil {
				return end("FAILED", "", "the model's reply could not be read")
			}
			reply.Role = "assistant"
			msgs = append(msgs, reply)
			if len(reply.ToolCalls) == 0 {
				return end("COMPLETED", reply.Content, "")
			}
			if run.ToolCalls+len(reply.ToolCalls) > st.Agent.MaxToolCalls {
				return end("FAILED", "", fmt.Sprintf("the agent would exceed max_tool_calls (%d)", st.Agent.MaxToolCalls))
			}
			sandboxed := false
			for _, c := range reply.ToolCalls {
				tool := taskTool(&st, c)
				if tool == nil {
					continue
				}
				// Programs share their files, so they run one after the
				// other: acting creates the next one.
				if tool.sandbox != nil && sandboxed {
					continue
				}
				sandboxed = sandboxed || tool.sandbox != nil
				if err := agentToolCall(ctx, tx, wf, run, &st, tool, c, st.Workspace); err != nil {
					return err
				}
				created = true
			}
			run.ToolCalls += len(reply.ToolCalls)
			run.Phase = db.AgentAct
			again = !created // no task will finish: the model can be told right away
			log.Info("Agent calling tools", "turn", run.Turn, "calls", len(reply.ToolCalls))
			return save()

		case db.AgentAct:
			if len(msgs) == 0 || msgs[len(msgs)-1].Role != "assistant" {
				return end("FAILED", "", "the agent's conversation is out of order")
			}
			calls := msgs[len(msgs)-1].ToolCalls
			byCall := make(map[string]*db.Task, len(tasks))
			for _, t := range tasks {
				if t.AgentRole == db.AgentRoleTool {
					byCall[t.ToolCallID] = t
				}
			}
			workspace, programs := st.Workspace, make(map[string]*workflow.SandboxResult)
			for _, c := range calls {
				tool := taskTool(&st, c)
				if tool == nil {
					continue
				}
				t := byCall[c.ID]
				if t == nil { // the next program, or one lost in a crash mid-turn
					created = true
					return agentToolCall(ctx, tx, wf, run, &st, tool, c, workspace)
				}
				if !t.Status.Terminal() {
					return nil // still acting
				}
				if tool.sandbox != nil {
					ran, err := tx.GetSandboxRun(ctx, t.ID)
					if err != nil {
						return err
					}
					programs[c.ID] = readSandbox(ran)
					workspace = workspaceAfter(workspace, t, programs[c.ID])
				}
			}
			if workspace != st.Workspace {
				st.Workspace = workspace
				raw, err := json.Marshal(st)
				if err != nil {
					return err
				}
				if err := tx.SaveAgentSpec(ctx, run.ID, raw); err != nil {
					return err
				}
			}
			spans = toolSpans(wf, run, &st, calls, tasks)
			for _, c := range calls {
				msgs = append(msgs, llm.Message{Role: "tool", ToolCallID: c.ID, Content: toolResult(&st, c, byCall[c.ID], programs[c.ID])})
			}
			if run.Turn >= st.Agent.MaxTurns {
				return end("FAILED", "", fmt.Sprintf("the agent did not answer within max_turns (%d)", st.Agent.MaxTurns))
			}
			run.Turn++
			run.Phase = db.AgentThink
			if err := save(); err != nil {
				return err
			}
			created = true
			return s.agentModelCall(ctx, tx, wf, run, &st, msgs)
		}
		return nil
	}
	err := s.fenced(ctx, advance)
	for n := 0; db.IsDeadlock(err) && n < 3; n++ {
		err = s.fenced(ctx, advance)
	}
	if err != nil {
		if !errors.Is(err, errNotLeader) && ctx.Err() == nil {
			log.Error("Failed to advance agent run", "error", err)
		}
		return
	}
	for _, span := range spans {
		span.Record()
	}
	for _, id := range toKill {
		s.killOnWorker(ctx, id)
	}
	if created {
		s.wakeDispatcher()
	}
	if finished != nil {
		s.reconcile(ctx, *finished)
	}
	if again {
		s.advanceAgent(ctx, runID)
	}
}

// cancelAgent stops a run its workflow no longer needs. It returns the
// tasks to kill on their workers, and the spans to record.
func cancelAgent(ctx context.Context, tx *db.DB, wf *db.Workflow, runID uuid.UUID) (kill []uuid.UUID, spans []tracing.Finished, err error) {
	run, err := tx.LockAgentRun(ctx, runID)
	if err != nil || run == nil || run.Status != "RUNNING" {
		return nil, nil, err
	}
	tasks, err := tx.AgentTasks(ctx, run.ID, 0)
	if err != nil {
		return nil, nil, err
	}
	for _, t := range tasks {
		if t.Status.Terminal() {
			continue
		}
		before, err := tx.CancelTask(ctx, t.ID)
		if err != nil {
			return nil, nil, err
		}
		if before != nil && before.PickedAt != nil {
			kill = append(kill, t.ID)
		}
	}
	run.Status, run.Error = "CANCELLED", "cancelled"
	var st agentState
	var msgs []llm.Message
	if json.Unmarshal(run.Spec, &st) == nil && json.Unmarshal(run.Messages, &msgs) == nil {
		if run.Phase == db.AgentAct {
			spans = toolSpans(wf, run, &st, lastCalls(msgs), tasks)
		}
		spans = append(spans, agentSpan(wf, run, &st, tasks))
	}
	return kill, spans, tx.SaveAgentRun(ctx, run)
}

// toolResult is what the model is told about one tool call. Tool output is
// redacted: it is sent to the model provider.
func toolResult(st *agentState, call llm.ToolCall, t *db.Task, program *workflow.SandboxResult) string {
	tool := findTool(st, call.Name)
	if tool == nil {
		return fmt.Sprintf("error: there is no tool named %q", call.Name)
	}
	if tool.sandbox != nil {
		if _, err := readCode(tool.sandbox, call.Arguments); err != nil {
			return "error: " + err.Error()
		}
	}
	if program != nil {
		return text.Truncate(llm.Redact(runCodeResult(program, t.Output)), toolOutputLimit, "\n[output truncated]")
	}
	out := text.Truncate(llm.Redact(t.Output), toolOutputLimit, "\n[output truncated]")
	switch t.Status {
	case db.StatusCompleted:
		return out
	case db.StatusCancelled:
		return "error: the tool call was cancelled"
	default:
		return "error: " + llm.Redact(t.ErrorMessage) + "\n" + out
	}
}

// agentTool is a tool the model may call: a command, an MCP server's, or the
// sandbox for its own programs.
type agentTool struct {
	shell   *workflow.AgentTool
	mcp     *mcpTool
	sandbox *workflow.SandboxSpec
}

func (t *agentTool) description() string {
	if t.mcp != nil {
		return t.mcp.Description
	}
	if t.sandbox != nil {
		return "runs a program in a sandbox"
	}
	return t.shell.Description
}

// taskTool returns the tool a call needs a task for, or nil if there is
// nothing to run: the model then gets an answer right away.
func taskTool(st *agentState, call llm.ToolCall) *agentTool {
	tool := findTool(st, call.Name)
	if tool != nil && tool.sandbox != nil {
		if _, err := readCode(tool.sandbox, call.Arguments); err != nil {
			return nil
		}
	}
	return tool
}

func findTool(st *agentState, name string) *agentTool {
	if st.Agent.RunCode != nil && name == workflow.RunCodeTool {
		return &agentTool{sandbox: st.Agent.RunCode}
	}
	for i := range st.Agent.Tools {
		if st.Agent.Tools[i].Name == name {
			return &agentTool{shell: &st.Agent.Tools[i]}
		}
	}
	for i := range st.MCPTools {
		if st.MCPTools[i].As == name {
			return &agentTool{mcp: &st.MCPTools[i]}
		}
	}
	return nil
}

func summarize(s string) string {
	return text.Truncate(strings.Join(strings.Fields(s), " "), 60, "…")
}
