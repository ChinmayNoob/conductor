package coordinator

import (
	"fmt"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/llm"
	"github.com/ChinmayNoob/conductor/pkg/tracing"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
)

// An agent run's trace, following OpenTelemetry's conventions for generative
// AI: invoke_agent is the whole run, and below it are its model calls (whose
// worker adds a chat span) and one execute_tool per tool call. Runs outlive
// coordinators, so these spans are recorded once they are over.

func agentSeed(runID uuid.UUID) string { return "agent:" + runID.String() }

// toolSeed is also the tool call's idempotency key.
func toolSeed(run *db.AgentRun, callID string) string {
	return fmt.Sprintf("agent:%s:%d:%s", run.ID, run.Turn, callID)
}

func agentAttributes(operation string, run *db.AgentRun, st *agentState) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("gen_ai.operation.name", operation),
		attribute.String("gen_ai.conversation.id", run.ID.String()),
	}
	if st.Name != "" {
		attrs = append(attrs, attribute.String("gen_ai.agent.name", st.Name))
	}
	return attrs
}

// agentSpan describes a finished run. Tasks are all it ever made.
func agentSpan(wf *db.Workflow, run *db.AgentRun, st *agentState, tasks []*db.Task) tracing.Finished {
	f := tracing.Finished{
		Parent: wf.TraceParent, Seed: agentSeed(run.ID), Name: "invoke_agent", Start: run.CreatedAt, End: time.Now(),
		Attributes: append(agentAttributes("invoke_agent", run, st),
			attribute.String("conductor.workflow_id", run.WorkflowID.String()), attribute.Int("conductor.agent.turns", run.Turn)),
	}
	if st.Name != "" {
		f.Name += " " + st.Name
	}
	var in, out int64
	model := st.Agent.Model
	for _, t := range tasks {
		in, out = in+t.InputTokens, out+t.OutputTokens
		if model == "" {
			model = t.LLMModel
		}
	}
	if model != "" {
		f.Attributes = append(f.Attributes, attribute.String("gen_ai.request.model", model))
	}
	f.Attributes = append(f.Attributes,
		attribute.Int64("gen_ai.usage.input_tokens", in), attribute.Int64("gen_ai.usage.output_tokens", out))
	switch run.Status {
	case "FAILED":
		f.ErrorType, f.Error = "agent_failed", run.Error
	case "CANCELLED":
		f.ErrorType, f.Error = "cancelled", run.Error
	}
	return f
}

// toolSpans describes the current turn's tool calls. Calls that are still
// unfinished count as cancelled.
func toolSpans(wf *db.Workflow, run *db.AgentRun, st *agentState, calls []llm.ToolCall, tasks []*db.Task) []tracing.Finished {
	names := make(map[string]string, len(calls))
	for _, c := range calls {
		names[c.ID] = c.Name
	}
	var out []tracing.Finished
	for _, t := range tasks {
		name := names[t.ToolCallID]
		if t.AgentRole != db.AgentRoleTool || t.AgentTurn != run.Turn || name == "" {
			continue
		}
		f := tracing.Finished{
			Parent: tracing.ChildOf(wf.TraceParent, agentSeed(run.ID)), Seed: toolSeed(run, t.ToolCallID),
			Name: "execute_tool " + name, Start: t.CreatedAt, End: time.Now(),
			Attributes: append(agentAttributes("execute_tool", run, st),
				attribute.String("gen_ai.tool.name", name), attribute.String("gen_ai.tool.type", "function"),
				attribute.String("gen_ai.tool.call.id", t.ToolCallID), attribute.String("conductor.task_id", t.ID.String())),
		}
		if tool := findTool(st, name); tool != nil && tool.description() != "" {
			f.Attributes = append(f.Attributes, attribute.String("gen_ai.tool.description", tool.description()))
		}
		for _, at := range []*time.Time{t.CompletedAt, t.FailedAt, t.CancelledAt} {
			if at != nil {
				f.End = *at
			}
		}
		switch t.Status {
		case db.StatusCompleted:
		case db.StatusFailed:
			f.ErrorType, f.Error = "tool_failed", t.ErrorMessage
		default:
			f.ErrorType, f.Error = "cancelled", "cancelled"
		}
		out = append(out, f)
	}
	return out
}

// lastCalls returns the tool calls of the conversation's last message.
func lastCalls(msgs []llm.Message) []llm.ToolCall {
	if len(msgs) == 0 {
		return nil
	}
	return msgs[len(msgs)-1].ToolCalls
}
