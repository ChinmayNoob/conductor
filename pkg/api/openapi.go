package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/ai"
	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/history"
	"github.com/ChinmayNoob/conductor/pkg/llm"
	"github.com/ChinmayNoob/conductor/pkg/schedule"
	"github.com/ChinmayNoob/conductor/pkg/task"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/google/uuid"
)

// The API describes itself as an OpenAPI document at GET /openapi.json, for
// client generators and API explorers. The schemas are made from the types
// the handlers read and write, so they can't drift apart; the operations
// below add what types can't say. The document is OpenAPI 3.0, which more
// generators read than 3.1.

type operation struct {
	id, tag, summary, description string

	query []parameter
	body  any    // a value of the request's type; nil for none
	yaml  bool   // the body may also be YAML
	text  string // the response's media type, if it isn't JSON

	bodyOptional bool

	// What it answers: status code to a value of the response's type (nil for
	// an empty body). The error codes every such route shares are added.
	responses map[int]any
	errors    []int
}

type parameter struct {
	name, description string
	schema            object
}

type object = map[string]any

var (
	limitParam = parameter{"limit", "At most this many, newest first.", object{"type": "integer", "minimum": 1, "maximum": 1000, "default": 100}}
	queueParam = parameter{"queue", "Only this queue.", object{"type": "string"}}
)

func text(name, description string) parameter {
	return parameter{name, description, object{"type": "string"}}
}

// operations describes every route.
var operations = map[string]operation{
	"GET /health": {id: "health", tag: "Service", summary: "Whether the API can reach its database",
		responses: map[int]any{200: map[string]string{}}, errors: []int{503}},
	"GET /openapi.json": {id: "getOpenAPI", tag: "Service", summary: "This document",
		responses: map[int]any{200: object{}}},

	"POST /v1/tasks": {id: "createTask", tag: "Tasks", summary: "Submit a task",
		description: "Answers 200 instead of 201 when the idempotency key was used before.",
		body:        createTaskRequest{}, responses: map[int]any{201: taskJSON{}, 200: taskJSON{}}, errors: []int{429, 503}},
	"GET /v1/tasks": {id: "listTasks", tag: "Tasks", summary: "List tasks, newest first",
		query: []parameter{
			{"status", "Only this status.", object{"$ref": "#/components/schemas/TaskStatus"}}, queueParam,
			text("q", "Search commands and errors."),
			{"workflow_id", "Only this run's tasks.", object{"type": "string", "format": "uuid"}},
			{"before", "Only tasks created before this time, to page through them.", object{"type": "string", "format": "date-time"}},
			limitParam,
		},
		responses: map[int]any{200: []taskJSON{}}},
	"GET /v1/tasks/{id}": {id: "getTask", tag: "Tasks", summary: "Get a task",
		responses: map[int]any{200: taskJSON{}}, errors: []int{404}},
	"POST /v1/tasks/{id}/cancel": {id: "cancelTask", tag: "Tasks", summary: "Cancel a task, stopping it if it runs",
		responses: map[int]any{200: taskJSON{}}, errors: []int{404, 409, 503}},
	"POST /v1/tasks/{id}/requeue": {id: "requeueTask", tag: "Tasks", summary: "Give a permanently failed task a fresh set of retries",
		responses: map[int]any{200: taskJSON{}}, errors: []int{404, 409}},
	"GET /v1/tasks/{id}/attempts": {id: "listTaskAttempts", tag: "Tasks", summary: "Every attempt of a task",
		responses: map[int]any{200: []attemptJSON{}}, errors: []int{404}},
	"GET /v1/tasks/{id}/logs": {id: "getTaskLogs", tag: "Tasks", summary: "A task's output, live while it runs",
		query: []parameter{
			{"follow", "Keep streaming, across retries, until the task finishes.", object{"type": "boolean"}},
			{"offset", "Skip this many bytes, to resume.", object{"type": "integer", "format": "int64", "minimum": 0}},
		},
		text: "text/plain", responses: map[int]any{200: ""}, errors: []int{404}},
	"GET /v1/tasks/{id}/file": {id: "getTaskFile", tag: "Tasks", summary: "A file that a sandboxed program left",
		description: "The task lists them under `sandbox.files`. The content is whatever the program wrote, so it is always sent as a download.",
		query:       []parameter{{"path", "The file's path, as the task lists it. Required.", object{"type": "string"}}},
		text:        "application/octet-stream", responses: map[int]any{200: ""}, errors: []int{404}},
	"GET /v1/dead-letter": {id: "listDeadLetter", tag: "Tasks", summary: "Permanently failed tasks",
		description: "Failed workflow steps aren't listed: their run handles them.",
		query:       []parameter{queueParam, limitParam}, responses: map[int]any{200: []taskJSON{}}},
	"GET /v1/stats": {id: "getStats", tag: "Tasks", summary: "Number of tasks by status, and in total",
		responses: map[int]any{200: map[string]int{}}},
	"GET /v1/stats/timeline": {id: "getTimeline", tag: "Tasks", summary: "Tasks created per minute, by current status",
		query:     []parameter{{"minutes", "How far back.", object{"type": "integer", "minimum": 1, "maximum": 1440, "default": 60}}},
		responses: map[int]any{200: []timelinePointJSON{}}},

	"GET /v1/tasks/{id}/explanation": {id: "getExplanation", tag: "Assistant", summary: "The stored explanation of a task's failure",
		responses: map[int]any{200: explanationJSON{}}, errors: []int{404}},
	"POST /v1/tasks/{id}/explain": {id: "explainTask", tag: "Assistant", summary: "Explain a task's failure now",
		description: "Needs ai_assist on the namespace, like the assistant's other routes.",
		responses:   map[int]any{200: explanationJSON{}}, errors: []int{403, 404, 409, 502, 503}},
	"POST /v1/ai/workflow": {id: "draftWorkflow", tag: "Assistant", summary: "Draft a workflow from a description",
		description: "The draft is only returned, not saved.",
		body:        describeRequest{}, responses: map[int]any{200: ai.Draft{}}, errors: []int{403, 502, 503}},
	"POST /v1/ai/ask": {id: "ask", tag: "Assistant", summary: "Answer a question about the namespace, read-only",
		body: askRequest{}, responses: map[int]any{200: ai.Answer{}}, errors: []int{403, 502, 503}},

	"PUT /v1/workflow-definitions": {id: "putDefinition", tag: "Workflow definitions", summary: "Save a workflow definition",
		description: "Creates a new version if the definition changed (201), otherwise returns the latest one (200). 409 is for workflows as code: a newer `code.version` is registered.",
		body:        workflow.Definition{}, yaml: true, responses: map[int]any{201: definitionJSON{}, 200: definitionJSON{}}, errors: []int{409}},
	"POST /v1/workflow-definitions": {id: "createDefinition", tag: "Workflow definitions", summary: "Save a workflow definition (the same as PUT)",
		body: workflow.Definition{}, yaml: true, responses: map[int]any{201: definitionJSON{}, 200: definitionJSON{}}, errors: []int{409}},
	"GET /v1/workflow-definitions": {id: "listDefinitions", tag: "Workflow definitions", summary: "List definitions and their latest versions",
		responses: map[int]any{200: []definitionJSON{}}},
	"GET /v1/workflow-definitions/{name}": {id: "getDefinition", tag: "Workflow definitions", summary: "Get a definition",
		query: []parameter{
			{"version", "The latest if omitted.", object{"type": "integer", "minimum": 1}},
			{"format", "yaml returns just the definition, as YAML.", object{"type": "string", "enum": []string{"json", "yaml"}}},
		},
		responses: map[int]any{200: definitionJSON{}}, errors: []int{404}},

	"POST /v1/workflows": {id: "startWorkflow", tag: "Workflow runs", summary: "Start a run",
		description: "Answers 200 instead of 201 when the idempotency key was used before.",
		body:        createWorkflowRequest{}, responses: map[int]any{201: workflowJSON{}, 200: workflowJSON{}}, errors: []int{404, 429, 503}},
	"GET /v1/workflows": {id: "listWorkflows", tag: "Workflow runs", summary: "List runs, newest first, without their steps",
		query: []parameter{
			{"status", "Only this status.", object{"$ref": "#/components/schemas/WorkflowStatus"}},
			text("workflow", "Only runs of this definition."), limitParam,
		},
		responses: map[int]any{200: []workflowJSON{}}},
	"GET /v1/workflows/{id}": {id: "getWorkflow", tag: "Workflow runs", summary: "Get a run with its steps",
		responses: map[int]any{200: workflowJSON{}}, errors: []int{404}},
	"GET /v1/workflows/{id}/events": {id: "watchWorkflow", tag: "Workflow runs", summary: "Follow a run live",
		description: "Server-sent events, until the run ends. `run` carries the run as `GET /v1/workflows/{id}` returns it, at the start and after every change. `output` carries what one of its tasks wrote since the last one: a command's output, or a language model's answer word by word. The stream may close earlier; connect again to go on. It then starts with what running tasks have written so far, and what ended in the last seconds: `offset`, in bytes, tells what is a repetition.",
		query:       []parameter{{"output", "Whether to send `output` events.", object{"type": "boolean", "default": true}}},
		text:        "text/event-stream", responses: map[int]any{200: ""}, errors: []int{404}},
	"GET /v1/workflows/{id}/history": {id: "listWorkflowHistory", tag: "Workflow runs", summary: "What happened to a run, oldest first",
		description: "Every change of the run, its steps, their items and its tasks, attempt by attempt. For the next page, pass the last entry's `seq` as `after`.",
		query: []parameter{
			{"after", "Only entries after the one with this seq.", object{"type": "integer", "format": "int64", "minimum": 0}},
			{"limit", "At most this many, oldest first.", object{"type": "integer", "minimum": 1, "maximum": 1000, "default": 100}},
		},
		responses: map[int]any{200: historyJSON{}}, errors: []int{404}},
	"GET /v1/workflows/{id}/history/{seq}": {id: "getWorkflowAt", tag: "Workflow runs", summary: "A run as it was right after an entry of its history",
		description: "The same as `GET /v1/workflows/{id}`, with `as_of`, and with every step's attempts and times. Without the model spend.",
		responses:   map[int]any{200: workflowJSON{}}, errors: []int{404}},
	"POST /v1/workflows/{id}/fork": {id: "forkWorkflow", tag: "Workflow runs", summary: "Start a new run from a finished one, at a step",
		description: "The step and everything after it run anew; what else had completed, and was not undone, keeps its result. A fork never undoes work it took over. " +
			"400 if a step whose result it would keep is defined differently in the chosen version, or used an input that changes; 409 while the original is still going. " +
			"Answers 200 instead of 201 when the idempotency key was used before.",
		body: forkRequest{}, responses: map[int]any{201: workflowJSON{}, 200: workflowJSON{}}, errors: []int{404, 409, 503}},
	"GET /v1/workflows/{id}/steps/{step}/items": {id: "listStepItems", tag: "Workflow runs", summary: "The items of a step with for_each, in order",
		description: "Empty until the step starts, and for other steps.",
		query:       []parameter{{"at", "Show them as they were right after the entry of the run's history with this seq.", object{"type": "integer", "format": "int64", "minimum": 1}}},
		responses:   map[int]any{200: []itemJSON{}}, errors: []int{404}},
	"POST /v1/workflows/{id}/cancel": {id: "cancelWorkflow", tag: "Workflow runs", summary: "Cancel a run and undo its completed steps",
		responses: map[int]any{202: workflowJSON{}}, errors: []int{404, 409, 503}},
	"POST /v1/workflows/{id}/steps/{step}/approve": {id: "approveStep", tag: "Workflow runs", summary: "Approve a waiting approval step",
		body: decisionRequest{}, bodyOptional: true, responses: map[int]any{200: workflowJSON{}}, errors: []int{404, 409, 503}},
	"POST /v1/workflows/{id}/steps/{step}/reject": {id: "rejectStep", tag: "Workflow runs", summary: "Reject a waiting approval step",
		body: decisionRequest{}, bodyOptional: true, responses: map[int]any{200: workflowJSON{}}, errors: []int{404, 409, 503}},
	"POST /v1/workflows/{id}/signals/{name}": {id: "signalWorkflow", tag: "Workflow runs", summary: "Send a run a signal",
		description: "The body is an object; its fields become the waiting step's outputs. Answers 202 when no step waits for the signal yet.",
		body:        object{}, responses: map[int]any{200: signalJSON{}, 202: signalJSON{}}, errors: []int{404, 409, 503}},
	"GET /v1/approvals": {id: "listApprovals", tag: "Workflow runs", summary: "Approval steps waiting for a decision",
		responses: map[int]any{200: []approvalJSON{}}},
	"GET /v1/agent-runs/{id}": {id: "getAgentRun", tag: "Workflow runs", summary: "An agent's conversation and calls",
		responses: map[int]any{200: agentRunJSON{}}, errors: []int{404}},

	"POST /v1/code/poll": {id: "pollCode", tag: "Workflows as code", summary: "Say that a process is alive, and wait for turns",
		description: "For processes that serve workflows as code; the Python client does all of this. A process always has one such request open: it is its heartbeat too. If it closes the connection and doesn't ask again within seconds, or isn't heard of for half a minute, other processes get its turns.",
		body:        codePollRequest{}, responses: map[int]any{200: codePollJSON{}}, errors: []int{409, 503}},
	"POST /v1/code/turns/{id}/steps": {id: "startCodeStep", tag: "Workflows as code", summary: "Add a step to a run's journal, before doing it",
		description: "Repeating it changes nothing. 409 means that the turn is over or another process has it: stop working on it.",
		body:        startCodeStepRequest{}, responses: map[int]any{200: startedCodeStepJSON{}}, errors: []int{409, 429, 503}},
	"POST /v1/code/turns/{id}/steps/{number}": {id: "reportCodeStep", tag: "Workflows as code", summary: "Record what became of a step",
		description: "Once this is answered, the step is never done again. Repeating it changes nothing. For steps of kind run, and for undoing any.",
		body:        reportCodeStepRequest{}, responses: map[int]any{204: nil}, errors: []int{409}},
	"POST /v1/code/turns/{id}/end": {id: "endCodeTurn", tag: "Workflows as code", summary: "End a turn",
		body: endCodeTurnRequest{}, responses: map[int]any{200: endedCodeTurnJSON{}}, errors: []int{409, 503}},

	"POST /v1/schedules": {id: "createSchedule", tag: "Schedules", summary: "Create a schedule",
		body: scheduleRequest{}, responses: map[int]any{201: scheduleJSON{}}, errors: []int{409}},
	"GET /v1/schedules": {id: "listSchedules", tag: "Schedules", summary: "List schedules",
		responses: map[int]any{200: []scheduleJSON{}}},
	"GET /v1/schedules/{name}": {id: "getSchedule", tag: "Schedules", summary: "Get a schedule",
		responses: map[int]any{200: scheduleJSON{}}, errors: []int{404}},
	"PUT /v1/schedules/{name}": {id: "putSchedule", tag: "Schedules", summary: "Create a schedule or replace its settings",
		body: scheduleRequest{}, responses: map[int]any{201: scheduleJSON{}, 200: scheduleJSON{}}},
	"DELETE /v1/schedules/{name}": {id: "deleteSchedule", tag: "Schedules", summary: "Delete a schedule",
		responses: map[int]any{204: nil}, errors: []int{404}},
	"POST /v1/schedules/{name}/pause": {id: "pauseSchedule", tag: "Schedules", summary: "Pause a schedule",
		responses: map[int]any{200: scheduleJSON{}}, errors: []int{404}},
	"POST /v1/schedules/{name}/resume": {id: "resumeSchedule", tag: "Schedules", summary: "Resume a schedule; runs missed meanwhile don't fire",
		responses: map[int]any{200: scheduleJSON{}}, errors: []int{404}},
	"POST /v1/schedules/{name}/trigger": {id: "triggerSchedule", tag: "Schedules", summary: "Run a schedule now",
		responses: map[int]any{202: scheduleJSON{}}, errors: []int{404}},

	"POST /hooks/{namespace}/{name}": {id: "receiveEvent", tag: "Webhooks", summary: "Receive an event from another service",
		description: "For the sender, not for API clients: the request is signed with the webhook's secret, the way its provider does it. " +
			"202 means the event is stored and its run will start; 200 that it was ignored, or had been delivered before.",
		body: object{}, responses: map[int]any{202: webhookEventJSON{}, 200: webhookEventJSON{}}, errors: []int{400, 401, 404, 413, 500}},
	"POST /v1/webhooks": {id: "createWebhook", tag: "Webhooks", summary: "Create a webhook",
		body: webhookRequest{}, responses: map[int]any{201: webhookJSON{}}, errors: []int{409}},
	"GET /v1/webhooks": {id: "listWebhooks", tag: "Webhooks", summary: "List webhooks with the last event of each",
		responses: map[int]any{200: []webhookJSON{}}},
	"GET /v1/webhooks/{name}": {id: "getWebhook", tag: "Webhooks", summary: "Get a webhook",
		responses: map[int]any{200: webhookJSON{}}, errors: []int{404}},
	"PUT /v1/webhooks/{name}": {id: "updateWebhook", tag: "Webhooks", summary: "Replace a webhook's settings",
		body: webhookRequest{}, responses: map[int]any{200: webhookJSON{}}, errors: []int{404}},
	"DELETE /v1/webhooks/{name}": {id: "deleteWebhook", tag: "Webhooks", summary: "Delete a webhook and its events; the runs stay",
		responses: map[int]any{204: nil}, errors: []int{404}},
	"POST /v1/webhooks/{name}/pause": {id: "pauseWebhook", tag: "Webhooks", summary: "Ignore a webhook's events for now",
		responses: map[int]any{200: webhookJSON{}}, errors: []int{404}},
	"POST /v1/webhooks/{name}/resume": {id: "resumeWebhook", tag: "Webhooks", summary: "Resume a webhook",
		responses: map[int]any{200: webhookJSON{}}, errors: []int{404}},
	"GET /v1/webhooks/{name}/events": {id: "listWebhookEvents", tag: "Webhooks", summary: "The latest events a webhook received, newest first",
		description: "The last 100 are kept, and the last 100 ignored ones.",
		query:       []parameter{limitParam}, responses: map[int]any{200: []webhookEventJSON{}}, errors: []int{404}},
	"GET /v1/webhooks/{name}/events/{id}": {id: "getWebhookEvent", tag: "Webhooks", summary: "Get an event with its payload",
		responses: map[int]any{200: webhookEventJSON{}}, errors: []int{404}},
	"POST /v1/webhooks/{name}/events/{id}/replay": {id: "replayWebhookEvent", tag: "Webhooks", summary: "Start a run for an event again",
		description: "Even if it was ignored, or its run already started.",
		responses:   map[int]any{202: webhookEventJSON{}}, errors: []int{404}},

	"GET /v1/queues": {id: "listQueues", tag: "Queues", summary: "List queues with their limits and load",
		responses: map[int]any{200: []queueJSON{}}},
	"PUT /v1/queues/{name}": {id: "putQueue", tag: "Queues", summary: "Set a queue's limits, or pause it",
		description: "Replaces all settings: what the body leaves out is reset.",
		body:        queueRequest{}, responses: map[int]any{200: queueJSON{}}},
	"DELETE /v1/queues/{name}": {id: "deleteQueue", tag: "Queues", summary: "Remove a queue's settings",
		responses: map[int]any{204: nil}, errors: []int{404}},

	"GET /v1/workers": {id: "listWorkers", tag: "Administration", summary: "Workers seen in the last five minutes",
		responses: map[int]any{200: []workerJSON{}}},
	"GET /v1/cluster": {id: "getCluster", tag: "Administration", summary: "The leader and every live coordinator",
		responses: map[int]any{200: clusterJSON{}}},
	"POST /v1/namespaces": {id: "createNamespace", tag: "Administration", summary: "Create a namespace",
		body: namespaceRequest{}, responses: map[int]any{201: namespaceJSON{}}, errors: []int{409}},
	"GET /v1/namespaces": {id: "listNamespaces", tag: "Administration", summary: "List namespaces",
		responses: map[int]any{200: []namespaceJSON{}}},
	"PUT /v1/namespaces/{name}": {id: "updateNamespace", tag: "Administration", summary: "Replace a namespace's settings",
		body: namespaceRequest{}, responses: map[int]any{200: namespaceJSON{}}, errors: []int{404}},
	"POST /v1/api-keys": {id: "createAPIKey", tag: "Administration", summary: "Create an API key",
		body: apiKeyRequest{}, responses: map[int]any{201: apiKeyJSON{}}},
	"GET /v1/api-keys": {id: "listAPIKeys", tag: "Administration", summary: "List API keys, without the keys themselves",
		responses: map[int]any{200: []apiKeyJSON{}}},
	"DELETE /v1/api-keys/{id}": {id: "revokeAPIKey", tag: "Administration", summary: "Revoke an API key",
		responses: map[int]any{204: nil}, errors: []int{404}},
}

// schemaNames names schemas whose type name wouldn't do. The rest are the
// type's name without its JSON suffix.
var schemaNames = map[reflect.Type]string{
	reflect.TypeFor[definitionJSON]():          "StoredDefinition",
	reflect.TypeFor[workflow.Definition]():     "WorkflowDefinition",
	reflect.TypeFor[workflow.Input]():          "WorkflowInput",
	reflect.TypeFor[workflow.Options]():        "StepOptions",
	reflect.TypeFor[workflow.Step]():           "StepDefinition",
	reflect.TypeFor[stepJSON]():                "StepState",
	reflect.TypeFor[waitJSON]():                "StepWait",
	reflect.TypeFor[spendJSON]():               "ModelSpend",
	reflect.TypeFor[usageJSON]():               "ModelUsage",
	reflect.TypeFor[ai.Usage]():                "AssistantUsage",
	reflect.TypeFor[ai.Answer]():               "AssistantAnswer",
	reflect.TypeFor[ai.Draft]():                "WorkflowDraft",
	reflect.TypeFor[task.Template]():           "TaskTemplate",
	reflect.TypeFor[schedule.WorkflowTarget](): "WorkflowTarget",
	reflect.TypeFor[llm.Message]():             "ModelMessage",
	reflect.TypeFor[llm.Tool]():                "ModelTool",
	reflect.TypeFor[llm.ToolCall]():            "ModelToolCall",
	reflect.TypeFor[historyJSON]():             "WorkflowHistory",
	reflect.TypeFor[historyEntryJSON]():        "HistoryEntry",
	reflect.TypeFor[forkOriginJSON]():          "ForkOrigin",
	reflect.TypeFor[codePollJSON]():            "CodeTurns",
	reflect.TypeFor[turnJSON]():                "CodeTurn",
	reflect.TypeFor[heldTurnJSON]():            "HeldCodeTurn",
	reflect.TypeFor[codeServedJSON]():          "ServedCode",
	reflect.TypeFor[codeStateJSON]():           "CodeState",
	reflect.TypeFor[errorResponse]():           "Error",
}

var schemaEnums = map[reflect.Type][]string{
	reflect.TypeFor[db.TaskStatus]():     {"QUEUED", "STARTED", "COMPLETED", "FAILED", "CANCELLED"},
	reflect.TypeFor[db.WorkflowStatus](): {"RUNNING", "COMPENSATING", "COMPLETED", "FAILED", "CANCELLED"},
	reflect.TypeFor[db.StepStatus](): {"PENDING", "RUNNING", "COMPLETED", "FAILED", "COMPENSATING", "COMPENSATED",
		"CANCELLED", "SKIPPED", "COMPENSATION_FAILED"},
	reflect.TypeFor[history.Recording](): {"full", "partial", "none"},
}

// schemaBuilder collects the schemas of the types it is asked about.
type schemaBuilder struct {
	schemas object
	types   map[string]reflect.Type
}

// schema describes how encoding/json writes a type. Structs and enums become
// references to a named schema.
func (b *schemaBuilder) schema(t reflect.Type) object {
	switch t {
	case reflect.TypeFor[time.Time]():
		return object{"type": "string", "format": "date-time"}
	case reflect.TypeFor[uuid.UUID]():
		return object{"type": "string", "format": "uuid"}
	case reflect.TypeFor[json.RawMessage]():
		return object{} // any JSON
	case reflect.TypeFor[workflow.Duration]():
		return object{"type": "string", "example": "1m30s", "description": "Requests may also use a number of seconds."}
	}
	if values, ok := schemaEnums[t]; ok {
		return b.named(t, func() object { return object{"type": "string", "enum": values} })
	}
	switch t.Kind() {
	case reflect.Bool:
		return object{"type": "boolean"}
	case reflect.Int64:
		return object{"type": "integer", "format": "int64"}
	case reflect.Int, reflect.Int32:
		return object{"type": "integer"}
	case reflect.Float64:
		return object{"type": "number", "format": "double"}
	case reflect.String:
		return object{"type": "string"}
	case reflect.Interface:
		return object{}
	case reflect.Pointer:
		return b.schema(t.Elem())
	case reflect.Slice:
		return object{"type": "array", "items": b.schema(t.Elem())}
	case reflect.Map:
		return object{"type": "object", "additionalProperties": b.schema(t.Elem())}
	case reflect.Struct:
		return b.named(t, func() object { return b.structure(t) })
	}
	panic(fmt.Sprintf("openapi: no schema for %s", t))
}

func (b *schemaBuilder) named(t reflect.Type, build func() object) object {
	name, ok := schemaNames[t]
	if !ok {
		name = strings.TrimSuffix(t.Name(), "JSON")
		name = strings.ToUpper(name[:1]) + name[1:]
	}
	if other, seen := b.types[name]; !seen {
		b.types[name] = t // before building it: types may refer to themselves
		b.schemas[name] = build()
	} else if other != t {
		panic(fmt.Sprintf("openapi: both %s and %s are called %s; add one to schemaNames", other, t, name))
	}
	return object{"$ref": "#/components/schemas/" + name}
}

func (b *schemaBuilder) structure(t reflect.Type) object {
	props, required := object{}, []string{}
	var add func(t reflect.Type)
	add = func(t reflect.Type) {
		for i := range t.NumField() {
			f := t.Field(i)
			name, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
			switch {
			case name == "-":
				continue
			case f.Anonymous && name == "":
				add(f.Type) // its fields are this struct's
				continue
			case !f.IsExported() || name == "":
				panic(fmt.Sprintf("openapi: %s.%s has no JSON name", t, f.Name))
			}
			s := b.schema(f.Type)
			optional := strings.Contains(opts, "omitempty")
			nullable := f.Type.Kind() == reflect.Pointer && (!optional || strings.HasSuffix(t.Name(), "Request"))
			doc := f.Tag.Get("doc")
			if _, ref := s["$ref"]; ref && (nullable || doc != "") {
				s = object{"allOf": []object{s}} // nothing may stand next to a $ref
				if nullable {
					s["type"] = "object" // which nullable needs beside it
				}
			}
			if nullable {
				s["nullable"] = true
			}
			if doc != "" {
				s["description"] = doc
			}
			props[name] = s
			if !optional {
				required = append(required, name)
			}
		}
	}
	add(t)
	out := object{"type": "object", "properties": props}
	if len(required) > 0 {
		out["required"] = required
	}
	return out
}

var pathParamRe = regexp.MustCompile(`\{(\w+)\}`)

// openAPIDocument builds the document for the given routes.
func openAPIDocument(routes []route) object {
	b := &schemaBuilder{schemas: object{}, types: make(map[string]reflect.Type)}
	content := func(media string, v any) object {
		return object{media: object{"schema": b.schema(reflect.TypeOf(v))}}
	}
	paths := object{}
	for _, r := range routes {
		op, ok := operations[r.pattern]
		if !ok {
			panic("openapi: " + r.pattern + " is not described in operations")
		}
		method, path, _ := strings.Cut(r.pattern, " ")

		params := []object{}
		for _, m := range pathParamRe.FindAllStringSubmatch(path, -1) {
			s := object{"type": "string"}
			switch m[1] {
			case "id":
				s["format"] = "uuid"
			case "seq":
				s = object{"type": "integer", "format": "int64"}
			}
			params = append(params, object{"name": m[1], "in": "path", "required": true, "schema": s})
		}
		for _, q := range op.query {
			params = append(params, object{"name": q.name, "in": "query", "description": q.description, "schema": q.schema})
		}

		responses := object{}
		for code, v := range op.responses {
			resp := object{"description": http.StatusText(code)}
			if v != nil {
				media := "application/json"
				if op.text != "" {
					media = op.text
				}
				resp["content"] = content(media, v)
			}
			responses[strconv.Itoa(code)] = resp
		}
		errs := op.errors
		if r.access != public {
			params = append(params, object{"$ref": "#/components/parameters/ActInNamespace"})
			errs = append([]int{400, 401, 403, 404, 500}, errs...)
		}
		for _, code := range errs {
			responses[strconv.Itoa(code)] = object{"description": http.StatusText(code), "content": content("application/json", errorResponse{})}
		}

		o := object{"operationId": op.id, "tags": []string{op.tag}, "summary": op.summary, "responses": responses}
		description := op.description
		switch r.access {
		case public:
			o["security"] = []object{}
		case admin:
			description = strings.TrimSpace("Needs an admin key. " + description)
		}
		if description != "" {
			o["description"] = description
		}
		if len(params) > 0 {
			o["parameters"] = params
		}
		if op.body != nil {
			c := content("application/json", op.body)
			if op.yaml {
				c["application/yaml"] = object{"schema": object{"type": "string"}}
			}
			o["requestBody"] = object{"required": !op.bodyOptional, "content": c}
		}
		if paths[path] == nil {
			paths[path] = object{}
		}
		paths[path].(object)[strings.ToLower(method)] = o
	}

	return object{
		"openapi": "3.0.3",
		"info": object{
			"title":       "Conductor",
			"version":     "v1",
			"description": "Durable tasks and workflows on Postgres. Every /v1 route needs an API key.",
			"license":     object{"name": "Apache-2.0", "url": "https://www.apache.org/licenses/LICENSE-2.0"},
		},
		"servers":  []object{{"url": "/"}},
		"security": []object{{"apiKey": []string{}}},
		"paths":    paths,
		"components": object{
			"schemas":         b.schemas,
			"securitySchemes": object{"apiKey": object{"type": "http", "scheme": "bearer"}},
			"parameters": object{"ActInNamespace": object{
				"name": namespaceHeader, "in": "header", "schema": object{"type": "string"},
				"description": "Act in this namespace instead of the key's own. Only for admin keys.",
			}},
		},
	}
}

func (s *Server) handleOpenAPI(w http.ResponseWriter, _ *http.Request) {
	s.openAPIOnce.Do(func() {
		doc, err := json.MarshalIndent(openAPIDocument(s.routes()), "", "  ")
		if err != nil {
			panic(err)
		}
		s.openAPI = append(doc, '\n')
	})
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(s.openAPI)
}
