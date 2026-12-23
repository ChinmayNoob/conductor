// Package client is a Go SDK for Conductor's HTTP API.
//
//	c := client.New("http://localhost:8081", os.Getenv("CONDUCTOR_API_KEY"))
//	task, err := c.SubmitTask(ctx, client.TaskRequest{Command: "echo hello"})
//	task, err = c.WaitForTask(ctx, task.ID)
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type Client struct {
	baseURL   string
	apiKey    string
	namespace string
	http      *http.Client
}

// New returns a client for the API at baseURL, e.g. "http://localhost:8081".
func New(baseURL, apiKey string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		http:    &http.Client{Timeout: 30 * time.Second},
	}
}

// WithNamespace returns a copy of the client that acts in another namespace.
// Only admin keys may switch namespaces; other keys are bound to their own.
func (c *Client) WithNamespace(ns string) *Client {
	cp := *c
	cp.namespace = ns
	return &cp
}

// WithHTTPClient returns a copy of the client that sends requests with h.
func (c *Client) WithHTTPClient(h *http.Client) *Client {
	cp := *c
	cp.http = h
	return &cp
}

// APIError is returned for non-2xx responses.
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("conductor API: %s (HTTP %d)", e.Message, e.StatusCode)
}

// StatusCode returns the HTTP status of an API error, or 0.
func StatusCode(err error) int {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.StatusCode
	}
	return 0
}

// IsNotFound reports whether err is an API 404.
func IsNotFound(err error) bool { return StatusCode(err) == http.StatusNotFound }

// do sends a request. body may be nil, a []byte (sent as-is), or a value
// marshalled to JSON. It returns the HTTP status code.
func (c *Client) do(ctx context.Context, method, path string, body, out any) (int, error) {
	var reader io.Reader
	contentType := "application/json"
	switch b := body.(type) {
	case nil:
	case []byte:
		reader = bytes.NewReader(b)
		contentType = "application/yaml"
	default:
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", contentType)
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	if c.namespace != "" {
		req.Header.Set("X-Conductor-Namespace", c.namespace)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		var e struct {
			Error string `json:"error"`
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if json.Unmarshal(raw, &e) != nil || e.Error == "" {
			e.Error = strings.TrimSpace(string(raw))
		}
		return resp.StatusCode, &APIError{StatusCode: resp.StatusCode, Message: e.Error}
	}
	if out == nil {
		return resp.StatusCode, nil
	}
	if raw, ok := out.(*[]byte); ok {
		*raw, err = io.ReadAll(resp.Body)
		return resp.StatusCode, err
	}
	return resp.StatusCode, json.NewDecoder(resp.Body).Decode(out)
}

// Health checks that the API is up and can reach its database.
func (c *Client) Health(ctx context.Context) error {
	_, err := c.do(ctx, http.MethodGet, "/health", nil, nil)
	return err
}

// --- Tasks ---

type HTTPSpec struct {
	Method       string            `json:"method,omitempty"`
	URL          string            `json:"url"`
	Headers      map[string]string `json:"headers,omitempty"`
	Body         string            `json:"body,omitempty"`
	ExpectStatus []int             `json:"expect_status,omitempty"`
}

type ContainerSpec struct {
	Image   string   `json:"image"`
	Command []string `json:"command,omitempty"`
	Memory  string   `json:"memory,omitempty"`
	CPUs    float64  `json:"cpus,omitempty"`
	Network string   `json:"network,omitempty"`
}

// K8sSpec runs a task as its own Kubernetes pod (type k8s).
type K8sSpec struct {
	Image          string            `json:"image"`
	Command        []string          `json:"command,omitempty"` // replaces the image's entrypoint
	Args           []string          `json:"args,omitempty"`
	CPU            string            `json:"cpu,omitempty"`    // request and limit, e.g. "500m"
	Memory         string            `json:"memory,omitempty"` // request and limit, e.g. "256Mi"
	ServiceAccount string            `json:"service_account,omitempty"`
	NodeSelector   map[string]string `json:"node_selector,omitempty"`
	RunAsUser      *int64            `json:"run_as_user,omitempty"`
}

// LLMSpec asks a language model for a completion (type llm).
type LLMSpec struct {
	Model       string         `json:"model,omitempty"`
	System      string         `json:"system,omitempty"`
	Prompt      string         `json:"prompt"`
	Schema      map[string]any `json:"schema,omitempty"` // a JSON Schema object; fields become outputs
	MaxTokens   int            `json:"max_tokens,omitempty"`
	Temperature *float64       `json:"temperature,omitempty"`
}

// MCPSpec calls one tool of an MCP server (type mcp). Header values may name
// environment variables the workers pass to tasks: "Bearer $GITHUB_TOKEN".
type MCPSpec struct {
	URL       string            `json:"url,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Command   string            `json:"command,omitempty"` // instead of a URL: a server speaking over stdin and stdout
	Tool      string            `json:"tool"`
	Arguments map[string]any    `json:"arguments,omitempty"`
}

// SandboxSpec is a program nobody has reviewed and what it may use (type
// sandbox). It has no network, and sees no environment but the request's Env.
type SandboxSpec struct {
	Language  string            `json:"language,omitempty"` // python (default) or shell
	Code      string            `json:"code"`
	Files     map[string]string `json:"files,omitempty"`      // text files to start with, by path
	FilesFrom string            `json:"files_from,omitempty"` // the ID of a sandbox task whose files to start with
	Image     string            `json:"image,omitempty"`      // default: the workers' CONDUCTOR_SANDBOX_IMAGE
	Memory    string            `json:"memory,omitempty"`     // default 256m
	CPUs      float64           `json:"cpus,omitempty"`       // default 1
	Processes int               `json:"processes,omitempty"`  // default 64
	Disk      string            `json:"disk,omitempty"`       // default and at most a quarter of the memory
	MaxOutput string            `json:"max_output,omitempty"` // default 256k
	Timeout   string            `json:"timeout,omitempty"`    // of the program alone, e.g. "30s"; default 1m
	GVisor    bool              `json:"gvisor,omitempty"`     // on gVisor, or not at all
}

// SandboxResult is what became of a sandboxed program. All text in it, names
// of files included, is the program's own: treat it as hostile.
type SandboxResult struct {
	ExitCode   int           `json:"exit_code"`
	Stopped    string        `json:"stopped,omitempty"` // why it was killed: timeout, memory or output
	Stdout     string        `json:"stdout,omitempty"`  // the beginning and the end, when it is long
	Stderr     string        `json:"stderr,omitempty"`
	Files      []SandboxFile `json:"files,omitempty"`    // what it left; see TaskFile
	NotKept    []SandboxLeft `json:"not_kept,omitempty"` // what it left that wasn't taken over
	Limits     SandboxLimits `json:"limits"`
	Runtime    string        `json:"runtime,omitempty"` // runc, or runsc for gVisor
	DurationMS int64         `json:"duration_ms"`
}

type SandboxFile struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

type SandboxLeft struct {
	Path string `json:"path"`
	Why  string `json:"why"`
}

// SandboxLimits are the limits a program ran with.
type SandboxLimits struct {
	MemoryBytes    int64   `json:"memory_bytes"`
	CPUs           float64 `json:"cpus"`
	Processes      int     `json:"processes"`
	DiskBytes      int64   `json:"disk_bytes"`
	OutputBytes    int64   `json:"output_bytes"`
	TimeoutSeconds int     `json:"timeout_seconds"`
}

// LLMUsage is what an llm task spent, over all its attempts.
type LLMUsage struct {
	Model        string  `json:"model,omitempty"`
	InputTokens  int64   `json:"input_tokens"`
	OutputTokens int64   `json:"output_tokens"`
	CostUSD      float64 `json:"cost_usd"`
}

type TaskRequest struct {
	Type              string            `json:"type,omitempty"` // shell (default), http, container, k8s, sandbox, llm, mcp
	Command           string            `json:"command,omitempty"`
	HTTP              *HTTPSpec         `json:"http,omitempty"`
	Container         *ContainerSpec    `json:"container,omitempty"`
	K8s               *K8sSpec          `json:"k8s,omitempty"`
	Sandbox           *SandboxSpec      `json:"sandbox,omitempty"`
	LLM               *LLMSpec          `json:"llm,omitempty"`
	MCP               *MCPSpec          `json:"mcp,omitempty"`
	Env               map[string]string `json:"env,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Queue             string            `json:"queue,omitempty"`
	Priority          int               `json:"priority,omitempty"`
	MaxRetries        *int              `json:"max_retries,omitempty"`
	RetryDelaySeconds int               `json:"retry_delay_seconds,omitempty"`
	TimeoutSeconds    int               `json:"timeout_seconds,omitempty"`
	DelaySeconds      int               `json:"delay_seconds,omitempty"`
	ScheduledAt       int64             `json:"scheduled_at,omitempty"`
	IdempotencyKey    string            `json:"idempotency_key,omitempty"`
}

// Retries is a helper for TaskRequest.MaxRetries.
func Retries(n int) *int { return &n }

type Task struct {
	ID             string            `json:"id"`
	Namespace      string            `json:"namespace"`
	Queue          string            `json:"queue"`
	Type           string            `json:"type"`
	Command        string            `json:"command"`
	Spec           json.RawMessage   `json:"spec,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
	Status         string            `json:"status"`
	Priority       int               `json:"priority"`
	MaxRetries     int               `json:"max_retries"`
	RetryCount     int               `json:"retry_count"`
	TimeoutSeconds int               `json:"timeout_seconds"`
	ScheduledAt    time.Time         `json:"scheduled_at"`
	PickedAt       *time.Time        `json:"picked_at,omitempty"`
	StartedAt      *time.Time        `json:"started_at,omitempty"`
	CompletedAt    *time.Time        `json:"completed_at,omitempty"`
	FailedAt       *time.Time        `json:"failed_at,omitempty"`
	CancelledAt    *time.Time        `json:"cancelled_at,omitempty"`
	Output         string            `json:"output,omitempty"`
	Outputs        map[string]string `json:"outputs,omitempty"`
	ErrorMessage   string            `json:"error_message,omitempty"`
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	WorkflowID     string            `json:"workflow_id,omitempty"`
	WorkerID       *int64            `json:"worker_id,omitempty"`
	Attempt        int               `json:"attempt"`
	TraceID        string            `json:"trace_id,omitempty"` // set when tracing is on
	LLMUsage       *LLMUsage         `json:"llm_usage,omitempty"`
	Sandbox        *SandboxResult    `json:"sandbox,omitempty"` // once a sandbox task has ended; not in lists
	CreatedAt      time.Time         `json:"created_at"`

	// Created is false when SubmitTask matched an existing idempotency key.
	Created bool `json:"-"`
}

// Done reports whether the task reached a final status.
func (t *Task) Done() bool {
	return t.Status == "COMPLETED" || t.Status == "FAILED" || t.Status == "CANCELLED"
}

func (c *Client) SubmitTask(ctx context.Context, req TaskRequest) (*Task, error) {
	var t Task
	code, err := c.do(ctx, http.MethodPost, "/v1/tasks", req, &t)
	t.Created = code == http.StatusCreated
	return &t, err
}

func (c *Client) GetTask(ctx context.Context, id string) (*Task, error) {
	var t Task
	_, err := c.do(ctx, http.MethodGet, "/v1/tasks/"+url.PathEscape(id), nil, &t)
	return &t, err
}

// TaskFile returns a file that the program of a sandbox task left. The
// content is up to the program. So is the path: don't write to it as it is.
func (c *Client) TaskFile(ctx context.Context, id, path string) ([]byte, error) {
	var content []byte
	_, err := c.do(ctx, http.MethodGet, "/v1/tasks/"+url.PathEscape(id)+"/file?path="+url.QueryEscape(path), nil, &content)
	return content, err
}

type TaskFilter struct {
	Status     string
	Queue      string
	WorkflowID string
	Limit      int
}

// ListTasks returns recent tasks, newest first.
func (c *Client) ListTasks(ctx context.Context, f TaskFilter) ([]Task, error) {
	q := url.Values{}
	for k, v := range map[string]string{"status": f.Status, "queue": f.Queue, "workflow_id": f.WorkflowID} {
		if v != "" {
			q.Set(k, v)
		}
	}
	if f.Limit > 0 {
		q.Set("limit", strconv.Itoa(f.Limit))
	}
	var tasks []Task
	_, err := c.do(ctx, http.MethodGet, "/v1/tasks?"+q.Encode(), nil, &tasks)
	return tasks, err
}

func (c *Client) CancelTask(ctx context.Context, id string) (*Task, error) {
	var t Task
	_, err := c.do(ctx, http.MethodPost, "/v1/tasks/"+url.PathEscape(id)+"/cancel", nil, &t)
	return &t, err
}

// RequeueTask gives a permanently failed task a fresh set of retries.
func (c *Client) RequeueTask(ctx context.Context, id string) (*Task, error) {
	var t Task
	_, err := c.do(ctx, http.MethodPost, "/v1/tasks/"+url.PathEscape(id)+"/requeue", nil, &t)
	return &t, err
}

// DeadLetter lists permanently failed tasks that aren't workflow steps.
func (c *Client) DeadLetter(ctx context.Context, limit int) ([]Task, error) {
	path := "/v1/dead-letter"
	if limit > 0 {
		path += "?limit=" + strconv.Itoa(limit)
	}
	var tasks []Task
	_, err := c.do(ctx, http.MethodGet, path, nil, &tasks)
	return tasks, err
}

// Stats returns task counts by status, plus "total".
func (c *Client) Stats(ctx context.Context) (map[string]int, error) {
	var stats map[string]int
	_, err := c.do(ctx, http.MethodGet, "/v1/stats", nil, &stats)
	return stats, err
}

// Attempt is one dispatch of a task: the earlier, failed ones and the latest.
type Attempt struct {
	Attempt    int        `json:"attempt"`
	Status     string     `json:"status"`
	WorkerID   *int64     `json:"worker_id,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Error      string     `json:"error,omitempty"`
	Output     string     `json:"output,omitempty"`
	Current    bool       `json:"current"`
}

// TaskAttempts lists every attempt of a task, oldest first.
func (c *Client) TaskAttempts(ctx context.Context, id string) ([]Attempt, error) {
	var list []Attempt
	_, err := c.do(ctx, http.MethodGet, "/v1/tasks/"+url.PathEscape(id)+"/attempts", nil, &list)
	return list, err
}

// TaskLogs copies a task's output to w. With follow, it streams live output
// until the task finishes (across retries) or ctx ends.
func (c *Client) TaskLogs(ctx context.Context, id string, follow bool, w io.Writer) error {
	path := "/v1/tasks/" + url.PathEscape(id) + "/logs"
	if follow {
		path += "?follow=true"
	}
	body, err := c.stream(ctx, path)
	if err != nil {
		return err
	}
	defer body.Close()
	_, err = io.Copy(w, body)
	if ctx.Err() != nil {
		return nil // stopped following
	}
	return err
}

// stream opens a response to read as it arrives.
func (c *Client) stream(ctx context.Context, path string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil, err
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	if c.namespace != "" {
		req.Header.Set("X-Conductor-Namespace", c.namespace)
	}
	// No client timeout: what is followed may run for a long time.
	resp, err := (&http.Client{Transport: c.http.Transport}).Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		defer resp.Body.Close()
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		var e struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(raw, &e) != nil || e.Error == "" {
			e.Error = strings.TrimSpace(string(raw))
		}
		return nil, &APIError{StatusCode: resp.StatusCode, Message: e.Error}
	}
	return resp.Body, nil
}

// WaitForTask polls until the task finishes or ctx is done.
func (c *Client) WaitForTask(ctx context.Context, id string) (*Task, error) {
	return poll(ctx, func() (*Task, bool, error) {
		t, err := c.GetTask(ctx, id)
		if err != nil {
			return nil, false, err
		}
		return t, t.Done(), nil
	})
}

// --- Workflow definitions ---

type Definition struct {
	Name        string          `json:"name"`
	Version     int             `json:"version"`
	Description string          `json:"description,omitempty"`
	Steps       int             `json:"steps"`
	CreatedAt   time.Time       `json:"created_at"`
	Definition  json.RawMessage `json:"definition,omitempty"`

	// Inputs is nil if the workflow declares none and so accepts any.
	Inputs map[string]WorkflowInput `json:"inputs,omitempty"`
	// Tool is whether AI tools see the workflow as a tool of its own.
	Tool bool `json:"tool,omitempty"`
	// Code is set for a workflow that is a function in somebody's program.
	Code *CodeSpec `json:"code,omitempty"`

	// Created is false when the uploaded definition matched the latest version.
	Created bool `json:"-"`
}

// CodeSpec says where the function of a workflow is.
type CodeSpec struct {
	App     string `json:"app"`
	Version int    `json:"version"`
}

// WorkflowInput is an input a workflow declares.
type WorkflowInput struct {
	Required    bool    `json:"required,omitempty"`
	Default     *string `json:"default,omitempty"`
	Description string  `json:"description,omitempty"`
}

// ApplyDefinition uploads a workflow definition (YAML or JSON). An unchanged
// definition doesn't create a new version.
func (c *Client) ApplyDefinition(ctx context.Context, spec []byte) (*Definition, error) {
	var d Definition
	code, err := c.do(ctx, http.MethodPut, "/v1/workflow-definitions", spec, &d)
	d.Created = code == http.StatusCreated
	return &d, err
}

func (c *Client) ListDefinitions(ctx context.Context) ([]Definition, error) {
	var defs []Definition
	_, err := c.do(ctx, http.MethodGet, "/v1/workflow-definitions", nil, &defs)
	return defs, err
}

// GetDefinition returns a version of a definition (0 = latest).
func (c *Client) GetDefinition(ctx context.Context, name string, version int) (*Definition, error) {
	var d Definition
	_, err := c.do(ctx, http.MethodGet, definitionPath(name, version, ""), nil, &d)
	return &d, err
}

// GetDefinitionYAML returns a definition as YAML.
func (c *Client) GetDefinitionYAML(ctx context.Context, name string, version int) ([]byte, error) {
	var raw []byte
	_, err := c.do(ctx, http.MethodGet, definitionPath(name, version, "yaml"), nil, &raw)
	return raw, err
}

func definitionPath(name string, version int, format string) string {
	q := url.Values{}
	if version > 0 {
		q.Set("version", strconv.Itoa(version))
	}
	if format != "" {
		q.Set("format", format)
	}
	return "/v1/workflow-definitions/" + url.PathEscape(name) + "?" + q.Encode()
}

// --- Workflow runs ---

type Workflow struct {
	ID              string          `json:"id"`
	Namespace       string          `json:"namespace"`
	Workflow        string          `json:"workflow"`
	Version         *int            `json:"version,omitempty"`
	Status          string          `json:"status"`
	Input           json.RawMessage `json:"input"`
	ErrorMessage    string          `json:"error_message,omitempty"`
	CancelRequested bool            `json:"cancel_requested"`
	TraceID         string          `json:"trace_id,omitempty"`
	LLMSpend        *LLMSpend       `json:"llm_spend,omitempty"` // detail view only
	IdempotencyKey  string          `json:"idempotency_key,omitempty"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
	Steps           []WorkflowStep  `json:"steps,omitempty"`
	ForkedFrom      *ForkOrigin     `json:"forked_from,omitempty"`
	Forks           []Fork          `json:"forks,omitempty"` // detail view only
	AsOf            *Moment         `json:"as_of,omitempty"` // set by GetWorkflowAt
	Code            *CodeState      `json:"code,omitempty"`  // of a workflow that is code; detail view only

	// Created is false when StartWorkflow or ForkWorkflow matched an existing
	// idempotency key.
	Created bool `json:"-"`
}

// CodeState is what a run of code has besides its steps.
type CodeState struct {
	App     string `json:"app"`
	Version int    `json:"version"`
	Turn    int    `json:"turn"` // counts the times a process took the run
	// State is running, queued (no process that serves this version has it
	// yet) or waiting (for a step), or empty once the run has ended.
	State       string          `json:"state,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"` // what the function returned, unless it is large
	ResultBytes int             `json:"result_bytes,omitempty"`
}

type WorkflowStep struct {
	Name                   string            `json:"name"`
	Status                 string            `json:"status"`
	DependsOn              []string          `json:"depends_on,omitempty"`
	TaskID                 string            `json:"task_id,omitempty"`
	TaskStatus             string            `json:"task_status,omitempty"`
	Error                  string            `json:"error,omitempty"`
	Outputs                map[string]string `json:"outputs,omitempty"`
	CompensationTaskID     string            `json:"compensation_task_id,omitempty"`
	CompensationTaskStatus string            `json:"compensation_task_status,omitempty"`
	Wait                   *StepWait         `json:"wait,omitempty"` // approval and signal steps
	AgentRunID             string            `json:"agent_run_id,omitempty"`
	Agent                  *AgentState       `json:"agent,omitempty"` // agent steps
	// Items counts a for_each step's items by status.
	Items map[string]int `json:"items,omitempty"`
	// InheritedFrom is the run that did this step, if a fork took over its
	// result.
	InheritedFrom string `json:"inherited_from,omitempty"`

	// Steps of code. They appear as the function comes to them.
	Kind        string          `json:"kind,omitempty"`     // run, sleep, approval, signal or task
	Call        string          `json:"call,omitempty"`     // like pack('box-1')
	Attempt     int             `json:"attempt,omitempty"`  // of a run step's function
	RetryAt     *time.Time      `json:"retry_at,omitempty"` // when it is called again
	Result      json.RawMessage `json:"result,omitempty"`   // unless it is large
	ResultBytes int             `json:"result_bytes,omitempty"`

	// GetWorkflowAt also tells how the step went until then.
	StartedAt *time.Time    `json:"started_at,omitempty"`
	EndedAt   *time.Time    `json:"ended_at,omitempty"`
	Attempts  []StepAttempt `json:"attempts,omitempty"`
}

// AgentState is how far an agent step's agent is.
type AgentState struct {
	Turn      int    `json:"turn"`
	Phase     string `json:"phase"` // think (a model call) or act (tool calls)
	ToolCalls int    `json:"tool_calls"`
}

// Progress is the step's status, with how far its items are if it has any,
// like "RUNNING 37/200".
func (s *WorkflowStep) Progress() string {
	total, waiting := 0, s.Items["PENDING"]+s.Items["RUNNING"]
	for _, n := range s.Items {
		total += n
	}
	if total == 0 {
		return s.Status
	}
	return fmt.Sprintf("%s %d/%d", s.Status, total-waiting, total)
}

// StepItem is one item of a step with for_each.
type StepItem struct {
	Index                  int               `json:"index"`
	Value                  json.RawMessage   `json:"value"`
	Status                 string            `json:"status"`
	TaskID                 string            `json:"task_id,omitempty"`
	TaskStatus             string            `json:"task_status,omitempty"`
	Error                  string            `json:"error,omitempty"`
	Outputs                map[string]string `json:"outputs,omitempty"`
	CompensationTaskID     string            `json:"compensation_task_id,omitempty"`
	CompensationTaskStatus string            `json:"compensation_task_status,omitempty"`
	AgentRunID             string            `json:"agent_run_id,omitempty"`
}

// StepItems lists the items of a for_each step, in order.
func (c *Client) StepItems(ctx context.Context, workflowID, step string) ([]StepItem, error) {
	var items []StepItem
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows/"+url.PathEscape(workflowID)+"/steps/"+url.PathEscape(step)+"/items", nil, &items)
	return items, err
}

// StepItemsAt lists the items of a for_each step as they were right after an
// entry of the run's history.
func (c *Client) StepItemsAt(ctx context.Context, workflowID, step string, seq int64) ([]StepItem, error) {
	var items []StepItem
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows/"+url.PathEscape(workflowID)+"/steps/"+url.PathEscape(step)+"/items?at="+strconv.FormatInt(seq, 10), nil, &items)
	return items, err
}

// Step returns the step with this name, or nil.
func (w *Workflow) Step(name string) *WorkflowStep {
	for i := range w.Steps {
		if w.Steps[i].Name == name {
			return &w.Steps[i]
		}
	}
	return nil
}

// Done reports whether the workflow reached a final status.
func (w *Workflow) Done() bool {
	return w.Status == "COMPLETED" || w.Status == "FAILED" || w.Status == "CANCELLED"
}

type WorkflowRequest struct {
	Workflow       string `json:"workflow"`          // definition name
	Version        int    `json:"version,omitempty"` // 0 = latest
	Input          any    `json:"input,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

func (c *Client) StartWorkflow(ctx context.Context, req WorkflowRequest) (*Workflow, error) {
	var wf Workflow
	code, err := c.do(ctx, http.MethodPost, "/v1/workflows", req, &wf)
	wf.Created = code == http.StatusCreated
	return &wf, err
}

func (c *Client) GetWorkflow(ctx context.Context, id string) (*Workflow, error) {
	var wf Workflow
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows/"+url.PathEscape(id), nil, &wf)
	return &wf, err
}

// ListWorkflows lists runs, newest first (limit 0 = the API's default).
func (c *Client) ListWorkflows(ctx context.Context, limit int) ([]Workflow, error) {
	return c.FindWorkflows(ctx, WorkflowFilter{Limit: limit})
}

// WorkflowFilter selects runs. Empty fields don't filter.
type WorkflowFilter struct {
	Workflow string // definition name
	Status   string
	Limit    int // 0 = the API's default
}

// FindWorkflows lists the runs that match, newest first, without their steps.
func (c *Client) FindWorkflows(ctx context.Context, f WorkflowFilter) ([]Workflow, error) {
	q := url.Values{}
	if f.Workflow != "" {
		q.Set("workflow", f.Workflow)
	}
	if f.Status != "" {
		q.Set("status", f.Status)
	}
	if f.Limit > 0 {
		q.Set("limit", strconv.Itoa(f.Limit))
	}
	var wfs []Workflow
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows?"+q.Encode(), nil, &wfs)
	return wfs, err
}

func (c *Client) CancelWorkflow(ctx context.Context, id string) (*Workflow, error) {
	var wf Workflow
	_, err := c.do(ctx, http.MethodPost, "/v1/workflows/"+url.PathEscape(id)+"/cancel", nil, &wf)
	return &wf, err
}

// StepWait is what an approval or signal step waits for.
type StepWait struct {
	Kind      string     `json:"kind"`              // approval, signal or sleep
	Message   string     `json:"message,omitempty"` // the question, or the signal's name
	Deadline  *time.Time `json:"deadline,omitempty"`
	Waiting   bool       `json:"waiting"`
	DecidedBy string     `json:"decided_by,omitempty"`
}

// ApproveStep approves a run's waiting approval step.
func (c *Client) ApproveStep(ctx context.Context, workflowID, step, comment string) (*Workflow, error) {
	return c.decide(ctx, workflowID, step, "approve", comment)
}

// RejectStep rejects a run's waiting approval step: it fails, and the run
// compensates.
func (c *Client) RejectStep(ctx context.Context, workflowID, step, comment string) (*Workflow, error) {
	return c.decide(ctx, workflowID, step, "reject", comment)
}

func (c *Client) decide(ctx context.Context, workflowID, step, verb, comment string) (*Workflow, error) {
	var wf Workflow
	_, err := c.do(ctx, http.MethodPost, "/v1/workflows/"+url.PathEscape(workflowID)+"/steps/"+url.PathEscape(step)+"/"+verb,
		map[string]string{"comment": comment}, &wf)
	return &wf, err
}

// Signal sends a signal to a run; payload (a struct or map) becomes the
// waiting step's outputs. delivered is false when no step waits for it yet:
// it is kept until one does.
func (c *Client) Signal(ctx context.Context, workflowID, name string, payload any) (delivered bool, err error) {
	if payload == nil {
		payload = map[string]any{}
	}
	var out struct {
		Delivered bool `json:"delivered"`
	}
	_, err = c.do(ctx, http.MethodPost, "/v1/workflows/"+url.PathEscape(workflowID)+"/signals/"+url.PathEscape(name), payload, &out)
	return out.Delivered, err
}

// Approval is an approval step waiting for a decision.
type Approval struct {
	WorkflowID string     `json:"workflow_id"`
	Workflow   string     `json:"workflow"`
	Step       string     `json:"step"`
	Message    string     `json:"message"`
	Deadline   *time.Time `json:"deadline,omitempty"`
	OnTimeout  string     `json:"on_timeout,omitempty"`
	Since      time.Time  `json:"since"`
}

// ListApprovals lists approval steps waiting in the namespace.
func (c *Client) ListApprovals(ctx context.Context) ([]Approval, error) {
	var list []Approval
	_, err := c.do(ctx, http.MethodGet, "/v1/approvals", nil, &list)
	return list, err
}

// WaitForWorkflow polls until the workflow finishes or ctx is done.
func (c *Client) WaitForWorkflow(ctx context.Context, id string) (*Workflow, error) {
	return poll(ctx, func() (*Workflow, bool, error) {
		wf, err := c.GetWorkflow(ctx, id)
		if err != nil {
			return nil, false, err
		}
		return wf, wf.Done(), nil
	})
}

// --- Schedules ---

type ScheduleRequest struct {
	Name          string             `json:"name"`
	Cron          string             `json:"cron"`               // "*/5 * * * *", "@hourly", "@every 30s"
	Timezone      string             `json:"timezone,omitempty"` // default UTC
	MisfirePolicy string             `json:"misfire_policy,omitempty"`
	Enabled       *bool              `json:"enabled,omitempty"`
	Task          *TaskRequest       `json:"task,omitempty"`
	Workflow      *ScheduledWorkflow `json:"workflow,omitempty"`
}

type ScheduledWorkflow struct {
	Name    string `json:"name"`
	Version int    `json:"version,omitempty"`
	Input   any    `json:"input,omitempty"`
}

type Schedule struct {
	ID            string          `json:"id"`
	Name          string          `json:"name"`
	Cron          string          `json:"cron"`
	Timezone      string          `json:"timezone"`
	MisfirePolicy string          `json:"misfire_policy"`
	Enabled       bool            `json:"enabled"`
	Target        json.RawMessage `json:"target"`
	NextRunAt     *time.Time      `json:"next_run_at,omitempty"`
	Upcoming      []time.Time     `json:"upcoming,omitempty"`
	LastRunAt     *time.Time      `json:"last_run_at,omitempty"`
	LastRunID     string          `json:"last_run_id,omitempty"`
	LastError     string          `json:"last_error,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
}

func (c *Client) CreateSchedule(ctx context.Context, req ScheduleRequest) (*Schedule, error) {
	var s Schedule
	_, err := c.do(ctx, http.MethodPost, "/v1/schedules", req, &s)
	return &s, err
}

// PutSchedule creates the schedule named in req or replaces its settings,
// keeping its run history. created reports which happened.
func (c *Client) PutSchedule(ctx context.Context, req ScheduleRequest) (s *Schedule, created bool, err error) {
	s = &Schedule{}
	code, err := c.do(ctx, http.MethodPut, "/v1/schedules/"+url.PathEscape(req.Name), req, s)
	return s, code == http.StatusCreated, err
}

func (c *Client) ListSchedules(ctx context.Context) ([]Schedule, error) {
	var list []Schedule
	_, err := c.do(ctx, http.MethodGet, "/v1/schedules", nil, &list)
	return list, err
}

func (c *Client) GetSchedule(ctx context.Context, name string) (*Schedule, error) {
	var s Schedule
	_, err := c.do(ctx, http.MethodGet, "/v1/schedules/"+url.PathEscape(name), nil, &s)
	return &s, err
}

func (c *Client) DeleteSchedule(ctx context.Context, name string) error {
	_, err := c.do(ctx, http.MethodDelete, "/v1/schedules/"+url.PathEscape(name), nil, nil)
	return err
}

// ScheduleAction is "pause", "resume" or "trigger" (fire now).
func (c *Client) ScheduleAction(ctx context.Context, name, action string) (*Schedule, error) {
	var s Schedule
	_, err := c.do(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(name)+"/"+action, nil, &s)
	return &s, err
}

// --- Webhooks ---

// WebhookRequest makes another service's events start runs.
type WebhookRequest struct {
	Name     string            `json:"name"`
	Provider string            `json:"provider"`         // github, stripe or standard
	Secret   string            `json:"secret,omitempty"` // empty: the server makes one, or keeps the old one
	Workflow string            `json:"workflow"`
	Version  int               `json:"version,omitempty"`
	Input    map[string]any    `json:"input,omitempty"`  // with ${{ event.* }} expressions
	Events   []string          `json:"events,omitempty"` // empty: all
	Match    map[string]string `json:"match,omitempty"`  // payload field -> its value
	Enabled  *bool             `json:"enabled,omitempty"`
}

type Webhook struct {
	ID             string            `json:"id"`
	Name           string            `json:"name"`
	Provider       string            `json:"provider"`
	Path           string            `json:"path"` // where the sender posts, below the API's URL
	Workflow       string            `json:"workflow"`
	Version        int               `json:"version,omitempty"`
	Input          json.RawMessage   `json:"input"`
	Events         []string          `json:"events"`
	Match          map[string]string `json:"match,omitempty"`
	Enabled        bool              `json:"enabled"`
	Secret         string            `json:"secret,omitempty"` // only from CreateWebhook, if the server made it
	LastEvent      *WebhookEvent     `json:"last_event,omitempty"`
	LastRejectedAt *time.Time        `json:"last_rejected_at,omitempty"`
	LastRejection  string            `json:"last_rejection,omitempty"`
	CreatedAt      time.Time         `json:"created_at"`
	UpdatedAt      time.Time         `json:"updated_at"`
}

// WebhookEvent is an event a webhook received.
type WebhookEvent struct {
	ID         string          `json:"id"`
	DeliveryID string          `json:"delivery_id"` // the sender's
	Event      string          `json:"event"`
	Status     string          `json:"status"` // PENDING, STARTED, FAILED or IGNORED
	Reason     string          `json:"reason,omitempty"`
	WorkflowID string          `json:"workflow_id,omitempty"`
	ReceivedAt time.Time       `json:"received_at"`
	Payload    json.RawMessage `json:"payload,omitempty"` // only from GetWebhookEvent
}

func (c *Client) CreateWebhook(ctx context.Context, req WebhookRequest) (*Webhook, error) {
	var w Webhook
	_, err := c.do(ctx, http.MethodPost, "/v1/webhooks", req, &w)
	return &w, err
}

// UpdateWebhook replaces the settings of the webhook named in req.
func (c *Client) UpdateWebhook(ctx context.Context, req WebhookRequest) (*Webhook, error) {
	var w Webhook
	_, err := c.do(ctx, http.MethodPut, "/v1/webhooks/"+url.PathEscape(req.Name), req, &w)
	return &w, err
}

func (c *Client) ListWebhooks(ctx context.Context) ([]Webhook, error) {
	var list []Webhook
	_, err := c.do(ctx, http.MethodGet, "/v1/webhooks", nil, &list)
	return list, err
}

func (c *Client) GetWebhook(ctx context.Context, name string) (*Webhook, error) {
	var w Webhook
	_, err := c.do(ctx, http.MethodGet, "/v1/webhooks/"+url.PathEscape(name), nil, &w)
	return &w, err
}

func (c *Client) DeleteWebhook(ctx context.Context, name string) error {
	_, err := c.do(ctx, http.MethodDelete, "/v1/webhooks/"+url.PathEscape(name), nil, nil)
	return err
}

// WebhookAction is "pause" or "resume".
func (c *Client) WebhookAction(ctx context.Context, name, action string) (*Webhook, error) {
	var w Webhook
	_, err := c.do(ctx, http.MethodPost, "/v1/webhooks/"+url.PathEscape(name)+"/"+action, nil, &w)
	return &w, err
}

// ListWebhookEvents lists the latest events a webhook received, newest first.
func (c *Client) ListWebhookEvents(ctx context.Context, name string, limit int) ([]WebhookEvent, error) {
	path := "/v1/webhooks/" + url.PathEscape(name) + "/events"
	if limit > 0 {
		path += "?limit=" + strconv.Itoa(limit)
	}
	var list []WebhookEvent
	_, err := c.do(ctx, http.MethodGet, path, nil, &list)
	return list, err
}

func (c *Client) GetWebhookEvent(ctx context.Context, name, id string) (*WebhookEvent, error) {
	var e WebhookEvent
	_, err := c.do(ctx, http.MethodGet, "/v1/webhooks/"+url.PathEscape(name)+"/events/"+url.PathEscape(id), nil, &e)
	return &e, err
}

// ReplayWebhookEvent starts another run for an event. It returns the new
// event that stands for it.
func (c *Client) ReplayWebhookEvent(ctx context.Context, name, id string) (*WebhookEvent, error) {
	var e WebhookEvent
	_, err := c.do(ctx, http.MethodPost, "/v1/webhooks/"+url.PathEscape(name)+"/events/"+url.PathEscape(id)+"/replay", nil, &e)
	return &e, err
}

// --- Queues, workers, namespaces ---

// LLMSpend is model usage summed over a workflow run.
type LLMSpend struct {
	Tokens  int64   `json:"tokens"`
	CostUSD float64 `json:"cost_usd"`
}

type Queue struct {
	Name              string    `json:"name"`
	ConcurrencyLimit  *int      `json:"concurrency_limit"`
	RateLimit         *int      `json:"rate_limit"`
	RatePeriodSeconds int       `json:"rate_period_seconds"`
	TokensPerMinute   *int64    `json:"tokens_per_minute"`
	Paused            bool      `json:"paused"`
	Queued            int       `json:"queued"`
	Running           int       `json:"running"`
	UpdatedAt         time.Time `json:"updated_at"`
}

type QueueSettings struct {
	ConcurrencyLimit  *int   `json:"concurrency_limit"`
	RateLimit         *int   `json:"rate_limit"`
	RatePeriodSeconds int    `json:"rate_period_seconds,omitempty"`
	TokensPerMinute   *int64 `json:"tokens_per_minute"` // llm tasks' model tokens
	Paused            bool   `json:"paused"`
}

func (c *Client) ListQueues(ctx context.Context) ([]Queue, error) {
	var list []Queue
	_, err := c.do(ctx, http.MethodGet, "/v1/queues", nil, &list)
	return list, err
}

func (c *Client) PutQueue(ctx context.Context, name string, s QueueSettings) (*Queue, error) {
	var q Queue
	_, err := c.do(ctx, http.MethodPut, "/v1/queues/"+url.PathEscape(name), s, &q)
	return &q, err
}

func (c *Client) DeleteQueue(ctx context.Context, name string) error {
	_, err := c.do(ctx, http.MethodDelete, "/v1/queues/"+url.PathEscape(name), nil, nil)
	return err
}

type Worker struct {
	ID        int64             `json:"id"`
	Address   string            `json:"address"`
	Status    string            `json:"status"`
	Slots     int               `json:"slots"`
	Running   int               `json:"running"`
	Labels    map[string]string `json:"labels"`
	FirstSeen time.Time         `json:"first_seen"`
	LastSeen  time.Time         `json:"last_seen"`
}

// ListWorkers lists recently seen workers (admin).
func (c *Client) ListWorkers(ctx context.Context) ([]Worker, error) {
	var list []Worker
	_, err := c.do(ctx, http.MethodGet, "/v1/workers", nil, &list)
	return list, err
}

type Namespace struct {
	Name               string    `json:"name"`
	MaxPendingTasks    *int      `json:"max_pending_tasks"`
	MaxConcurrency     *int      `json:"max_concurrency"`
	MaxLLMTokensPerDay *int64    `json:"max_llm_tokens_per_day"`
	MaxLLMCostPerDay   *float64  `json:"max_llm_cost_per_day"`
	AIAssist           bool      `json:"ai_assist"` // send redacted failures to the model for explanations
	CreatedAt          time.Time `json:"created_at"`
}

func namespaceBody(n Namespace) map[string]any {
	return map[string]any{"name": n.Name, "max_pending_tasks": n.MaxPendingTasks, "max_concurrency": n.MaxConcurrency,
		"max_llm_tokens_per_day": n.MaxLLMTokensPerDay, "max_llm_cost_per_day": n.MaxLLMCostPerDay, "ai_assist": n.AIAssist}
}

func (c *Client) CreateNamespace(ctx context.Context, n Namespace) (*Namespace, error) {
	var out Namespace
	_, err := c.do(ctx, http.MethodPost, "/v1/namespaces", namespaceBody(n), &out)
	return &out, err
}

func (c *Client) UpdateNamespace(ctx context.Context, n Namespace) (*Namespace, error) {
	var out Namespace
	_, err := c.do(ctx, http.MethodPut, "/v1/namespaces/"+url.PathEscape(n.Name), namespaceBody(n), &out)
	return &out, err
}

func (c *Client) ListNamespaces(ctx context.Context) ([]Namespace, error) {
	var list []Namespace
	_, err := c.do(ctx, http.MethodGet, "/v1/namespaces", nil, &list)
	return list, err
}

// --- Cluster ---

type ClusterLeader struct {
	ID          string     `json:"id"`
	Address     string     `json:"address"`
	Epoch       int64      `json:"epoch"`
	ElectedAt   *time.Time `json:"elected_at,omitempty"`
	HeartbeatAt *time.Time `json:"heartbeat_at,omitempty"`
}

type ClusterCoordinator struct {
	ID        string    `json:"id"`
	Address   string    `json:"address"`
	Leader    bool      `json:"leader"`
	StartedAt time.Time `json:"started_at"`
	LastSeen  time.Time `json:"last_seen"`
}

type Cluster struct {
	Leader       *ClusterLeader       `json:"leader"`
	Coordinators []ClusterCoordinator `json:"coordinators"`
}

// Cluster returns the elected leader and the live coordinators (admin).
func (c *Client) Cluster(ctx context.Context) (*Cluster, error) {
	var out Cluster
	_, err := c.do(ctx, http.MethodGet, "/v1/cluster", nil, &out)
	return &out, err
}

// --- API keys (admin only) ---

type APIKey struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	Prefix    string     `json:"prefix"`
	Namespace string     `json:"namespace"`
	Admin     bool       `json:"admin"`
	CreatedAt time.Time  `json:"created_at"`
	RevokedAt *time.Time `json:"revoked_at,omitempty"`
	// Key is the secret, only returned by CreateAPIKey.
	Key string `json:"key,omitempty"`
}

// CreateAPIKey creates a key bound to a namespace ("" = default).
func (c *Client) CreateAPIKey(ctx context.Context, name, namespace string, admin bool) (*APIKey, error) {
	var k APIKey
	_, err := c.do(ctx, http.MethodPost, "/v1/api-keys",
		map[string]any{"name": name, "namespace": namespace, "admin": admin}, &k)
	return &k, err
}

func (c *Client) ListAPIKeys(ctx context.Context) ([]APIKey, error) {
	var keys []APIKey
	_, err := c.do(ctx, http.MethodGet, "/v1/api-keys", nil, &keys)
	return keys, err
}

func (c *Client) RevokeAPIKey(ctx context.Context, id string) error {
	_, err := c.do(ctx, http.MethodDelete, "/v1/api-keys/"+url.PathEscape(id), nil, nil)
	return err
}

// poll calls check every 500ms until it reports done, fails, or ctx ends.
func poll[T any](ctx context.Context, check func() (T, bool, error)) (T, error) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		v, done, err := check()
		if err != nil || done {
			return v, err
		}
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case <-ticker.C:
		}
	}
}

// AgentRun is a durable agent's progress, conversation and calls.
type AgentRun struct {
	ID         string          `json:"id"`
	WorkflowID string          `json:"workflow_id"`
	Status     string          `json:"status"`
	Turn       int             `json:"turn"`
	Phase      string          `json:"phase"`
	ToolCalls  int             `json:"tool_calls"`
	Answer     string          `json:"answer"`
	Error      string          `json:"error"`
	Messages   json.RawMessage `json:"messages"`
	Tasks      []AgentCall     `json:"tasks"`
	LLMSpend   LLMSpend        `json:"llm_spend"`
}

// AgentCall is one model call (role llm), tool call (role tool) or listing of
// an MCP server's tools (role list, with the server as ToolCallID).
type AgentCall struct {
	TaskID     string `json:"task_id"`
	Turn       int    `json:"turn"`
	Role       string `json:"role"`
	ToolCallID string `json:"tool_call_id,omitempty"`
	Command    string `json:"command"`
	Status     string `json:"status"`
	Attempt    int    `json:"attempt"`
}

// GetAgentRun returns an agent run.
func (c *Client) GetAgentRun(ctx context.Context, id string) (*AgentRun, error) {
	var run AgentRun
	_, err := c.do(ctx, http.MethodGet, "/v1/agent-runs/"+url.PathEscape(id), nil, &run)
	return &run, err
}

// Explanation is the assistant's reading of a failed task.
type Explanation struct {
	TaskID       string    `json:"task_id"`
	Attempt      int       `json:"attempt"`
	Class        string    `json:"class"` // transient, permanent, needs_attention, unknown
	Confidence   float64   `json:"confidence"`
	Source       string    `json:"source"` // rules or model
	Cause        string    `json:"cause"`
	Fix          string    `json:"fix"`
	Model        string    `json:"model"`
	InputTokens  int64     `json:"input_tokens"`
	OutputTokens int64     `json:"output_tokens"`
	CostUSD      float64   `json:"cost_usd"`
	CreatedAt    time.Time `json:"created_at"`
}

// GetExplanation returns a task's stored explanation (404 if there is none).
func (c *Client) GetExplanation(ctx context.Context, taskID string) (*Explanation, error) {
	var e Explanation
	_, err := c.do(ctx, http.MethodGet, "/v1/tasks/"+url.PathEscape(taskID)+"/explanation", nil, &e)
	return &e, err
}

// ExplainTask asks the assistant to explain a failed task now. The namespace
// must have ai_assist on.
func (c *Client) ExplainTask(ctx context.Context, taskID string) (*Explanation, error) {
	var e Explanation
	_, err := c.do(ctx, http.MethodPost, "/v1/tasks/"+url.PathEscape(taskID)+"/explain", nil, &e)
	return &e, err
}

// WorkflowDraft is a workflow the assistant wrote. It is not saved.
type WorkflowDraft struct {
	YAML     string   `json:"yaml"`
	Valid    bool     `json:"valid"`
	Errors   string   `json:"errors"`
	Name     string   `json:"name"`
	Warnings []string `json:"warnings"`
	Plan     [][]struct {
		Name    string `json:"name"`
		Type    string `json:"type"`
		Summary string `json:"summary"`
	} `json:"plan"`
	Usage struct {
		InputTokens  int64   `json:"input_tokens"`
		OutputTokens int64   `json:"output_tokens"`
		CostUSD      float64 `json:"cost_usd"`
	} `json:"usage"`
}

// DraftWorkflow asks the assistant to write a workflow definition. Save it
// with ApplyDefinition once a person has read it.
func (c *Client) DraftWorkflow(ctx context.Context, description string) (*WorkflowDraft, error) {
	var d WorkflowDraft
	_, err := c.do(ctx, http.MethodPost, "/v1/ai/workflow", map[string]string{"description": description}, &d)
	return &d, err
}

// Answer is the assistant's reply to a question about the cluster.
type Answer struct {
	Answer  string   `json:"answer"`
	Lookups []string `json:"lookups"`
}

// Ask asks the assistant a question about the namespace.
func (c *Client) Ask(ctx context.Context, question string) (*Answer, error) {
	var a Answer
	_, err := c.do(ctx, http.MethodPost, "/v1/ai/ask", map[string]string{"question": question}, &a)
	return &a, err
}
