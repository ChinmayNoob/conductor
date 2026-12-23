// Package task defines the template a task is created from. The HTTP API,
// the coordinator and cron schedules all share it, so a task is validated the
// same way however it is submitted.
package task

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"

	"github.com/ChinmayNoob/conductor/pkg/db"
	"github.com/ChinmayNoob/conductor/pkg/workflow"
)

var (
	queueRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	envKeyRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// Template describes a task. For a shell task, Command is run with `sh -c`.
type Template struct {
	Type              string                  `json:"type,omitempty"` // shell (default), http, container, k8s, llm, mcp, sandbox
	Command           string                  `json:"command,omitempty"`
	HTTP              *workflow.HTTPSpec      `json:"http,omitempty"`
	Container         *workflow.ContainerSpec `json:"container,omitempty"`
	K8s               *workflow.K8sSpec       `json:"k8s,omitempty"`
	LLM               *workflow.LLMSpec       `json:"llm,omitempty"`
	MCP               *workflow.MCPSpec       `json:"mcp,omitempty"`
	Sandbox           *workflow.SandboxSpec   `json:"sandbox,omitempty"`
	Env               map[string]string       `json:"env,omitempty"`
	Labels            map[string]string       `json:"labels,omitempty"` // a worker must have all of these
	Queue             string                  `json:"queue,omitempty"`
	Priority          int                     `json:"priority,omitempty"`
	MaxRetries        *int                    `json:"max_retries,omitempty"`
	RetryDelaySeconds int                     `json:"retry_delay_seconds,omitempty"`
	TimeoutSeconds    int                     `json:"timeout_seconds,omitempty"`
}

func (t *Template) typ() string {
	if t.Type == "" {
		return workflow.TypeShell
	}
	return t.Type
}

// Validate returns every problem with the template.
func (t *Template) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	switch t.typ() {
	case workflow.TypeShell:
		if strings.TrimSpace(t.Command) == "" {
			add("command is required for shell tasks")
		}
	case workflow.TypeHTTP:
		if t.HTTP == nil || t.HTTP.URL == "" {
			add("http tasks need http.url")
		} else if m := strings.ToUpper(t.HTTP.Method); m != "" &&
			!slices.Contains([]string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"}, m) {
			add("unsupported HTTP method %q", t.HTTP.Method)
		}
	case workflow.TypeContainer:
		if t.Container == nil || t.Container.Image == "" {
			add("container tasks need container.image")
		} else if n := t.Container.Network; n != "" && n != "bridge" && n != "none" {
			add("container.network must be bridge or none")
		}
	case workflow.TypeK8s:
		if t.K8s == nil {
			add("k8s tasks need k8s.image")
		} else if err := workflow.ValidateK8s(t.K8s); err != nil {
			add("%v", err)
		}
		if t.Command != "" {
			add("k8s tasks take k8s.command and k8s.args, not command")
		}
	case workflow.TypeLLM:
		if t.LLM == nil || strings.TrimSpace(t.LLM.Prompt) == "" {
			add("llm tasks need llm.prompt")
		} else if err := workflow.ValidateLLM(t.LLM); err != nil {
			add("%v", err)
		}
		if t.Command != "" {
			add("llm tasks cannot have a command")
		}
	case workflow.TypeMCP:
		if t.MCP == nil {
			add("mcp tasks need mcp.tool and mcp.url or mcp.command")
		} else if err := workflow.ValidateMCP(t.MCP); err != nil {
			add("mcp: %v", err)
		}
		if t.Command != "" {
			add("mcp tasks cannot have a command")
		}
	case workflow.TypeSandbox:
		if t.Sandbox == nil {
			add("sandbox tasks need sandbox.code")
		} else if err := workflow.ValidateSandbox(t.Sandbox); err != nil {
			add("%v", err)
		}
		if t.Command != "" {
			add("sandbox tasks take sandbox.code, not command")
		}
	default:
		add("unknown type %q (want shell, http, container, k8s, llm, mcp or sandbox)", t.Type)
	}
	// Each type takes its own settings, and only those.
	var others []string
	for _, s := range []struct {
		typ string
		set bool
	}{
		{workflow.TypeHTTP, t.HTTP != nil}, {workflow.TypeContainer, t.Container != nil},
		{workflow.TypeK8s, t.K8s != nil}, {workflow.TypeLLM, t.LLM != nil},
		{workflow.TypeMCP, t.MCP != nil}, {workflow.TypeSandbox, t.Sandbox != nil},
	} {
		if s.set && s.typ != t.typ() {
			others = append(others, s.typ)
		}
	}
	if len(others) > 0 {
		add("%s tasks cannot have %s settings", t.typ(), strings.Join(others, " or "))
	}

	if t.Queue != "" && !queueRe.MatchString(t.Queue) {
		add("queue %q must be lowercase letters, digits, '-' or '_'", t.Queue)
	}
	if t.Priority < 0 || t.Priority > 10 {
		add("priority must be between 1 and 10")
	}
	if (t.MaxRetries != nil && *t.MaxRetries < 0) || t.RetryDelaySeconds < 0 || t.TimeoutSeconds < 0 {
		add("max_retries, retry_delay_seconds and timeout_seconds must not be negative")
	}
	if (t.MaxRetries != nil && *t.MaxRetries > math.MaxInt32) || t.RetryDelaySeconds > math.MaxInt32 || t.TimeoutSeconds > math.MaxInt32 {
		add("max_retries, retry_delay_seconds and timeout_seconds must be at most %d", math.MaxInt32)
	}
	for k := range t.Env {
		if !envKeyRe.MatchString(k) {
			add("env name %q is not a valid environment variable name", k)
		}
	}
	for k := range t.Labels {
		if k == "" {
			add("label names must not be empty")
		}
	}
	return errors.Join(errs...)
}

// NewTask turns a validated template into a task to insert. Unset fields get
// the defaults: priority 5, 3 retries 60s apart, a 5 minute timeout (for a
// sandbox, 2 minutes more than its program gets).
func (t *Template) NewTask(namespace string) (db.NewTask, error) {
	if err := t.Validate(); err != nil {
		return db.NewTask{}, err
	}
	n := db.DefaultTask(t.Command)
	n.Namespace = namespace
	n.Type = t.typ()
	n.Env = t.Env
	if t.Queue != "" {
		n.Queue = t.Queue
	}
	if t.Priority > 0 {
		n.Priority = t.Priority
	}
	if t.MaxRetries != nil {
		n.MaxRetries = *t.MaxRetries
	}
	if t.RetryDelaySeconds > 0 {
		n.RetryDelaySeconds = t.RetryDelaySeconds
	}
	if t.TimeoutSeconds > 0 {
		n.TimeoutSeconds = t.TimeoutSeconds
	}

	var spec any
	switch n.Type {
	case workflow.TypeHTTP:
		h := *t.HTTP
		h.Method = strings.ToUpper(h.Method)
		if h.Method == "" {
			h.Method = "GET"
		}
		spec = h
		n.Data = h.Method + " " + h.URL
	case workflow.TypeContainer:
		spec = t.Container
		n.Data = strings.TrimSpace(t.Container.Image + " " + strings.Join(t.Container.Command, " "))
	case workflow.TypeK8s:
		spec = t.K8s
		n.Data = workflow.K8sSummary(t.K8s)
	case workflow.TypeLLM:
		spec = t.LLM
		n.Data = workflow.LLMSummary(t.LLM)
	case workflow.TypeMCP:
		spec = t.MCP
		n.Data = workflow.MCPSummary(t.MCP)
		t.Labels = workflow.MCPLabels(&t.MCP.MCPServer, t.Labels)
	case workflow.TypeSandbox:
		spec = t.Sandbox
		n.Data = workflow.SandboxSummary(t.Sandbox)
		if t.TimeoutSeconds == 0 {
			n.TimeoutSeconds = int(t.Sandbox.TaskTimeout().Seconds())
		}
	}
	if spec != nil {
		b, err := json.Marshal(spec)
		if err != nil {
			return db.NewTask{}, err
		}
		n.Spec = b
	}
	n.Requirements = Requirements(n.Type, t.Labels)
	return n, nil
}

// Requirements returns the labels a worker needs to run a task: the task's
// own labels plus the one advertising support for its type.
func Requirements(taskType string, labels map[string]string) db.StringMap {
	req := maps.Clone(labels)
	if req == nil {
		req = make(map[string]string)
	}
	req["type."+taskType] = "true"
	return req
}
