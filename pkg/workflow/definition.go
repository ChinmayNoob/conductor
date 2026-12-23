// Package workflow defines Conductor's workflow format: a DAG of steps written
// in YAML (or JSON), each with an optional compensating action, and the pure
// logic that decides what a workflow run should do next.
//
//	name: order
//	inputs:
//	  order_id: {required: true}
//	steps:
//	  - name: charge
//	    run: ./charge.sh "$INPUT_ORDER_ID"
//	    compensate: ./refund.sh "$OUTPUT_CHARGE_ID"
//	  - name: ship
//	    depends_on: [charge]
//	    run: ./ship.sh
//
// Values never get spliced into shell commands: inputs and step outputs reach
// commands as environment variables, so there is no injection to defend
// against.
package workflow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/ChinmayNoob/conductor/pkg/llm"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

const (
	TypeShell     = "shell"
	TypeHTTP      = "http"
	TypeContainer = "container"
	TypeK8s       = "k8s" // a Kubernetes pod
	TypeLLM       = "llm"
	TypeMCP       = "mcp" // a tool of an MCP server
	// Waiting steps run no task: they wait for a person or a signal.
	TypeApproval = "approval"
	TypeSignal   = "signal"
	// An agent step runs a model with tools in a loop, each call a task.
	TypeAgent = "agent"
)

var (
	nameRe   = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	envKeyRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

type Definition struct {
	Name        string `yaml:"name" json:"name"`
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
	// Tool offers the workflow to AI tools as a tool of its own, over MCP.
	Tool     bool             `yaml:"tool,omitempty" json:"tool,omitempty"`
	Inputs   map[string]Input `yaml:"inputs,omitempty" json:"inputs,omitempty"`
	Defaults Options          `yaml:"defaults,omitempty" json:"defaults,omitempty"`
	Budget   *Budget          `yaml:"budget,omitempty" json:"budget,omitempty"`
	Steps    []Step           `yaml:"steps,omitempty" json:"steps,omitempty"`
	// Code is set instead of Steps for a workflow that is a function in
	// somebody's program (see code.go).
	Code *CodeSpec `yaml:"code,omitempty" json:"code,omitempty"`
}

// Input declares a workflow input. When a definition declares inputs, runs
// may only pass those; without declarations any input is accepted.
type Input struct {
	Required    bool    `yaml:"required,omitempty" json:"required,omitempty"`
	Default     *string `yaml:"default,omitempty" json:"default,omitempty"`
	Description string  `yaml:"description,omitempty" json:"description,omitempty"`
}

// Options control how a step's task is scheduled.
type Options struct {
	Retries    *int              `yaml:"retries,omitempty" json:"retries,omitempty"`
	RetryDelay Duration          `yaml:"retry_delay,omitempty" json:"retry_delay,omitempty"`
	Timeout    Duration          `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	Priority   int               `yaml:"priority,omitempty" json:"priority,omitempty"`
	Queue      string            `yaml:"queue,omitempty" json:"queue,omitempty"`
	Labels     map[string]string `yaml:"labels,omitempty" json:"labels,omitempty"`
}

// Action is what a step (or its compensation) runs.
type Action struct {
	Type      string            `yaml:"type,omitempty" json:"type,omitempty"`
	Run       string            `yaml:"run,omitempty" json:"run,omitempty"`
	HTTP      *HTTPSpec         `yaml:"http,omitempty" json:"http,omitempty"`
	Container *ContainerSpec    `yaml:"container,omitempty" json:"container,omitempty"`
	K8s       *K8sSpec          `yaml:"k8s,omitempty" json:"k8s,omitempty"`
	LLM       *LLMSpec          `yaml:"llm,omitempty" json:"llm,omitempty"`
	MCP       *MCPSpec          `yaml:"mcp,omitempty" json:"mcp,omitempty"`
	Sandbox   *SandboxSpec      `yaml:"sandbox,omitempty" json:"sandbox,omitempty"`
	Approval  *ApprovalSpec     `yaml:"approval,omitempty" json:"approval,omitempty"`
	Signal    *SignalSpec       `yaml:"signal,omitempty" json:"signal,omitempty"`
	Agent     *AgentSpec        `yaml:"agent,omitempty" json:"agent,omitempty"`
	Env       map[string]string `yaml:"env,omitempty" json:"env,omitempty"`
}

// ApprovalSpec pauses the run until a person approves (the step completes)
// or rejects (it fails, and completed steps are compensated). Message may
// use ${{ }} expressions. With a timeout, OnTimeout decides: reject
// (default) or approve.
// An approved step's outputs are comment and decided_by (the API key's
// name, or "timeout").
type ApprovalSpec struct {
	Message   string   `yaml:"message,omitempty" json:"message,omitempty"`
	Timeout   Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	OnTimeout string   `yaml:"on_timeout,omitempty" json:"on_timeout,omitempty"`
}

// SignalSpec pauses the run until a signal of this name is sent to it; the
// signal's JSON fields become the step's outputs. A signal sent before the
// step starts is kept for it. With a timeout the step fails.
type SignalSpec struct {
	Name    string   `yaml:"name" json:"name"`
	Timeout Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"`
}

// LLMSpec asks a language model for a completion. Prompt and System may use
// ${{ }} expressions (a prompt is not code). With a Schema the model must
// answer with a JSON object matching it, and its top-level fields become
// the step's outputs.
type LLMSpec struct {
	Model       string         `yaml:"model,omitempty" json:"model,omitempty"` // default CONDUCTOR_LLM_MODEL
	System      string         `yaml:"system,omitempty" json:"system,omitempty"`
	Prompt      string         `yaml:"prompt" json:"prompt"`
	Schema      map[string]any `yaml:"schema,omitempty" json:"schema,omitempty"`
	MaxTokens   int            `yaml:"max_tokens,omitempty" json:"max_tokens,omitempty"`
	Temperature *float64       `yaml:"temperature,omitempty" json:"temperature,omitempty"`

	// Set by the agent engine, not by definitions: the whole conversation
	// (instead of System and Prompt) and the tools the model may call.
	Messages []llm.Message `yaml:"-" json:"messages,omitempty"`
	Tools    []llm.Tool    `yaml:"-" json:"tools,omitempty"`
}

// AgentSpec is a model that calls tools in a loop until it answers. Every
// model call and every tool call is its own task, so a crash resumes from
// the last finished call instead of starting over. The answer is the step's
// "answer" output; with run_code, "files" stands for the files its programs
// left, for the files_from of a later sandbox.
type AgentSpec struct {
	Model  string      `yaml:"model,omitempty" json:"model,omitempty"`
	System string      `yaml:"system,omitempty" json:"system,omitempty"`
	Prompt string      `yaml:"prompt" json:"prompt"`
	Tools  []AgentTool `yaml:"tools,omitempty" json:"tools,omitempty"`
	MCP    []AgentMCP  `yaml:"mcp,omitempty" json:"mcp,omitempty"` // servers whose tools it may also call
	// RunCode gives the model the tool run_code: it writes a program, which
	// runs in a sandbox with these settings, and sees what it printed. The
	// files a program leaves are there for the next one.
	RunCode     *SandboxSpec `yaml:"run_code,omitempty" json:"run_code,omitempty"`
	MaxTokens   int          `yaml:"max_tokens,omitempty" json:"max_tokens,omitempty"` // per model call
	Temperature *float64     `yaml:"temperature,omitempty" json:"temperature,omitempty"`
	// Limits on the whole run.
	MaxTurns     int      `yaml:"max_turns,omitempty" json:"max_turns,omitempty"`           // model calls (default 10)
	MaxToolCalls int      `yaml:"max_tool_calls,omitempty" json:"max_tool_calls,omitempty"` // default 50
	MaxDuration  Duration `yaml:"max_duration,omitempty" json:"max_duration,omitempty"`     // default 15m
	Budget       *Budget  `yaml:"budget,omitempty" json:"budget,omitempty"`
}

// AgentTool is a tool the model may call: a shell command. The model's
// arguments arrive as environment variables, never in the command line:
// $TOOL_ARGS holds them as JSON, and each top-level argument is also
// $ARG_<NAME>. The command's output is what the model sees.
type AgentTool struct {
	Name        string         `yaml:"name" json:"name"`
	Description string         `yaml:"description,omitempty" json:"description,omitempty"`
	Parameters  map[string]any `yaml:"parameters,omitempty" json:"parameters,omitempty"` // a JSON Schema object
	Run         string         `yaml:"run" json:"run"`
	Timeout     Duration       `yaml:"timeout,omitempty" json:"timeout,omitempty"` // default 2m
}

// Agent defaults.
const (
	DefaultAgentTurns     = 10
	DefaultAgentToolCalls = 50
	DefaultAgentDuration  = 15 * time.Minute
	DefaultToolTimeout    = 2 * time.Minute
)

// Budget caps what a workflow run may spend on language models. Once a run
// goes over, it fails and compensates like any failed run.
type Budget struct {
	MaxTokens  int64   `yaml:"max_tokens,omitempty" json:"max_tokens,omitempty"`
	MaxCostUSD float64 `yaml:"max_cost_usd,omitempty" json:"max_cost_usd,omitempty"`
}

// Exceeded describes how spend breaks the budget, or returns "".
func (b *Budget) Exceeded(tokens int64, costUSD float64) string {
	switch {
	case b == nil:
		return ""
	case b.MaxTokens > 0 && tokens > b.MaxTokens:
		return fmt.Sprintf("budget exceeded: used %d model tokens of %d", tokens, b.MaxTokens)
	case b.MaxCostUSD > 0 && costUSD > b.MaxCostUSD:
		return fmt.Sprintf("budget exceeded: spent $%.4f of $%.4f on models", costUSD, b.MaxCostUSD)
	}
	return ""
}

type HTTPSpec struct {
	Method       string            `yaml:"method,omitempty" json:"method,omitempty"`
	URL          string            `yaml:"url" json:"url"`
	Headers      map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
	Body         string            `yaml:"body,omitempty" json:"body,omitempty"`
	ExpectStatus []int             `yaml:"expect_status,omitempty" json:"expect_status,omitempty"`
}

type ContainerSpec struct {
	Image   string   `yaml:"image" json:"image"`
	Command []string `yaml:"command,omitempty" json:"command,omitempty"`
	Memory  string   `yaml:"memory,omitempty" json:"memory,omitempty"` // e.g. "256m"
	CPUs    float64  `yaml:"cpus,omitempty" json:"cpus,omitempty"`
	Network string   `yaml:"network,omitempty" json:"network,omitempty"` // "bridge" (default) or "none"
}

// K8sSpec runs the step as its own Kubernetes pod, on workers with
// Kubernetes tasks enabled. Command and args may use ${{ }} expressions
// (no shell runs them unless the command is one). Outputs work as for shell
// steps: write key=value lines to $CONDUCTOR_OUTPUT (up to 4 KB).
type K8sSpec struct {
	Image   string   `yaml:"image" json:"image"`
	Command []string `yaml:"command,omitempty" json:"command,omitempty"` // replaces the image's entrypoint
	Args    []string `yaml:"args,omitempty" json:"args,omitempty"`
	// CPU and memory are both the request and the limit, e.g. "500m", "256Mi".
	CPU    string `yaml:"cpu,omitempty" json:"cpu,omitempty"`
	Memory string `yaml:"memory,omitempty" json:"memory,omitempty"`
	// ServiceAccount must be one the workers allow; by default the pod
	// gets no service account token.
	ServiceAccount string            `yaml:"service_account,omitempty" json:"service_account,omitempty"`
	NodeSelector   map[string]string `yaml:"node_selector,omitempty" json:"node_selector,omitempty"`
	// RunAsUser overrides the default non-root user (65534).
	RunAsUser *int64 `yaml:"run_as_user,omitempty" json:"run_as_user,omitempty"`
}

var (
	quantityRe = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?(m|k|M|G|T|P|E|Ki|Mi|Gi|Ti|Pi|Ei)?$`)
	dnsNameRe  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
)

// ValidateK8s checks a k8s spec's fields; the cluster checks the rest.
func ValidateK8s(k *K8sSpec) error {
	var errs []error
	if strings.TrimSpace(k.Image) == "" {
		errs = append(errs, errors.New("k8s.image is required"))
	}
	if k.CPU != "" && !quantityRe.MatchString(k.CPU) {
		errs = append(errs, fmt.Errorf("k8s.cpu %q is not a Kubernetes quantity (e.g. 500m or 2)", k.CPU))
	}
	if k.Memory != "" && !quantityRe.MatchString(k.Memory) {
		errs = append(errs, fmt.Errorf("k8s.memory %q is not a Kubernetes quantity (e.g. 256Mi or 1Gi)", k.Memory))
	}
	if sa := k.ServiceAccount; sa != "" && (len(sa) > 253 || !dnsNameRe.MatchString(sa)) {
		errs = append(errs, fmt.Errorf("k8s.service_account %q is not a valid name", sa))
	}
	for key := range k.NodeSelector {
		if key == "" {
			errs = append(errs, errors.New("k8s.node_selector keys must not be empty"))
		}
	}
	if k.RunAsUser != nil && *k.RunAsUser < 0 {
		errs = append(errs, errors.New("k8s.run_as_user must not be negative"))
	}
	return errors.Join(errs...)
}

type Step struct {
	Name      string   `yaml:"name" json:"name"`
	DependsOn []string `yaml:"depends_on,omitempty" json:"depends_on,omitempty"`
	// ForEach runs the step once per item of a list: a YAML list, or an
	// expression that gives a JSON one. At most MaxParallel items (default
	// 20) run at once, and the step fails once more than MaxFailures (default
	// 0) have failed. See foreach.go.
	ForEach     any `yaml:"for_each,omitempty" json:"for_each,omitempty"`
	MaxParallel int `yaml:"max_parallel,omitempty" json:"max_parallel,omitempty"`
	MaxFailures int `yaml:"max_failures,omitempty" json:"max_failures,omitempty"`
	Action      `yaml:",inline"`
	Compensate  *Compensation `yaml:"compensate,omitempty" json:"compensate,omitempty"`
	Options     `yaml:",inline"`
}

// Compensation undoes a step. In YAML it may be a plain string, shorthand for
// a shell command.
type Compensation struct {
	Action
}

func (c *Compensation) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		c.Run = n.Value
		return nil
	}
	return n.Decode(&c.Action)
}

func (c *Compensation) UnmarshalJSON(b []byte) error {
	var s string
	if json.Unmarshal(b, &s) == nil {
		c.Run = s
		return nil
	}
	return json.Unmarshal(b, &c.Action)
}

// Duration accepts Go duration strings ("90s", "5m") or whole seconds.
type Duration time.Duration

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	return d.set(v)
}

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	var v any
	if err := n.Decode(&v); err != nil {
		return err
	}
	return d.set(v)
}

func (d Duration) MarshalYAML() (any, error) { return time.Duration(d).String(), nil }

func (d *Duration) set(v any) error {
	switch v := v.(type) {
	case string:
		p, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid duration %q", v)
		}
		*d = Duration(p)
	case int:
		*d = Duration(time.Duration(v) * time.Second)
	case float64:
		*d = Duration(time.Duration(v * float64(time.Second)))
	default:
		return fmt.Errorf("invalid duration %v", v)
	}
	return nil
}

// Parse decodes and validates a definition from YAML or JSON (JSON is YAML).
// Unknown fields are rejected so typos don't silently do nothing.
func Parse(data []byte) (*Definition, error) {
	if json.Valid(data) {
		data = jsonToYAML(data)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var d Definition
	if err := dec.Decode(&d); err != nil {
		return nil, fmt.Errorf("invalid workflow definition: %w", err)
	}
	if err := d.Validate(); err != nil {
		return nil, err
	}
	return &d, nil
}

// jsonToYAML rewrites the few things valid in JSON that YAML refuses or reads
// differently: characters escaped as two halves (\ud83d\ude00), which many
// JSON encoders write for emoji, escaped slashes, and unescaped control
// characters above U+007E, of which it takes U+0085 for a line break.
func jsonToYAML(data []byte) []byte {
	out := make([]byte, 0, len(data))
	for i := 0; i < len(data); {
		if data[i] == '\\' { // valid JSON: something follows
			if r := utf16.DecodeRune(escaped(data[i:]), escaped(data[min(i+6, len(data)):])); r != utf8.RuneError {
				out = utf8.AppendRune(out, r)
				i += 12
				continue
			}
			if data[i+1] == '/' {
				out = append(out, '/')
			} else {
				out = append(out, data[i], data[i+1])
			}
			i += 2
			continue
		}
		r, n := utf8.DecodeRune(data[i:])
		if r >= 0x7f && r <= 0x9f || r == 0xfeff || r == 0xfffe || r == 0xffff {
			out = fmt.Appendf(out, "\\u%04x", r)
		} else {
			out = append(out, data[i:i+n]...)
		}
		i += n
	}
	return out
}

// escaped returns the UTF-16 unit that b starts with as \uXXXX, or 0.
func escaped(b []byte) rune {
	if len(b) < 6 || b[0] != '\\' || b[1] != 'u' {
		return 0
	}
	u, err := strconv.ParseUint(string(b[2:6]), 16, 16)
	if err != nil {
		return 0
	}
	return rune(u)
}

// FromJSON decodes a stored definition snapshot.
func FromJSON(data []byte) (*Definition, error) {
	var d Definition
	if err := json.Unmarshal(data, &d); err != nil {
		return nil, err
	}
	return &d, nil
}

func (d *Definition) step(name string) *Step {
	for i := range d.Steps {
		if d.Steps[i].Name == name {
			return &d.Steps[i]
		}
	}
	return nil
}

// Dependents returns the steps that depend directly on name.
func (d *Definition) Dependents(name string) []string {
	var out []string
	for _, s := range d.Steps {
		if slices.Contains(s.DependsOn, name) {
			out = append(out, s.Name)
		}
	}
	return out
}

// ancestors returns every step that name depends on, directly or not.
func (d *Definition) ancestors(name string) map[string]bool {
	seen := make(map[string]bool)
	var walk func(string)
	walk = func(n string) {
		s := d.step(n)
		if s == nil {
			return
		}
		for _, dep := range s.DependsOn {
			if !seen[dep] {
				seen[dep] = true
				walk(dep)
			}
		}
	}
	walk(name)
	return seen
}

// Validate checks the definition and returns every problem found.
func (d *Definition) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if !nameRe.MatchString(d.Name) {
		add("name %q must be lowercase letters, digits, '-' or '_' (max 63)", d.Name)
	}
	if d.Tool && strings.TrimSpace(d.Description) == "" {
		add("a workflow with 'tool: true' needs a description: it tells the model when to use it")
	}
	for name := range d.Inputs {
		if !envKeyRe.MatchString(name) {
			add("input %q must be a valid identifier (letters, digits, '_')", name)
		}
	}
	if d.Code != nil {
		if err := d.validateCode(); err != nil {
			errs = append(errs, err)
		}
	} else if len(d.Steps) == 0 {
		add("a workflow needs at least one step")
	}
	if err := d.Defaults.validate("defaults"); err != nil {
		errs = append(errs, err)
	}

	seen := make(map[string]bool)
	for _, s := range d.Steps {
		if !nameRe.MatchString(s.Name) {
			add("step name %q must be lowercase letters, digits, '-' or '_' (max 63)", s.Name)
		}
		if seen[s.Name] {
			add("duplicate step name %q", s.Name)
		}
		seen[s.Name] = true
	}
	for _, s := range d.Steps {
		where := fmt.Sprintf("step %q", s.Name)
		for _, dep := range s.DependsOn {
			switch {
			case dep == s.Name:
				add("%s depends on itself", where)
			case !seen[dep]:
				add("%s depends on unknown step %q", where, dep)
			}
		}
		if len(slices.Compact(slices.Sorted(slices.Values(s.DependsOn)))) != len(s.DependsOn) {
			add("%s lists a dependency twice", where)
		}
	}
	if cycle := d.findCycle(); cycle != nil {
		add("steps form a cycle: %s", strings.Join(cycle, " -> "))
	}
	if len(errs) > 0 {
		// Expression checks need a valid graph.
		return joinErrors(errs)
	}

	for _, s := range d.Steps {
		where := fmt.Sprintf("step %q", s.Name)
		visible := scope{steps: d.ancestors(s.Name)}
		if err := d.validateForEach(s, visible.steps); err != nil {
			errs = append(errs, err)
		}
		visible.item = s.ForEach != nil
		if err := d.validateAction(s.Action, where, visible); err != nil {
			errs = append(errs, err)
		}
		if s.Compensate != nil {
			// A compensation runs after its own step, so it may use its outputs.
			visible.steps[s.Name] = true
			if err := d.validateAction(s.Compensate.Action, where+" compensation", visible); err != nil {
				errs = append(errs, err)
			}
		}
		if err := s.Options.validate(where); err != nil {
			errs = append(errs, err)
		}
	}
	return joinErrors(errs)
}

func (d *Definition) validateAction(a Action, where string, visible scope) error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(where+": "+format, args...)) }
	checkExpr := func(field, s string) {
		for _, ref := range findRefs(s) {
			if err := d.checkRef(ref, visible); err != nil {
				add("%s: %v", field, err)
			}
		}
	}

	switch a.Kind() {
	case TypeShell:
		if strings.TrimSpace(a.Run) == "" {
			add("'run' is required for shell steps")
		}
		if strings.Contains(a.Run, "${{") {
			add("'run' cannot contain ${{ }} expressions; set them in 'env' and use $VARIABLE instead, " +
				"so values can never be interpreted as shell code")
		}
	case TypeHTTP:
		if a.HTTP == nil || a.HTTP.URL == "" {
			add("http steps need 'http.url'")
			break
		}
		if m := a.HTTP.Method; m != "" && !slices.Contains([]string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"}, strings.ToUpper(m)) {
			add("unsupported HTTP method %q", m)
		}
		checkExpr("http.url", a.HTTP.URL)
		checkExpr("http.body", a.HTTP.Body)
		for k, v := range a.HTTP.Headers {
			checkExpr("http.headers."+k, v)
		}
	case TypeContainer:
		if a.Container == nil || a.Container.Image == "" {
			add("container steps need 'container.image'")
			break
		}
		if n := a.Container.Network; n != "" && n != "bridge" && n != "none" {
			add("container.network must be 'bridge' or 'none'")
		}
		for i, arg := range a.Container.Command {
			checkExpr(fmt.Sprintf("container.command[%d]", i), arg)
		}
	case TypeK8s:
		if a.K8s == nil {
			add("k8s steps need 'k8s.image'")
			break
		}
		if err := ValidateK8s(a.K8s); err != nil {
			add("%v", err)
		}
		for i, arg := range a.K8s.Command {
			checkExpr(fmt.Sprintf("k8s.command[%d]", i), arg)
		}
		for i, arg := range a.K8s.Args {
			checkExpr(fmt.Sprintf("k8s.args[%d]", i), arg)
		}
	case TypeLLM:
		if a.LLM == nil || strings.TrimSpace(a.LLM.Prompt) == "" {
			add("llm steps need 'llm.prompt'")
			break
		}
		if err := ValidateLLM(a.LLM); err != nil {
			add("%v", err)
		}
		checkExpr("llm.prompt", a.LLM.Prompt)
		checkExpr("llm.system", a.LLM.System)
	case TypeMCP:
		if a.MCP == nil {
			add("mcp steps need 'mcp.tool' and 'mcp.url' or 'mcp.command'")
			break
		}
		if err := ValidateMCP(a.MCP); err != nil {
			add("mcp: %v", err)
		}
		eachString("mcp.arguments", a.MCP.Arguments, checkExpr)
	case TypeSandbox:
		if a.Sandbox == nil {
			add("sandbox steps need 'sandbox.code'")
			break
		}
		if err := validateSandboxStep(a.Sandbox); err != nil {
			add("%v", err)
		}
		checkExpr("sandbox.code", a.Sandbox.Code)
		checkExpr("sandbox.files_from", a.Sandbox.FilesFrom)
		for path, content := range a.Sandbox.Files {
			checkExpr("sandbox.files."+path, content)
		}
	case TypeApproval:
		if a.Approval != nil {
			if o := a.Approval.OnTimeout; o != "" && o != "approve" && o != "reject" {
				add("approval.on_timeout must be approve or reject")
			}
			if a.Approval.Timeout < 0 {
				add("approval.timeout must not be negative")
			}
			checkExpr("approval.message", a.Approval.Message)
		}
	case TypeSignal:
		if a.Signal == nil || !signalNameRe.MatchString(a.Signal.Name) {
			add("signal steps need 'signal.name' (letters, digits, '-' or '_')")
			break
		}
		if a.Signal.Timeout < 0 {
			add("signal.timeout must not be negative")
		}
	case TypeAgent:
		if a.Agent == nil || strings.TrimSpace(a.Agent.Prompt) == "" {
			add("agent steps need 'agent.prompt'")
			break
		}
		if err := validateAgent(a.Agent); err != nil {
			add("%v", err)
		}
		checkExpr("agent.prompt", a.Agent.Prompt)
		checkExpr("agent.system", a.Agent.System)
		if a.Agent.RunCode != nil {
			for path, content := range a.Agent.RunCode.Files {
				checkExpr("agent.run_code.files."+path, content)
			}
			checkExpr("agent.run_code.files_from", a.Agent.RunCode.FilesFrom)
		}
	default:
		add("unknown type %q (want shell, http, container, k8s, llm, mcp, sandbox, approval, signal or agent)", a.Type)
	}
	// Each type has its own settings, and only those.
	if own, ok := typeSettings[a.Kind()]; ok {
		var others []string
		for _, key := range a.settings() {
			if key != own {
				others = append(others, "'"+key+"'")
			}
		}
		if len(others) > 0 {
			add("%s steps cannot have %s", a.Kind(), strings.Join(others, ", "))
		}
	}

	for k, v := range a.Env {
		if !envKeyRe.MatchString(k) {
			add("env name %q is not a valid environment variable name", k)
		}
		checkExpr("env."+k, v)
	}
	return joinErrors(errs)
}

// typeSettings names the key holding each type's settings.
var typeSettings = map[string]string{
	TypeShell: "run", TypeHTTP: "http", TypeContainer: "container", TypeK8s: "k8s", TypeLLM: "llm", TypeMCP: "mcp",
	TypeSandbox:  "sandbox",
	TypeApproval: "approval", TypeSignal: "signal", TypeAgent: "agent",
}

// settings lists the type-specific keys an action sets.
func (a Action) settings() []string {
	var keys []string
	for _, s := range []struct {
		key string
		set bool
	}{
		{"agent", a.Agent != nil}, {"approval", a.Approval != nil}, {"container", a.Container != nil},
		{"http", a.HTTP != nil}, {"k8s", a.K8s != nil}, {"llm", a.LLM != nil}, {"mcp", a.MCP != nil}, {"run", a.Run != ""},
		{"sandbox", a.Sandbox != nil}, {"signal", a.Signal != nil},
	} {
		if s.set {
			keys = append(keys, s.key)
		}
	}
	return keys
}

// Kind is the action's type. It needn't be written when the settings say it:
// a step with only llm settings is an llm step.
func (a Action) Kind() string {
	if a.Type != "" {
		return a.Type
	}
	if set := a.settings(); len(set) == 1 {
		for typ, key := range typeSettings {
			if key == set[0] {
				return typ
			}
		}
	}
	return TypeShell
}

func (o Options) validate(where string) error {
	var errs []error
	if o.Retries != nil && *o.Retries < 0 {
		errs = append(errs, fmt.Errorf("%s: retries must not be negative", where))
	}
	if o.RetryDelay < 0 || o.Timeout < 0 {
		errs = append(errs, fmt.Errorf("%s: durations must not be negative", where))
	}
	if o.Priority < 0 || o.Priority > 10 {
		errs = append(errs, fmt.Errorf("%s: priority must be between 1 and 10", where))
	}
	if o.Queue != "" && !nameRe.MatchString(o.Queue) {
		errs = append(errs, fmt.Errorf("%s: queue %q must be lowercase letters, digits, '-' or '_'", where, o.Queue))
	}
	for k := range o.Labels {
		if k == "" {
			errs = append(errs, fmt.Errorf("%s: label names must not be empty", where))
		}
	}
	return errors.Join(errs...)
}

// findCycle returns a dependency cycle, or nil if the graph is acyclic.
func (d *Definition) findCycle() []string {
	const (
		unvisited = iota
		inProgress
		done
	)
	state := make(map[string]int)
	var stack []string
	var visit func(string) []string
	visit = func(n string) []string {
		state[n] = inProgress
		stack = append(stack, n)
		if s := d.step(n); s != nil {
			for _, dep := range s.DependsOn {
				switch state[dep] {
				case inProgress:
					i := slices.Index(stack, dep)
					return append(slices.Clone(stack[i:]), dep)
				case unvisited:
					if c := visit(dep); c != nil {
						return c
					}
				}
			}
		}
		stack = stack[:len(stack)-1]
		state[n] = done
		return nil
	}
	for _, s := range d.Steps {
		if state[s.Name] == unvisited {
			if c := visit(s.Name); c != nil {
				return c
			}
		}
	}
	return nil
}

// joinErrors joins errors one per line.
func joinErrors(errs []error) error {
	if len(errs) == 0 {
		return nil
	}
	msgs := make([]string, len(errs))
	for i, e := range errs {
		msgs[i] = e.Error()
	}
	return fmt.Errorf("invalid workflow definition:\n  - %s", strings.Join(msgs, "\n  - "))
}

// MarshalYAML writes a compensation as its action's fields, not nested.
func (c Compensation) MarshalYAML() (any, error) { return c.Action, nil }

// ValidateLLM checks an llm spec's settings (not its expressions).
func ValidateLLM(l *LLMSpec) error {
	var errs []error
	if l.Schema != nil {
		if t, _ := l.Schema["type"].(string); t != "object" {
			errs = append(errs, fmt.Errorf("llm.schema must be a JSON Schema with type: object"))
		}
	}
	if l.MaxTokens < 0 {
		errs = append(errs, fmt.Errorf("llm.max_tokens must not be negative"))
	}
	if l.Temperature != nil && (*l.Temperature < 0 || *l.Temperature > 2) {
		errs = append(errs, fmt.Errorf("llm.temperature must be between 0 and 2"))
	}
	return joinErrors(errs)
}

var signalNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$`)

// IsWait reports whether a step type waits instead of running a task.
func IsWait(stepType string) bool { return stepType == TypeApproval || stepType == TypeSignal }

var toolNameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func validateAgent(a *AgentSpec) error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	seen := map[string]bool{}
	for i, t := range a.Tools {
		where := fmt.Sprintf("agent.tools[%d]", i)
		switch {
		case !toolNameRe.MatchString(t.Name):
			add("%s: name must be 1-64 letters, digits, '_' or '-'", where)
		case seen[t.Name]:
			add("%s: duplicate tool %q", where, t.Name)
		}
		seen[t.Name] = true
		if strings.TrimSpace(t.Run) == "" {
			add("%s: 'run' is required", where)
		}
		if strings.Contains(t.Run, "${{") {
			add("%s: 'run' cannot contain ${{ }} expressions; the model's arguments arrive as $ARG_<NAME> and $TOOL_ARGS", where)
		}
		if t.Parameters != nil {
			if typ, _ := t.Parameters["type"].(string); typ != "object" {
				add("%s: parameters must be a JSON Schema with type: object", where)
			}
		}
	}
	if a.RunCode != nil {
		if seen[RunCodeTool] {
			add("agent.run_code: a tool is already named %q", RunCodeTool)
		}
		if err := validateRunCode(a.RunCode); err != nil {
			add("agent.run_code: %v", err)
		}
	}
	if err := validateAgentMCP(a.MCP); err != nil {
		errs = append(errs, err)
	}
	if a.MaxTurns < 0 || a.MaxTurns > 100 {
		add("agent.max_turns must be between 1 and 100")
	}
	if a.MaxToolCalls < 0 || a.MaxDuration < 0 || a.MaxTokens < 0 {
		add("agent limits must not be negative")
	}
	if a.Temperature != nil && (*a.Temperature < 0 || *a.Temperature > 2) {
		add("agent.temperature must be between 0 and 2")
	}
	return joinErrors(errs)
}
