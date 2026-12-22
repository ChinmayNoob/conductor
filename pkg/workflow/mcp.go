package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// MCPServer is a Model Context Protocol server, reached by URL or started
// as a command for each call. Header values may name environment variables
// ($NAME or ${NAME}): workers fill them in from the variables they pass to
// tasks (CONDUCTOR_WORKER_PASS_ENV), so a definition never holds a secret. Neither
// setting takes ${{ }} expressions, so a run's inputs can't point a secret at
// another server or be read as shell code.
type MCPServer struct {
	URL     string            `yaml:"url,omitempty" json:"url,omitempty"`
	Headers map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
	Command string            `yaml:"command,omitempty" json:"command,omitempty"` // a server speaking over stdin and stdout
}

// MCPSpec calls one tool of an MCP server. Arguments may use ${{ }}
// expressions in any string. The tool's text is the task's output; its
// structured result's fields become the step's outputs, next to "text".
type MCPSpec struct {
	MCPServer `yaml:",inline"`
	Tool      string         `yaml:"tool,omitempty" json:"tool,omitempty"`
	Arguments map[string]any `yaml:"arguments,omitempty" json:"arguments,omitempty"`

	// Set by the engine, not by definitions.
	Coerce   bool     `yaml:"-" json:"coerce,omitempty"`    // arguments came from expressions: give them the types the tool declares
	List     bool     `yaml:"-" json:"list,omitempty"`      // list the server's tools instead of calling one
	Only     []string `yaml:"-" json:"only,omitempty"`      // with List: the tools to report
	ForAgent bool     `yaml:"-" json:"for_agent,omitempty"` // a tool's own error goes to the model instead of being retried
}

// AgentMCP gives an agent the tools of an MCP server. The server is asked
// for its tools once, before the first model call, and each becomes a tool
// named <name>__<tool>.
type AgentMCP struct {
	Name      string `yaml:"name" json:"name"`
	MCPServer `yaml:",inline"`
	Tools     []string `yaml:"tools,omitempty" json:"tools,omitempty"`     // only these (default: all of them)
	Timeout   Duration `yaml:"timeout,omitempty" json:"timeout,omitempty"` // per call (default 2m)
}

// MCPTool is a tool found on a server, as its listing reports it.
type MCPTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

var mcpNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$`)

func (s *MCPServer) validate() error {
	var errs []error
	switch {
	case (s.URL == "") == (strings.TrimSpace(s.Command) == ""):
		errs = append(errs, errors.New("set either url or command"))
	case s.URL != "":
		if u, err := url.Parse(s.URL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("url %q is not an http(s) URL", s.URL))
		}
	case len(s.Headers) > 0:
		errs = append(errs, errors.New("headers need a url; a command reads its environment"))
	}
	fixed := []string{s.URL, s.Command}
	for _, v := range s.Headers {
		fixed = append(fixed, v)
	}
	for _, v := range fixed {
		if strings.Contains(v, "${{") {
			errs = append(errs, errors.New("url, headers and command cannot contain ${{ }} expressions; "+
				"headers can use $NAME, an environment variable the workers pass to tasks"))
			break
		}
	}
	return errors.Join(errs...)
}

// ValidateMCP checks an mcp spec's settings (not its expressions).
func ValidateMCP(m *MCPSpec) error {
	errs := []error{m.validate()}
	if strings.TrimSpace(m.Tool) == "" {
		errs = append(errs, errors.New("tool is required"))
	}
	return errors.Join(errs...)
}

// MCPSummary is a one-line description of an mcp task, for lists.
func MCPSummary(m *MCPSpec) string {
	server := m.Command
	if u, err := url.Parse(m.URL); m.URL != "" && err == nil {
		server = u.Host + u.Path // never a query: some servers take keys there
	}
	if m.List {
		return "mcp tools of " + server
	}
	return "mcp " + m.Tool + " on " + server
}

// MCPLabels adds what a server needs of its worker to a task's labels: a
// command runs as shell tasks do, so only where those may run.
func MCPLabels(s *MCPServer, labels map[string]string) map[string]string {
	if s.Command == "" {
		return labels
	}
	out := map[string]string{"type." + TypeShell: "true"}
	for k, v := range labels {
		out[k] = v
	}
	return out
}

func validateAgentMCP(servers []AgentMCP) error {
	var errs []error
	seen := map[string]bool{}
	for i := range servers {
		m := &servers[i]
		where := fmt.Sprintf("agent.mcp[%d]", i)
		switch {
		case !mcpNameRe.MatchString(m.Name):
			errs = append(errs, fmt.Errorf("%s: name must be 1-32 letters, digits, '_' or '-'", where))
		case seen[m.Name]:
			errs = append(errs, fmt.Errorf("%s: duplicate server %q", where, m.Name))
		}
		seen[m.Name] = true
		if err := m.validate(); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", where, err))
		}
		if m.Timeout < 0 {
			errs = append(errs, fmt.Errorf("%s: timeout must not be negative", where))
		}
	}
	return errors.Join(errs...)
}

// eachString visits every string inside a JSON-like value.
func eachString(path string, v any, visit func(path, s string)) {
	switch v := v.(type) {
	case string:
		visit(path, v)
	case map[string]any:
		for k, e := range v {
			eachString(path+"."+k, e, visit)
		}
	case []any:
		for i, e := range v {
			eachString(fmt.Sprintf("%s[%d]", path, i), e, visit)
		}
	}
}

// resolveValue resolves the expressions in every string of a JSON-like
// value, and reports whether there were any.
func (c Context) resolveValue(path string, v any) (out any, found bool, err error) {
	switch v := v.(type) {
	case string:
		if !exprRe.MatchString(v) {
			return v, false, nil
		}
		s, err := c.Resolve(v)
		if err != nil {
			return nil, true, fmt.Errorf("%s: %w", path, err)
		}
		return s, true, nil
	case map[string]any:
		m := make(map[string]any, len(v))
		for k, e := range v {
			r, f, err := c.resolveValue(path+"."+k, e)
			if err != nil {
				return nil, true, err
			}
			m[k], found = r, found || f
		}
		return m, found, nil
	case []any:
		l := make([]any, len(v))
		for i, e := range v {
			r, f, err := c.resolveValue(fmt.Sprintf("%s[%d]", path, i), e)
			if err != nil {
				return nil, true, err
			}
			l[i], found = r, found || f
		}
		return l, found, nil
	}
	return v, false, nil
}

// AgentTimeout is how long one call to the server may take.
func (m *AgentMCP) AgentTimeout() time.Duration {
	if m.Timeout > 0 {
		return time.Duration(m.Timeout)
	}
	return DefaultToolTimeout
}
