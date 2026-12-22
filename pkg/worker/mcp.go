package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/workflow"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// LabelMCP is advertised by workers that call MCP servers.
const LabelMCP = "type.mcp"

const (
	// maxMCPResponse bounds one response of a server, before any capping.
	maxMCPResponse = 16 << 20
	// maxMCPTools bounds a tool listing. The model is sent it every turn.
	maxMCPTools = 256 << 10
)

// runMCP calls one tool of an MCP server, or lists its tools. Every task is
// a session of its own: nothing is kept between calls, so any worker can
// make the next one.
func (s *Server) runMCP(ctx context.Context, taskID string, specJSON []byte, env []string, timeout time.Duration) (result, error) {
	var spec workflow.MCPSpec
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		return result{}, permanent(fmt.Errorf("invalid mcp spec: %w", err))
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	secrets := &expander{env: s.env}
	res, err := s.mcpTask(ctx, taskID, &spec, env, secrets)
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		err = fmt.Errorf("task timed out after %v", timeout)
	}
	// A server may echo what it was sent, and errors quote the URL.
	res.output = secrets.hide(res.output)
	for k, v := range res.outputs {
		res.outputs[k] = secrets.hide(v)
	}
	if err != nil {
		_, final := retryAdvice(err)
		if msg := secrets.hide(err.Error()); msg != err.Error() {
			err = errors.New(msg)
			if final {
				err = permanent(err)
			}
		}
	}
	return res, err
}

func (s *Server) mcpTask(ctx context.Context, taskID string, spec *workflow.MCPSpec, env []string, secrets *expander) (result, error) {
	transport, err := s.mcpTransport(ctx, taskID, &spec.MCPServer, env, secrets)
	if err != nil {
		return result{}, permanent(err)
	}
	// No capabilities: nobody is here to answer a server's questions.
	client := mcp.NewClient(&mcp.Implementation{Name: "conductor-worker", Version: "1"},
		&mcp.ClientOptions{Capabilities: &mcp.ClientCapabilities{}})
	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		return result{}, fmt.Errorf("cannot connect to the MCP server: %w", err)
	}
	defer func() { _ = session.Close() }()

	if spec.List {
		return listMCPTools(ctx, session, spec.Only)
	}
	args := spec.Arguments
	if args == nil {
		args = map[string]any{}
	}
	if spec.Coerce {
		if args, err = coerceArguments(ctx, session, spec.Tool, args); err != nil {
			return result{}, err
		}
	}
	reply, err := session.CallTool(ctx, &mcp.CallToolParams{
		// A task may run more than once; a server that cares can tell.
		Meta: mcp.Meta{"conductor.dev/idempotency-key": taskID},
		Name: spec.Tool, Arguments: args,
	})
	if err != nil {
		return result{}, mcpError(fmt.Errorf("the MCP server refused the call: %w", err))
	}
	if reply.NeedsInput() {
		return result{}, permanent(fmt.Errorf("the tool %q asks for input, which a task cannot give", spec.Tool))
	}
	res := result{output: s.capText(mcpText(reply))}
	if reply.IsError {
		err := fmt.Errorf("the tool %q failed: %s", spec.Tool, truncate(res.output, 500))
		if spec.ForAgent {
			return res, permanent(err) // the model decides what to do about it
		}
		return res, err
	}
	res.outputs = mcpOutputs(res.output, reply.StructuredContent)
	return res, nil
}

func (s *Server) mcpTransport(ctx context.Context, taskID string, server *workflow.MCPServer, env []string, secrets *expander) (mcp.Transport, error) {
	if server.Command != "" {
		if s.labels[LabelShell] != "true" {
			return nil, errors.New("this worker does not run commands")
		}
		cmd := shellCommand(ctx, server.Command)
		cmd.Env = env
		cmd.Stderr = s.outputOf(taskID) // what the server logs, readable while it runs
		cmd.WaitDelay = 2 * time.Second
		return &mcp.CommandTransport{Command: cmd, TerminateDuration: 2 * time.Second}, nil
	}
	url, err := secrets.expand(server.URL)
	if err != nil {
		return nil, fmt.Errorf("url: %w", err)
	}
	headers := make(map[string]string, len(server.Headers))
	for k, v := range server.Headers {
		if headers[k], err = secrets.expand(v); err != nil {
			return nil, fmt.Errorf("header %s: %w", k, err)
		}
	}
	return &mcp.StreamableClientTransport{
		Endpoint: url, HTTPClient: &http.Client{Transport: mcpRoundTripper{headers}}, DisableStandaloneSSE: true,
	}, nil
}

// mcpRoundTripper adds a server's headers to every request and bounds its
// responses. The SDK only follows redirects within the server's own origin,
// so the headers reach nobody else.
type mcpRoundTripper struct{ headers map[string]string }

func (t mcpRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	for k, v := range t.headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err == nil {
		resp.Body = &boundedBody{ReadCloser: resp.Body, left: maxMCPResponse}
	}
	return resp, err
}

type boundedBody struct {
	io.ReadCloser
	left int64
}

func (b *boundedBody) Read(p []byte) (int, error) {
	if b.left <= 0 {
		return 0, fmt.Errorf("the MCP server's response exceeds %d bytes", int64(maxMCPResponse))
	}
	n, err := b.ReadCloser.Read(p[:min(int64(len(p)), b.left)])
	b.left -= int64(n)
	return n, err
}

// listMCPTools reports a server's tools as the "tools" output.
func listMCPTools(ctx context.Context, session *mcp.ClientSession, only []string) (result, error) {
	var tools []workflow.MCPTool
	missing := slices.Clone(only)
	for t, err := range session.Tools(ctx, nil) {
		if err != nil {
			return result{}, mcpError(fmt.Errorf("cannot list the MCP server's tools: %w", err))
		}
		if len(only) > 0 && !slices.Contains(only, t.Name) {
			continue
		}
		missing = slices.DeleteFunc(missing, func(n string) bool { return n == t.Name })
		schema, err := json.Marshal(t.InputSchema)
		if err != nil || t.InputSchema == nil {
			schema = nil
		}
		tools = append(tools, workflow.MCPTool{Name: t.Name, Description: t.Description, Parameters: schema})
	}
	if len(missing) > 0 {
		return result{}, permanent(fmt.Errorf("the MCP server has no tool %s", strings.Join(missing, ", ")))
	}
	raw, err := json.Marshal(tools)
	if err != nil {
		return result{}, err
	}
	if len(raw) > maxMCPTools {
		return result{}, permanent(fmt.Errorf("the MCP server describes %d tools in %d KB, more than the %d KB an agent can take: name the ones it needs under 'tools'",
			len(tools), len(raw)>>10, maxMCPTools>>10))
	}
	names := make([]string, len(tools))
	for i, t := range tools {
		names[i] = t.Name
	}
	return result{output: fmt.Sprintf("%d tools: %s", len(tools), strings.Join(names, ", ")),
		outputs: map[string]string{"tools": string(raw)}}, nil
}

// mcpError marks the failures another attempt would only repeat: the server
// understood the request and will not have it.
func mcpError(err error) error {
	var rpc *jsonrpc.Error
	if errors.As(err, &rpc) && (rpc.Code == jsonrpc.CodeInvalidParams || rpc.Code == jsonrpc.CodeMethodNotFound || rpc.Code == jsonrpc.CodeInvalidRequest) {
		return permanent(err)
	}
	return err
}

// mcpText is a tool's result as text. Pictures and other binary content are
// only mentioned.
func mcpText(r *mcp.CallToolResult) string {
	var parts []string
	for _, c := range r.Content {
		switch c := c.(type) {
		case *mcp.TextContent:
			parts = append(parts, c.Text)
		case *mcp.EmbeddedResource:
			if c.Resource != nil && c.Resource.Text != "" {
				parts = append(parts, c.Resource.Text)
			} else if c.Resource != nil {
				parts = append(parts, fmt.Sprintf("[resource %s, %d bytes]", c.Resource.URI, len(c.Resource.Blob)))
			}
		case *mcp.ResourceLink:
			parts = append(parts, fmt.Sprintf("[resource %s]", c.URI))
		case *mcp.ImageContent:
			parts = append(parts, fmt.Sprintf("[image %s, %d bytes]", c.MIMEType, len(c.Data)))
		case *mcp.AudioContent:
			parts = append(parts, fmt.Sprintf("[audio %s, %d bytes]", c.MIMEType, len(c.Data)))
		}
	}
	if len(parts) == 0 && r.StructuredContent != nil {
		if b, err := json.Marshal(r.StructuredContent); err == nil {
			return string(b)
		}
	}
	return strings.Join(parts, "\n")
}

// mcpOutputs is what later steps can use: the text, and the fields of a
// structured result. What would not fit is left out, as for http tasks.
func mcpOutputs(text string, structured any) map[string]string {
	outputs := map[string]string{"text": truncate(text, maxOutputsBytes)}
	fields, ok := structured.(map[string]any)
	if !ok {
		return outputs
	}
	left := maxOutputsBytes
	for _, k := range slices.Sorted(maps.Keys(fields)) {
		str, ok := fields[k].(string)
		if !ok {
			b, err := json.Marshal(fields[k])
			if err != nil {
				continue
			}
			str = string(b)
		}
		if len(str) <= left {
			outputs[k], left = str, left-len(str)
		}
	}
	return outputs
}

func (s *Server) capText(text string) string {
	b := newCappedBuffer(s.maxOutput)
	_, _ = b.Write([]byte(text))
	return b.String()
}

// coerceArguments gives arguments that came from expressions, which are
// always strings, the types the tool declares: "3" for a number is 3.
func coerceArguments(ctx context.Context, session *mcp.ClientSession, tool string, args map[string]any) (map[string]any, error) {
	for t, err := range session.Tools(ctx, nil) {
		if err != nil {
			return nil, mcpError(fmt.Errorf("cannot read the tool's arguments: %w", err))
		}
		if t.Name != tool {
			continue
		}
		raw, err := json.Marshal(t.InputSchema)
		if err != nil {
			return args, nil
		}
		var schema map[string]any
		if json.Unmarshal(raw, &schema) != nil {
			return args, nil
		}
		out, _ := coerce(schema, args).(map[string]any)
		return out, nil
	}
	return nil, permanent(fmt.Errorf("the MCP server has no tool %s", tool))
}

func coerce(schema map[string]any, v any) any {
	switch v := v.(type) {
	case map[string]any:
		props, _ := schema["properties"].(map[string]any)
		out := make(map[string]any, len(v))
		for k, e := range v {
			sub, _ := props[k].(map[string]any)
			out[k] = coerce(sub, e)
		}
		return out
	case []any:
		items, _ := schema["items"].(map[string]any)
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = coerce(items, e)
		}
		return out
	case string:
		var types []string
		switch t := schema["type"].(type) {
		case string:
			types = []string{t}
		case []any:
			for _, e := range t {
				str, _ := e.(string)
				types = append(types, str)
			}
		}
		if len(types) == 0 || slices.Contains(types, "string") {
			return v
		}
		var parsed any
		dec := json.NewDecoder(bytes.NewReader([]byte(v)))
		dec.UseNumber()
		if dec.Decode(&parsed) != nil || dec.More() {
			return v // let the server say what is wrong with it
		}
		return parsed
	}
	return v
}

// expander fills environment variables into a server's settings and
// remembers their values, to keep them out of what the task reports.
type expander struct {
	env    []string // the variables tasks may see
	values []string
}

func (e *expander) expand(s string) (string, error) {
	var missing []string
	out := os.Expand(s, func(name string) string {
		for i := len(e.env) - 1; i >= 0; i-- {
			if k, v, _ := strings.Cut(e.env[i], "="); k == name {
				e.values = append(e.values, v)
				return v
			}
		}
		missing = append(missing, name)
		return ""
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("the worker passes no variable %s to tasks (see CONDUCTOR_WORKER_PASS_ENV)", strings.Join(missing, ", "))
	}
	return out, nil
}

func (e *expander) hide(s string) string {
	for _, v := range e.values {
		if len(v) >= 6 {
			s = strings.ReplaceAll(s, v, "***")
		}
	}
	return s
}
