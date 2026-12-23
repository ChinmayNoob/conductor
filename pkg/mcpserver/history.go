package mcpserver

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ChinmayNoob/conductor/pkg/client"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// maxEvents is how much of a history a model gets at once. A run with a big
// for_each has thousands of entries; what went wrong is seldom among them all.
const maxEvents = 200

type historyArgs struct {
	RunID    string `json:"run_id"`
	Step     string `json:"step,omitempty" jsonschema:"only what happened to this step"`
	Failures bool   `json:"failures_only,omitempty" jsonschema:"only what went wrong: failed attempts, items and steps"`
}

type runHistory struct {
	RunID  string   `json:"run_id"`
	Events []string `json:"events"`
	Note   string   `json:"note,omitempty"`
}

// getHistory returns a run's history as lines of text, which say as much as
// the entries' fields and cost a model far less to read.
func (h *handlers) getHistory(ctx context.Context, _ *mcp.CallToolRequest, a historyArgs) (*mcp.CallToolResult, any, error) {
	hist, err := h.c.WorkflowHistory(ctx, a.RunID)
	if err != nil {
		return nil, nil, plain(err)
	}
	out := runHistory{RunID: a.RunID, Events: []string{}}
	for _, e := range hist.Entries {
		if (a.Step == "" || e.Step == a.Step) && (!a.Failures || wentWrong(e.Event)) {
			out.Events = append(out.Events, fmt.Sprintf("#%d +%.1fs %s", e.Seq, e.At.Sub(hist.Entries[0].At).Seconds(), e.Text))
		}
	}
	if n := len(out.Events) - maxEvents; n > 0 {
		out.Events = out.Events[n:]
		out.Note = fmt.Sprintf("These are the last %d; %d earlier ones are left out. Ask for one step, or for failures_only.", maxEvents, n)
	}
	switch hist.Recording {
	case "none":
		out.Note = "This run finished before Conductor began to record history."
	case "partial":
		out.Note = strings.TrimSpace("This run was already going when Conductor began to record history. " + out.Note)
	}
	return jsonResult(out), nil, nil
}

func wentWrong(event string) bool {
	return strings.HasSuffix(event, "failed") || strings.HasSuffix(event, ".retrying")
}

// pastRun is a run as the model sees it, at a moment of its history.
type pastRun struct {
	run
	AsOf time.Time `json:"as_of"`
}

func pastResult(wf *client.Workflow) *mcp.CallToolResult {
	r := pastRun{run: describe(wf), AsOf: wf.AsOf.At}
	// Its sentence is about the present.
	r.Summary = fmt.Sprintf("As of #%d the run was %s.", wf.AsOf.Seq, strings.ToLower(wf.Status))
	for _, s := range wf.Steps {
		if s.Error != "" && wf.Code == nil {
			r.Steps[s.Name] += fmt.Sprintf(" (attempt %d failed: %s)", lastFailed(&s), s.Error)
		}
	}
	return jsonResult(r)
}

func lastFailed(s *client.WorkflowStep) int {
	n := 0
	for _, a := range s.Attempts {
		if a.Error != "" {
			n = a.Attempt
		}
	}
	return n
}
