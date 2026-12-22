package stack

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// CodeProcess speaks the protocol of a process that has workflows as code, a
// request at a time, so that a test decides what the function does next, and
// when the process dies: it just stops asking.
type CodeProcess struct {
	T         testing.TB
	URL, Key  string
	Namespace string
	App, Name string
	Serves    map[string]int // functions and their versions
}

// CodeTurn is a run that a process was given, with what it has done so far.
type CodeTurn struct {
	ID         string
	Lease      int
	WorkflowID string `json:"workflow_id"`
	Status     string
	Input      json.RawMessage
	Error      string
	Steps      []struct {
		Number  int
		Name    string
		Status  string
		Result  json.RawMessage
		Attempt int
	}
}

// Post sends a request about code and returns the status and what is wrong.
func (p *CodeProcess) Post(path string, body, out any) (int, string) {
	p.T.Helper()
	raw, err := json.Marshal(body)
	must(p.T, err)
	resp, err := http.DefaultClient.Do(p.request(context.Background(), path, raw))
	must(p.T, err)
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	must(p.T, err)
	if resp.StatusCode >= 300 {
		var e struct{ Error string }
		_ = json.Unmarshal(answer, &e)
		return resp.StatusCode, e.Error
	}
	if out != nil {
		must(p.T, json.Unmarshal(answer, out))
	}
	return resp.StatusCode, ""
}

func (p *CodeProcess) request(ctx context.Context, path string, body []byte) *http.Request {
	p.T.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(p.URL, "/")+"/v1/code/"+path, bytes.NewReader(body))
	must(p.T, err)
	req.Header.Set("Authorization", "Bearer "+p.Key)
	req.Header.Set("Content-Type", "application/json")
	if p.Namespace != "" {
		req.Header.Set("X-Conductor-Namespace", p.Namespace)
	}
	return req
}

// Die ends the process as SIGKILL does: the connection on which it was
// waiting for more turns, while it worked on these, closes.
func (p *CodeProcess) Die(held ...*CodeTurn) {
	p.T.Helper()
	raw, err := json.Marshal(p.poll(10, held))
	must(p.T, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if resp, err := http.DefaultClient.Do(p.request(ctx, "poll", raw)); err == nil {
		resp.Body.Close()
		p.T.Fatalf("%s got an answer while it waited for turns: HTTP %d", p.Name, resp.StatusCode)
	}
}

func (p *CodeProcess) poll(seconds float64, held []*CodeTurn) map[string]any {
	var serves, has []map[string]any
	for name, version := range p.Serves {
		serves = append(serves, map[string]any{"name": name, "version": version})
	}
	for _, t := range held {
		has = append(has, map[string]any{"id": t.ID, "lease": t.Lease})
	}
	return map[string]any{"app": p.App, "instance": p.Name, "workflows": serves, "slots": 10, "held": has, "wait_seconds": seconds}
}

// Poll asks for turns, and says which ones the process still has.
func (p *CodeProcess) Poll(seconds float64, held ...*CodeTurn) []*CodeTurn {
	p.T.Helper()
	var out struct{ Turns []*CodeTurn }
	code, msg := p.Post("poll", p.poll(seconds, held), &out)
	if code != http.StatusOK {
		p.T.Fatalf("poll: HTTP %d: %s", code, msg)
	}
	return out.Turns
}

// Turn waits for one turn.
func (p *CodeProcess) Turn() *CodeTurn {
	p.T.Helper()
	for range 4 {
		if turns := p.Poll(10); len(turns) > 0 {
			return turns[0]
		}
	}
	p.T.Fatalf("%s got no turn", p.Name)
	return nil
}

// Start writes down that a step begins. More fields go on top of the usual.
func (p *CodeProcess) Start(t *CodeTurn, number int, kind, name string, more map[string]any) (int, string) {
	p.T.Helper()
	body := map[string]any{"lease": t.Lease, "number": number, "kind": kind, "name": name, "attempt": 1}
	for k, v := range more {
		body[k] = v
	}
	return p.Post("turns/"+t.ID+"/steps", body, nil)
}

// Report writes down what became of a step.
func (p *CodeProcess) Report(t *CodeTurn, number string, body map[string]any) (int, string) {
	p.T.Helper()
	body["lease"] = t.Lease
	return p.Post("turns/"+t.ID+"/steps/"+number, body, nil)
}

// End gives a turn back.
func (p *CodeProcess) End(t *CodeTurn, body map[string]any) (int, string) {
	p.T.Helper()
	body["lease"] = t.Lease
	return p.Post("turns/"+t.ID+"/end", body, nil)
}
