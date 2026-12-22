package client

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A watcher whose connection breaks goes on where it was: it sees the end of
// the run, and no output twice.
func TestWatchWorkflowSurvivesBrokenConnections(t *testing.T) {
	connections := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/workflows/w1/events" || r.Header.Get("Authorization") != "Bearer k" {
			t.Errorf("asked for %s", r.URL)
		}
		connections++
		event := func(name, data string) { fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, data) }
		output := func(attempt, offset int, text string) {
			event("output", fmt.Sprintf(`{"step":"s","task_id":"t","attempt":%d,"offset":%d,"text":%q}`, attempt, offset, text))
		}
		switch connections {
		case 1:
			event("run", `{"id":"w1","status":"RUNNING"}`)
			output(1, 0, "héllo ")
			fmt.Fprint(w, ": still here\n\n")
			output(1, 7, "wor")
			fmt.Fprint(w, "event: output\ndata: {\"st") // cut off
		case 2:
			w.WriteHeader(http.StatusBadGateway)
		default:
			event("run", `{"id":"w1","status":"RUNNING"}`)
			output(1, 0, "héllo world")
			output(2, 0, "again")
			event("run", `{"id":"w1","status":"COMPLETED"}`)
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var text, states []string
	wf, err := New(srv.URL, "k").WatchWorkflow(ctx, "w1", WatchOptions{
		Run:    func(w *Workflow) { states = append(states, w.Status) },
		Output: func(o TaskOutput) { text = append(text, o.Text) },
	})
	if err != nil || wf.Status != "COMPLETED" {
		t.Fatalf("run %+v, err %v", wf, err)
	}
	if got := strings.Join(text, "|"); got != "héllo |wor|ld|again" {
		t.Errorf("output %q", got)
	}
	if got := strings.Join(states, " "); got != "RUNNING RUNNING COMPLETED" {
		t.Errorf("states %s", got)
	}
}

func TestWatchWorkflowUnknown(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("output") != "false" {
			t.Errorf("asked for output nobody reads: %s", r.URL)
		}
		http.Error(w, `{"error":"workflow not found"}`, http.StatusNotFound)
	}))
	defer srv.Close()
	if _, err := New(srv.URL, "k").WatchWorkflow(context.Background(), "x", WatchOptions{}); !IsNotFound(err) {
		t.Fatalf("err = %v, want not found at once", err)
	}
}
