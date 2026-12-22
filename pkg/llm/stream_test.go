package llm

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

// A streamed answer is the same as one in a single piece.
func TestStreamedAnswerIsTheSame(t *testing.T) {
	for name, prompt := range map[string]string{
		"text":  "say hi to all of them",
		"json":  `[[mock: {"json": {"a": [1, 2]}}]]`,
		"tools": `[[mock: {"tool_calls": [[{"name": "a", "arguments": {"id": 7}}, {"name": "b"}, {"name": "c", "arguments": {"x": "y"}}]]}]]`,
	} {
		t.Run(name, func(t *testing.T) {
			p, _ := mockProvider(t)
			req := Request{Messages: []Message{{Role: "user", Content: prompt}}}
			whole, err := p.Complete(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			var pieces []string
			req.OnText = func(s string) { pieces = append(pieces, s) }
			streamed, err := p.Complete(context.Background(), req)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(whole, streamed) {
				t.Errorf("streamed %+v\nin one piece %+v", streamed, whole)
			}
			if got := strings.Join(pieces, ""); got != whole.Message.Content {
				t.Errorf("pieces %q, want %q", got, whole.Message.Content)
			}
			if name == "text" && len(pieces) < 5 {
				t.Errorf("the text came in %d pieces", len(pieces))
			}
		})
	}
}

// answering serves one fixed response to streaming requests.
func answering(t *testing.T, body string) Provider {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	p, err := New(Config{BaseURL: srv.URL, DefaultModel: "m", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestBrokenStreamsAreRetried(t *testing.T) {
	hi := `data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n\n"
	for name, body := range map[string]string{
		"cut off":  hi,
		"empty":    "",
		"an error": hi + `data: {"error":{"message":"overloaded"}}` + "\n\n",
		"not JSON": hi + "data: {\n\n",
		"bad call": `data: {"choices":[{"delta":{"tool_calls":[{"index":3}]}}]}` + "\n\ndata: [DONE]\n\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := answering(t, body).Complete(context.Background(), Request{OnText: func(string) {}})
			if !errors.Is(err, ErrTransient) {
				t.Fatalf("err = %v, want a transient one", err)
			}
		})
	}
}

// Budgets count tokens, so a server that doesn't report them must not make
// its answers look free.
func TestStreamWithoutUsageIsEstimated(t *testing.T) {
	p := answering(t, ": a comment\n\n"+
		`data: {"model":"m1","choices":[{"delta":{"content":"`+strings.Repeat("word ", 80)+`"},"finish_reason":"stop"}]}`+"\n\n")
	r, err := p.Complete(context.Background(), Request{
		Messages: []Message{{Role: "user", Content: strings.Repeat("ask ", 100)}}, OnText: func(string) {}})
	if err != nil {
		t.Fatal(err)
	}
	if r.Usage.InputTokens != 101 || r.Usage.OutputTokens != 101 || r.Model != "m1" || r.FinishReason != "stop" {
		t.Fatalf("response %+v", r)
	}
}

// A server that refuses to stream is asked once, then left alone.
func TestServerThatCannotStream(t *testing.T) {
	var asked []bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Stream bool `json:"stream"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		asked = append(asked, req.Stream)
		if req.Stream {
			mockError(w, http.StatusBadRequest, "unknown parameter: stream_options")
			return
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
	}))
	defer srv.Close()
	p, err := New(Config{BaseURL: srv.URL, DefaultModel: "m", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		r, err := p.Complete(context.Background(), Request{OnText: func(string) {}})
		if err != nil || r.Message.Content != "ok" {
			t.Fatalf("answer %+v, err %v", r, err)
		}
	}
	if !reflect.DeepEqual(asked, []bool{true, false, false}) {
		t.Fatalf("asked to stream: %v", asked)
	}
}
