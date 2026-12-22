package llm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// recorder collects every span. Tracers follow only the first provider that is
// set, so repeated runs (-count) have to share one.
var recorder = sync.OnceValue(func() *tracetest.SpanRecorder {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	return rec
})

func TestModelCallSpans(t *testing.T) {
	rec := recorder()
	last := func() (sdktrace.ReadOnlySpan, map[attribute.Key]attribute.Value) {
		spans := rec.Ended()
		s := spans[len(spans)-1]
		m := make(map[attribute.Key]attribute.Value)
		for _, a := range s.Attributes() {
			m[a.Key] = a.Value
		}
		return s, m
	}

	p, _ := mockProvider(t)
	temp := 0.2
	_, err := p.Complete(context.Background(), Request{Messages: []Message{{Role: "user", Content: "a private prompt"}},
		MaxTokens: 50, Temperature: &temp, Schema: json.RawMessage(`{"type":"object","properties":{"a":{"type":"string"}}}`)})
	if err != nil {
		t.Fatal(err)
	}
	span, attrs := last()
	if span.Name() != "chat mock-model" || span.SpanKind() != trace.SpanKindClient {
		t.Errorf("span %q, kind %v", span.Name(), span.SpanKind())
	}
	if url := span.InstrumentationScope().SchemaURL; !strings.Contains(url, "semconv-genai") {
		t.Errorf("schema URL %q", url)
	}
	for k, want := range map[attribute.Key]string{
		"gen_ai.operation.name": "chat", "gen_ai.provider.name": "openai", "gen_ai.request.model": "mock-model",
		"gen_ai.request.max_tokens": "50", "gen_ai.request.temperature": "0.2", "gen_ai.output.type": "json",
		"gen_ai.response.model": "mock-model", "gen_ai.response.finish_reasons": `["stop"]`, "server.address": "127.0.0.1",
	} {
		if v := attrs[k]; v.Emit() != want {
			t.Errorf("%s = %q, want %q", k, v.Emit(), want)
		}
	}
	for _, k := range []attribute.Key{"gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens", "server.port"} {
		if v := attrs[k]; v.AsInt64() == 0 {
			t.Errorf("%s is missing", k)
		}
	}
	for k, v := range attrs {
		if strings.Contains(v.Emit(), "private") {
			t.Errorf("%s gives away the prompt", k)
		}
	}

	// Failures say what kind they are.
	var code atomic.Int64 // the server reads it on its own goroutine
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		status := int(code.Load())
		if status == 0 {
			time.Sleep(200 * time.Millisecond)
			return
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()
	p, err = New(Config{BaseURL: srv.URL, DefaultModel: "m", Timeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	for c, want := range map[int]string{500: "500", 400: "400", 429: "429", 0: "timeout"} {
		code.Store(int64(c))
		if _, err := p.Complete(context.Background(), Request{}); err == nil {
			t.Fatalf("status %d: no error", c)
		}
		if s, attrs := last(); s.Status().Code != codes.Error || attrs["error.type"].AsString() != want {
			t.Errorf("status %d: error.type %q, want %q", c, attrs["error.type"].AsString(), want)
		}
	}
}
