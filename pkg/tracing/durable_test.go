package tracing

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// recorder collects every span. Tracers follow only the first provider that is
// set, so repeated runs (-count) have to share one.
var recorder = sync.OnceValue(func() *tracetest.SpanRecorder {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec), sdktrace.WithIDGenerator(idGenerator{})))
	return rec
})

// A child can be started before its parent is recorded, by code that knows
// only the parent's seed, and still ends up below it.
func TestDurableSpansNest(t *testing.T) {
	rec := recorder()
	before := len(rec.Ended())

	ctx, root := Start(context.Background(), "request")
	root.End()
	parent := TraceParent(ctx)

	_, child := Start(WithTraceParent(context.Background(), ChildOf(parent, "agent:1")), "child")
	child.End()
	start := time.Now().Add(-time.Hour)
	Finished{Parent: parent, Seed: "agent:1", Name: "invoke_agent x", Start: start, End: start.Add(time.Minute), ErrorType: "timeout", Error: "too slow"}.Record()

	spans := rec.Ended()[before:]
	if len(spans) != 3 {
		t.Fatalf("%d spans", len(spans))
	}
	request, below, agent := spans[0], spans[1], spans[2]
	if below.Parent().SpanID() != agent.SpanContext().SpanID() || agent.Parent().SpanID() != request.SpanContext().SpanID() {
		t.Error("request > agent > child don't nest")
	}
	if below.SpanContext().TraceID() != request.SpanContext().TraceID() || agent.SpanContext().TraceID() != request.SpanContext().TraceID() {
		t.Error("the spans are in different traces")
	}
	if agent.EndTime().Sub(agent.StartTime()) != time.Minute || agent.Status().Code != codes.Error {
		t.Errorf("agent span: %v, %v", agent.EndTime().Sub(agent.StartTime()), agent.Status())
	}
	if below.SpanContext().SpanID() == request.SpanContext().SpanID() || !below.SpanContext().SpanID().IsValid() {
		t.Error("ordinary spans need IDs of their own")
	}

	// Without a trace there is nothing to record or to be below.
	Finished{Seed: "x", Name: "x"}.Record()
	if len(rec.Ended()) != before+3 || ChildOf("", "x") != "" || ChildOf("a-b-c-d", "x") != "" {
		t.Error("made a span without a trace")
	}
}
