package tracing

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Spans for work that no single process sees from start to end, such as an
// agent run that survives a failover. A span object can't be kept open for
// it, and its children start (and are exported) before it ends. So its ID
// is derived from a stable seed: whoever starts a child can name the parent
// (ChildOf), and whoever finishes the work records it (Finished.Record).

// GenAIVersion is the version of the OpenTelemetry semantic conventions for
// generative AI that the gen_ai.* attributes follow. They are still in
// development, and names change between versions.
const GenAIVersion = "0.1.0"

// GenAI creates spans that follow those conventions.
var GenAI = otel.Tracer("github.com/ChinmayNoob/conductor/genai",
	trace.WithSchemaURL("https://opentelemetry.io/schemas/semconv-genai-dev/"+GenAIVersion+"-dev"))

// Finished describes a span after the fact.
type Finished struct {
	Parent     string // the parent's traceparent
	Seed       string
	Name       string
	Start, End time.Time
	Attributes []attribute.KeyValue
	// ErrorType, if set, marks the span as failed; Error says why.
	ErrorType, Error string
}

// ChildOf returns the traceparent of the span with this seed in parent's
// trace, or "" if parent isn't one.
func ChildOf(parent, seed string) string {
	parts := strings.Split(parent, "-")
	if len(parts) != 4 || TraceID(parent) == "" {
		return ""
	}
	parts[2] = spanID(seed).String()
	return strings.Join(parts, "-")
}

// Record creates the span, unless there is no trace to put it in.
func (f Finished) Record() {
	if TraceID(f.Parent) == "" {
		return
	}
	ctx := WithTraceParent(context.Background(), f.Parent)
	ctx = context.WithValue(ctx, seedKey{}, f.Seed)
	_, span := GenAI.Start(ctx, f.Name, trace.WithTimestamp(f.Start), trace.WithAttributes(f.Attributes...))
	if f.ErrorType != "" {
		span.SetAttributes(attribute.String("error.type", f.ErrorType))
		span.SetStatus(codes.Error, f.Error)
	}
	span.End(trace.WithTimestamp(f.End))
}

func spanID(seed string) (id trace.SpanID) {
	sum := sha256.Sum256([]byte(seed))
	copy(id[:], sum[:])
	return id
}

type seedKey struct{}

// idGenerator makes random IDs, as the SDK's own does, except for spans that
// have a seed.
type idGenerator struct{}

func (g idGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	var id trace.TraceID
	_, _ = rand.Read(id[:])
	return id, g.NewSpanID(ctx, id)
}

func (idGenerator) NewSpanID(ctx context.Context, _ trace.TraceID) (id trace.SpanID) {
	if seed, ok := ctx.Value(seedKey{}).(string); ok {
		return spanID(seed)
	}
	_, _ = rand.Read(id[:])
	return id
}
