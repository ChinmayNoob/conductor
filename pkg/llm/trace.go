package llm

import (
	"context"
	"errors"
	"net/url"
	"strconv"

	"github.com/ChinmayNoob/conductor/pkg/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// traced records a span for every model call, following OpenTelemetry's
// conventions for generative AI (tracing.GenAIVersion), so tools that know
// them can show models, tokens and errors. Prompts and answers may be
// private and are never recorded.
type traced struct {
	Provider
	model  string // for requests that name none
	server []attribute.KeyValue
}

func withTracing(p Provider, c Config) Provider {
	t := &traced{Provider: p, model: c.DefaultModel}
	if u, err := url.Parse(c.BaseURL); err == nil && u.Hostname() != "" {
		port, _ := strconv.Atoi(u.Port())
		switch {
		case port != 0:
		case u.Scheme == "http":
			port = 80
		default:
			port = 443
		}
		t.server = []attribute.KeyValue{attribute.String("server.address", u.Hostname()), attribute.Int("server.port", port)}
	}
	return t
}

func (t *traced) Complete(ctx context.Context, req Request) (*Response, error) {
	model := req.Model
	if model == "" {
		model = t.model
	}
	attrs := append([]attribute.KeyValue{
		attribute.String("gen_ai.operation.name", "chat"),
		// The format spoken, whoever serves it.
		attribute.String("gen_ai.provider.name", "openai"),
		attribute.String("gen_ai.request.model", model),
	}, t.server...)
	if req.MaxTokens > 0 {
		attrs = append(attrs, attribute.Int("gen_ai.request.max_tokens", req.MaxTokens))
	}
	if req.Temperature != nil {
		attrs = append(attrs, attribute.Float64("gen_ai.request.temperature", *req.Temperature))
	}
	if len(req.Schema) > 0 {
		attrs = append(attrs, attribute.String("gen_ai.output.type", "json"))
	}
	ctx, span := tracing.GenAI.Start(ctx, "chat "+model, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
	defer span.End()

	resp, err := t.Provider.Complete(ctx, req)
	if err != nil {
		span.SetAttributes(attribute.String("error.type", errorType(err)))
		span.SetStatus(codes.Error, err.Error())
		return nil, err
	}
	span.SetAttributes(
		attribute.Int("gen_ai.usage.input_tokens", resp.Usage.InputTokens),
		attribute.Int("gen_ai.usage.output_tokens", resp.Usage.OutputTokens),
	)
	if resp.Model != "" {
		span.SetAttributes(attribute.String("gen_ai.response.model", resp.Model))
	}
	if resp.ID != "" {
		span.SetAttributes(attribute.String("gen_ai.response.id", resp.ID))
	}
	if resp.FinishReason != "" {
		span.SetAttributes(attribute.StringSlice("gen_ai.response.finish_reasons", []string{resp.FinishReason}))
	}
	return resp, nil
}

// errorType names a kind of failure: the HTTP status, "timeout",
// "cancelled", or "_OTHER" (OpenTelemetry's catch-all).
func errorType(err error) string {
	var status *statusCodeError
	var limited *RateLimitError
	var timeout interface{ Timeout() bool }
	switch {
	case errors.As(err, &status):
		return strconv.Itoa(status.code)
	case errors.As(err, &limited):
		return "429"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		return "timeout"
	}
	return "_OTHER"
}
