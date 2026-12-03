package consumer

import (
	"context"
	"fmt"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestStartConsumeSpanContinuesTraceParent(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(previous)

	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	parentID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	raw := fmt.Sprintf("00-%s-%s-01", traceID, parentID)

	_, span := startConsumeSpan(context.Background(), raw, "im.persist")
	span.End()

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	got := spans[0]
	if got.SpanContext().TraceID() != traceID {
		t.Fatalf("trace ID = %s, want %s", got.SpanContext().TraceID(), traceID)
	}
	if got.Parent().SpanID() != parentID || !got.Parent().IsRemote() {
		t.Fatalf("parent = %v, want remote %s", got.Parent(), parentID)
	}
}

func TestStartConsumeSpanKeepsRemoteContextWithoutProvider(t *testing.T) {
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(noop.NewTracerProvider())
	defer otel.SetTracerProvider(previous)

	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	parentID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	raw := fmt.Sprintf("00-%s-%s-01", traceID, parentID)

	ctx, span := startConsumeSpan(context.Background(), raw, "im.persist")
	span.End()

	got := trace.SpanContextFromContext(ctx)
	if !got.IsValid() || got.TraceID() != traceID || got.SpanID() != parentID {
		t.Fatalf("context span = %v, want remote parent %s/%s", got, traceID, parentID)
	}
}

func TestStartConsumeSpanWithoutHeaderStartsLocalTrace(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(previous)

	_, span := startConsumeSpan(context.Background(), "", "im.persist")
	span.End()

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(spans))
	}
	if !spans[0].SpanContext().IsValid() {
		t.Fatal("a missing traceparent must still start a valid local span")
	}
}
