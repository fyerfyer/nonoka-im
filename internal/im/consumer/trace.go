package consumer

import (
	"context"

	kafkax "github.com/fyerfyer/nonoka-im/internal/kafka"

	segkafka "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/fyerfyer/nonoka-im/im/consumer"

// startConsumeSpan continues the gateway producer trace from the Kafka
// traceparent header. A missing or invalid header starts a new local trace;
// tracing never fails message handling.
func startConsumeSpan(ctx context.Context, traceParent, operation string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	ctx = kafkax.ContextFromTraceParent(ctx, traceParent)
	ctx, span := otel.Tracer(tracerName).Start(ctx, operation, trace.WithAttributes(attrs...))
	if traceParent != "" && !span.SpanContext().IsValid() {
		// No SDK tracer provider is configured. Keep the remote producer context
		// so an outbox event still carries the trace instead of dropping it.
		ctx = kafkax.ContextFromTraceParent(ctx, traceParent)
	}
	return ctx, span
}

func traceParentFromKafkaHeaders(headers []segkafka.Header) string {
	for _, header := range headers {
		if header.Key == kafkax.TraceParentHeader {
			return string(header.Value)
		}
	}
	return ""
}
