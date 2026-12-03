package gateway

import (
	"context"
	"testing"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	kafkax "github.com/fyerfyer/nonoka-im/internal/kafka"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"
)

func TestParseCompression(t *testing.T) {
	tests := []struct {
		input    string
		expected kafka.Compression
	}{
		{"gzip", kafka.Gzip},
		{"snappy", kafka.Snappy},
		{"lz4", kafka.Lz4},
		{"zstd", kafka.Zstd},
		{"none", kafka.Lz4},
		{"", kafka.Lz4},
		{"UNKNOWN", kafka.Lz4},
	}
	for _, tt := range tests {
		got := ParseCompression(tt.input)
		if got != tt.expected {
			t.Fatalf("ParseCompression(%q) = %v, want %v", tt.input, got, tt.expected)
		}
	}
}

func TestParseRequiredAcks(t *testing.T) {
	tests := []struct {
		input    string
		expected kafka.RequiredAcks
	}{
		{"none", kafka.RequireNone},
		{"one", kafka.RequireOne},
		{"all", kafka.RequireAll},
		{"", kafka.RequireAll},
		{"UNKNOWN", kafka.RequireAll},
	}
	for _, tt := range tests {
		got := ParseRequiredAcks(tt.input)
		if got != tt.expected {
			t.Fatalf("ParseRequiredAcks(%q) = %v, want %v", tt.input, got, tt.expected)
		}
	}
}

func TestNoopProducerHealthy(t *testing.T) {
	p := NewNoopProducer()
	if !p.Healthy() {
		t.Fatal("NoopProducer should always be healthy")
	}
}

func TestUpstreamMessageHeadersTraceParent(t *testing.T) {
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	msg := &v1.UpstreamMessage{Topic: "p2p_1_2", SenderId: 1, ClientMsgId: "client-1"}

	headers := map[string]string{}
	for _, h := range upstreamMessageHeaders(ctx, msg) {
		headers[h.Key] = string(h.Value)
	}
	parsed, ok := kafkax.ParseTraceParent(headers[kafkax.TraceParentHeader])
	if !ok || parsed.TraceID() != traceID || parsed.SpanID() != spanID {
		t.Fatalf("traceparent header mismatch: ok=%v parsed=%v", ok, parsed)
	}
	if headers["sender_id"] != "1" || headers["client_msg_id"] != "client-1" {
		t.Fatalf("missing metadata headers: %+v", headers)
	}

	withoutSpan := map[string]string{}
	for _, h := range upstreamMessageHeaders(context.Background(), msg) {
		withoutSpan[h.Key] = string(h.Value)
	}
	if _, ok := withoutSpan[kafkax.TraceParentHeader]; ok {
		t.Fatal("no active span should not emit an empty traceparent header")
	}
}
