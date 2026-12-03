package kafka

import (
	"context"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/messaging"

	segmentio "github.com/segmentio/kafka-go"
)

type recordingWriter struct {
	keys [][]byte
}

func (w *recordingWriter) Publish(_ context.Context, key, _ []byte, _ ...segmentio.Header) error {
	w.keys = append(w.keys, append([]byte(nil), key...))
	return nil
}

func (w *recordingWriter) Close() error { return nil }

// TestPublisherKeysAgentEventsByTopic locks in per-conversation ordering.
// Keying by event ID would distribute one hot topic across partitions and let
// two triggers for the same conversation dispatch out of order.
func TestPublisherKeysAgentEventsByTopic(t *testing.T) {
	writer := &recordingWriter{}
	p := &Publisher{publisher: writer}
	ctx := context.Background()
	for _, e := range []messaging.MessageEvent{
		{SchemaVersion: messaging.SchemaVersion, EventID: "evt-1", Topic: "p2p_1_2"},
		{SchemaVersion: messaging.SchemaVersion, EventID: "evt-2", Topic: "p2p_1_2"},
		{SchemaVersion: messaging.SchemaVersion, EventID: "evt-3", Topic: "grp_abc"},
	} {
		if err := p.Publish(ctx, e); err != nil {
			t.Fatalf("publish %s: %v", e.EventID, err)
		}
	}
	if len(writer.keys) != 3 {
		t.Fatalf("published %d messages, want 3", len(writer.keys))
	}
	if string(writer.keys[0]) != "p2p_1_2" || string(writer.keys[1]) != "p2p_1_2" {
		t.Fatalf("same conversation used different keys: %q, %q", writer.keys[0], writer.keys[1])
	}
	if string(writer.keys[2]) != "grp_abc" {
		t.Fatalf("group key = %q, want grp_abc", writer.keys[2])
	}
}

func TestPublisherFallsBackToEventIDWithoutTopic(t *testing.T) {
	writer := &recordingWriter{}
	p := &Publisher{publisher: writer}
	if err := p.Publish(context.Background(), messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-only"}); err != nil {
		t.Fatal(err)
	}
	if got := string(writer.keys[0]); got != "evt-only" {
		t.Fatalf("fallback key = %q, want evt-only", got)
	}
}
