package worker

import (
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/messaging"
)

func TestTriggerEventAge(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)

	age, ok := triggerEventAge(messaging.MessageEvent{Timestamp: now.Add(-2 * time.Second).Unix()}, now)
	if !ok || age != 2*time.Second {
		t.Fatalf("triggerEventAge() = %v, %v; want 2s, true", age, ok)
	}

	if _, ok := triggerEventAge(messaging.MessageEvent{}, now); ok {
		t.Fatal("missing timestamp must not produce a sample")
	}
	if _, ok := triggerEventAge(messaging.MessageEvent{Timestamp: now.Add(time.Second).Unix()}, now); ok {
		t.Fatal("future timestamp must not produce a sample")
	}
}
