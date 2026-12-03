package app

import (
	"testing"
	"time"
)

func TestOutboxPublishAge(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)

	age, ok := outboxPublishAge(now.Add(-250*time.Millisecond), now)
	if !ok || age != 250*time.Millisecond {
		t.Fatalf("outboxPublishAge() = %v, %v; want 250ms, true", age, ok)
	}

	if _, ok := outboxPublishAge(time.Time{}, now); ok {
		t.Fatal("zero created_at must not produce a sample")
	}
	if _, ok := outboxPublishAge(now.Add(time.Second), now); ok {
		t.Fatal("future created_at must not produce a sample")
	}
}
