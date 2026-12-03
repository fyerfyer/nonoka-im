package gateway

import "testing"

func TestQueueBudgetReserveAndRelease(t *testing.T) {
	b := newQueueBudget(10)
	if !b.Reserve(6) || !b.Reserve(4) {
		t.Fatal("expected budget reservations to succeed")
	}
	if b.Reserve(1) {
		t.Fatal("expected over-budget reservation to fail")
	}
	b.Release(4)
	if !b.Reserve(2) {
		t.Fatal("expected released bytes to be reusable")
	}
	if b.Used() != 8 {
		t.Fatalf("used=%d want 8", b.Used())
	}
	b.Release(100)
	if b.Used() != 0 {
		t.Fatalf("used=%d want 0 after over-release clamp", b.Used())
	}
}
