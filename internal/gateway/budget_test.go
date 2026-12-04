package gateway

import (
	"testing"
	"time"
)

func newBudgetTestConnection(t *testing.T, budget *queueBudget) *Connection {
	t.Helper()
	c := NewConnection(nil, "budget-test", 0, 0, nil)
	c.sendCh = make(chan []byte, 1)
	c.SetQueueBudget(budget)
	t.Cleanup(c.Close)
	return c
}

func TestTimeoutSendReservesAndReleasesBudget(t *testing.T) {
	b := newQueueBudget(1024)
	c := newBudgetTestConnection(t, b)

	if err := c.SendRawBytes([]byte("first")); err != nil {
		t.Fatalf("queue first: %v", err)
	}
	if got, want := b.Used(), int64(len("first")); got != want {
		t.Fatalf("budget used=%d want %d", got, want)
	}

	// The lane is full, so the timeout path must reserve, fail, and release.
	if err := c.SendRawBytesWithTimeout([]byte("second"), 20*time.Millisecond); err != ErrSendChannelFull {
		t.Fatalf("second send err=%v want ErrSendChannelFull", err)
	}
	if got, want := b.Used(), int64(len("first")); got != want {
		t.Fatalf("budget used=%d want %d after timeout", got, want)
	}
}

func TestCloseWaitsForInflightTimeoutSender(t *testing.T) {
	b := newQueueBudget(1024)
	c := newBudgetTestConnection(t, b)

	if err := c.SendRawBytes([]byte("first")); err != nil {
		t.Fatalf("queue first: %v", err)
	}
	sendDone := make(chan error, 1)
	go func() {
		sendDone <- c.SendRawBytesWithTimeout([]byte("second"), 5*time.Second)
	}()
	// Give the sender time to reserve and block on the full lane.
	time.Sleep(20 * time.Millisecond)

	closeDone := make(chan struct{})
	go func() {
		c.Close()
		close(closeDone)
	}()

	select {
	case err := <-sendDone:
		if err != ErrConnectionClosed {
			t.Fatalf("inflight send err=%v want ErrConnectionClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("inflight sender was not released by close")
	}
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close blocked on an inflight sender")
	}
	if got := b.Used(); got != 0 {
		t.Fatalf("budget used=%d want 0 after close", got)
	}
}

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
