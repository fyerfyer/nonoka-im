package gateway

import (
	"sync"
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

func TestWriteLoopHoldsBudgetUntilWriteCompletes(t *testing.T) {
	b := newQueueBudget(1024)
	c := newBudgetTestConnection(t, b)
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	c.writeFn = func([]byte) error {
		startOnce.Do(func() { close(started) })
		<-release
		return nil
	}
	go c.writeLoop()

	payload := []byte("payload")
	if err := c.SendRawBytes(payload); err != nil {
		t.Fatalf("send: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("writeLoop did not start writing")
	}
	if got, want := b.Used(), int64(len(payload)); got != want {
		t.Fatalf("budget used=%d while write blocked, want %d", got, want)
	}

	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for b.Used() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := b.Used(); got != 0 {
		t.Fatalf("budget used=%d after write completed, want 0", got)
	}
}

func TestSlowWriterCannotExceedProcessBudget(t *testing.T) {
	payload := []byte("0123456789")
	b := newQueueBudget(int64(len(payload)))
	c := newBudgetTestConnection(t, b)
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	c.writeFn = func([]byte) error {
		startOnce.Do(func() { close(started) })
		<-release
		return nil
	}
	go c.writeLoop()

	if err := c.SendRawBytes(payload); err != nil {
		t.Fatalf("send first frame: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("writeLoop did not start writing")
	}

	// The first frame is no longer queued but is still blocked in
	// WriteMessage, so it must keep its budget reservation. A second frame
	// would exceed the process budget and must be rejected.
	if err := c.SendRawBytes([]byte("x")); err != ErrSendChannelFull {
		t.Fatalf("second send err=%v, want ErrSendChannelFull", err)
	}
	close(release)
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
