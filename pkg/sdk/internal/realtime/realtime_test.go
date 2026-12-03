package realtime

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type staticTokenSource string

func (s staticTokenSource) Token(context.Context) (string, error) { return string(s), nil }

func TestDisconnectKeepsSubscriptionsWhenAutoReconnectDisabled(t *testing.T) {
	client := New(Config{DisableAutoReconnect: true}, nil, nil)
	events, cancel := client.Subscribe()
	defer cancel()

	conn := &websocket.Conn{}
	client.mu.Lock()
	client.ws = conn
	client.authed = true
	client.mu.Unlock()

	client.handleDisconnect(conn, errors.New("network down"))

	select {
	case event := <-events:
		if event.Type != EventDisconnected {
			t.Fatalf("event type = %d, want disconnected", event.Type)
		}
	case <-time.After(time.Second):
		t.Fatal("did not receive disconnected event")
	}

	select {
	case _, ok := <-events:
		if !ok {
			t.Fatal("subscription was closed on a manual-reconnect-capable disconnect")
		}
	default:
	}
	if client.State() == "closed" {
		t.Fatal("disconnect marked the client permanently closed")
	}
}

func TestJitterDelayPreservesLowerBound(t *testing.T) {
	const delay = 100 * time.Millisecond
	for i := 0; i < 100; i++ {
		got := jitterDelay(delay)
		if got < delay/2 || got > delay {
			t.Fatalf("jitter = %s, want [%s,%s]", got, delay/2, delay)
		}
	}
}

func TestConnectRotatesGatewaysAndFallsBack(t *testing.T) {
	urls := []string{"ws://gw-a", "ws://gw-b", "ws://gw-c"}
	client := New(Config{GatewayURLs: urls, DisableAutoReconnect: true}, staticTokenSource("token"), nil)

	var (
		mu       sync.Mutex
		attempts []string
	)
	client.dialFn = func(_ context.Context, gatewayURL string, _ http.Header) (*websocket.Conn, *http.Response, error) {
		mu.Lock()
		attempts = append(attempts, gatewayURL)
		mu.Unlock()
		return nil, nil, errors.New("dial failed")
	}

	for attempt := 0; attempt < 3; attempt++ {
		if err := client.connect(context.Background()); err == nil {
			t.Fatalf("attempt %d: connect succeeded with a failing dialer", attempt)
		}
	}

	want := []string{
		// First attempt starts at index 0 and still falls through the list.
		"ws://gw-a", "ws://gw-b", "ws://gw-c",
		// Subsequent attempts start one further along and wrap.
		"ws://gw-b", "ws://gw-c", "ws://gw-a",
		"ws://gw-c", "ws://gw-a", "ws://gw-b",
	}
	if !slices.Equal(attempts, want) {
		t.Fatalf("dial order = %v, want %v", attempts, want)
	}
}

func TestRotateGatewayURLs(t *testing.T) {
	urls := []string{"a", "", "b", "c"}
	cases := []struct {
		cursor int
		want   []string
	}{
		{0, []string{"a", "b", "c"}},
		{1, []string{"b", "c", "a"}},
		{2, []string{"c", "a", "b"}},
		{3, []string{"a", "b", "c"}},
	}
	for _, tc := range cases {
		if got := rotateGatewayURLs(urls, tc.cursor); !slices.Equal(got, tc.want) {
			t.Fatalf("rotateGatewayURLs(cursor=%d) = %v, want %v", tc.cursor, got, tc.want)
		}
	}
	if got := rotateGatewayURLs([]string{"", ""}, 1); got != nil {
		t.Fatalf("rotateGatewayURLs with no usable URLs = %v, want nil", got)
	}
}

func TestAdvanceGatewayCursor(t *testing.T) {
	cases := []struct {
		name   string
		cursor int
		total  int
		want   int
	}{
		{name: "next attempt starts one further", cursor: 0, total: 3, want: 1},
		{name: "monotonic cursor", cursor: 5, total: 3, want: 6},
		{name: "single gateway", cursor: 2, total: 1, want: 3},
		{name: "no gateways", cursor: 7, total: 0, want: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := advanceGatewayCursor(tc.cursor, tc.total); got != tc.want {
				t.Fatalf("advanceGatewayCursor(%d, %d) = %d, want %d",
					tc.cursor, tc.total, got, tc.want)
			}
		})
	}
}

func TestStaleReconnectTimerCannotDialAfterManualConnect(t *testing.T) {
	client := New(Config{
		GatewayURLs:          []string{"ws://gw"},
		ReconnectInterval:    10 * time.Millisecond,
		MaxReconnectDelay:    10 * time.Millisecond,
		MaxReconnectAttempts: 10,
	}, staticTokenSource("token"), nil)
	var dials atomic.Int32
	client.dialFn = func(context.Context, string, http.Header) (*websocket.Conn, *http.Response, error) {
		dials.Add(1)
		return nil, nil, errors.New("dial failed")
	}

	// Hold connectMu so the reconnect timer fires and blocks before dialing.
	client.connectMu.Lock()
	client.scheduleReconnect()
	time.Sleep(40 * time.Millisecond)

	// Simulate a manual Connect that finishes successfully while the timer
	// callback is waiting for connectMu.
	client.mu.Lock()
	client.ws = &websocket.Conn{}
	client.authed = true
	client.mu.Unlock()
	client.markConnected()
	client.connectMu.Unlock()

	time.Sleep(50 * time.Millisecond)
	if got := dials.Load(); got != 0 {
		t.Fatalf("stale reconnect dialed %d times after manual connect", got)
	}
	client.mu.Lock()
	timer := client.timer
	client.mu.Unlock()
	if timer != nil {
		t.Fatal("manual connect left a reconnect timer armed")
	}
}

func TestDialTimeoutBoundsHandshake(t *testing.T) {
	client := New(Config{
		GatewayURLs:          []string{"ws://gw"},
		DialTimeout:          20 * time.Millisecond,
		DisableAutoReconnect: true,
	}, staticTokenSource("token"), nil)
	client.dialFn = func(ctx context.Context, _ string, _ http.Header) (*websocket.Conn, *http.Response, error) {
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}

	started := time.Now()
	err := client.Connect(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Connect error = %v, want deadline exceeded", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("dial timeout took %v, want ~20ms", elapsed)
	}
}

func TestCloseCancelsReconnectDial(t *testing.T) {
	client := New(Config{
		GatewayURLs:          []string{"ws://gw"},
		ReconnectInterval:    5 * time.Millisecond,
		MaxReconnectDelay:    5 * time.Millisecond,
		MaxReconnectAttempts: 10,
	}, staticTokenSource("token"), nil)
	started := make(chan struct{})
	dialResult := make(chan error, 1)
	var once sync.Once
	client.dialFn = func(ctx context.Context, _ string, _ http.Header) (*websocket.Conn, *http.Response, error) {
		once.Do(func() { close(started) })
		<-ctx.Done()
		dialResult <- ctx.Err()
		return nil, nil, ctx.Err()
	}

	client.scheduleReconnect()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("reconnect never started dialing")
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	select {
	case err := <-dialResult:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("reconnect dial error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel the reconnect dial")
	}
}
