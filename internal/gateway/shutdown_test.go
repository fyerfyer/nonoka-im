package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/gorilla/websocket"
)

func newShutdownTestHandler(t *testing.T) (*Handler, *metrics.Metrics) {
	t.Helper()
	logger := log.NewStdLogger(io.Discard)
	m := metrics.NewMetrics()
	h := NewHandler(NewManager(logger, m), nil, nil, nil, []byte("secret"),
		HeartbeatConfig{Interval: 30 * time.Second, Timeout: 90 * time.Second}, logger, m)
	return h, m
}

func newShutdownTestServer(t *testing.T) (*WebSocketServer, *metrics.Metrics) {
	t.Helper()
	h, m := newShutdownTestHandler(t)
	return NewWebSocketServer(h, log.NewStdLogger(io.Discard), time.Second, time.Second, nil), m
}

func waitForConnection(t *testing.T, s *WebSocketServer) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.connMu.Lock()
		n := len(s.conns)
		s.connMu.Unlock()
		if n > 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("server did not register the websocket connection")
}

func dialTestServer(t *testing.T, ts *httptest.Server) *websocket.Conn {
	t.Helper()
	url := "ws" + strings.TrimPrefix(ts.URL, "http")
	client, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestWebSocketServerRejectsUpgradeWhileDraining(t *testing.T) {
	s, _ := newShutdownTestServer(t)
	s.Start(context.Background())
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/ws", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	s.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
}

func TestConnectionSendCloseFrameIsIdempotentAndGoingAway(t *testing.T) {
	c := NewConnection(nil, "close-frame", 0, 0, nil)
	var calls atomic.Int32
	var gotType int
	var gotPayload []byte
	c.writeControlFn = func(messageType int, data []byte) error {
		calls.Add(1)
		gotType = messageType
		gotPayload = append([]byte(nil), data...)
		return nil
	}

	c.SendCloseFrame(websocket.CloseGoingAway, "bye")
	c.SendCloseFrame(websocket.CloseGoingAway, "bye again")

	if calls.Load() != 1 {
		t.Fatalf("close frames written = %d, want 1", calls.Load())
	}
	if gotType != websocket.CloseMessage {
		t.Fatalf("control type = %d, want %d", gotType, websocket.CloseMessage)
	}
	if len(gotPayload) < 2 || binary.BigEndian.Uint16(gotPayload[:2]) != websocket.CloseGoingAway {
		t.Fatalf("close payload = %v, want code %d", gotPayload, websocket.CloseGoingAway)
	}
}

func TestWebSocketServerShutdownSendsGoingAwayAndWaits(t *testing.T) {
	s, _ := newShutdownTestServer(t)
	s.Start(context.Background())
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	client := dialTestServer(t, ts)
	waitForConnection(t, s)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- s.Shutdown(ctx) }()

	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err := client.ReadMessage()
	if !websocket.IsCloseError(err, websocket.CloseGoingAway) {
		t.Fatalf("read error = %v, want close code %d", err, websocket.CloseGoingAway)
	}
	_ = client.Close()

	select {
	case err := <-shutdownErr:
		if err != nil {
			t.Fatalf("shutdown returned %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not finish after the client acknowledged the close frame")
	}
	if !s.IsDraining() {
		t.Fatal("server should remain draining after shutdown")
	}
}

func TestWebSocketServerShutdownForcesCloseOnTimeout(t *testing.T) {
	s, m := newShutdownTestServer(t)
	s.Start(context.Background())
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	client := dialTestServer(t, ts)
	waitForConnection(t, s)

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	err := s.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error = %v, want context deadline exceeded", err)
	}
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "nonoka_gateway_shutdown_timeout_total 1") {
		t.Fatalf("shutdown timeout metric missing:\n%s", rec.Body.String())
	}

	// The forced Close must break the socket even though the client never
	// replied to the close frame.
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := client.ReadMessage(); err == nil {
		t.Fatal("client read succeeded after forced shutdown")
	}
}

func TestHandlerShutdownWaitsForAcceptedTasks(t *testing.T) {
	h, _ := newShutdownTestHandler(t)
	h.Start(context.Background())

	started := make(chan struct{})
	release := make(chan struct{})
	h.runReceiptTask(func(context.Context) {
		close(started)
		<-release
	})
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("receipt task did not start")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.Shutdown(ctx) }()

	select {
	case err := <-done:
		t.Fatalf("Shutdown returned before the task finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return after the task finished")
	}

	// No new async task is accepted once draining has begun.
	var ran atomic.Bool
	h.runReceiptTask(func(context.Context) { ran.Store(true) })
	time.Sleep(20 * time.Millisecond)
	if ran.Load() {
		t.Fatal("receipt task accepted after shutdown")
	}
}

func TestHandlerShutdownWaitsForSyncPackets(t *testing.T) {
	h, _ := newShutdownTestHandler(t)
	h.Start(context.Background())

	ctx, ok := h.beginTask() // simulates a synchronous HandlePacket body
	if !ok {
		t.Fatal("handler rejected a task before shutdown")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.Shutdown(shutdownCtx) }()

	select {
	case err := <-done:
		t.Fatalf("Shutdown returned before the synchronous handler finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	h.endTask()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not return after the synchronous handler finished")
	}
	if ctx.Err() == nil {
		t.Fatal("handler base context was not canceled")
	}
}

func TestHandlerDropsPacketsAfterShutdown(t *testing.T) {
	h, _ := newShutdownTestHandler(t)
	h.Start(context.Background())
	h.BeginShutdown()

	c := NewConnection(nil, "after-shutdown", 0, 0, nil)
	c.SetAuthed(1, "dev")
	// Would normally dereference nil services; it must be dropped before dispatch.
	h.HandlePacket(c, &v1.Packet{Cmd: v1.Command_CMD_PUBLISH})
}
