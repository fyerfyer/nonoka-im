package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/metrics"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/redis/go-redis/v9"
)

func newAuthTestHandler(t *testing.T, maxDevices int) (*Handler, *SessionManager, *metrics.Metrics) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	logger := log.NewStdLogger(io.Discard)
	m := metrics.NewMetrics()
	sessions := NewSessionManager(client, "gateway-a")
	h := NewHandler(NewManager(logger, m), sessions, nil, nil, []byte("secret"),
		HeartbeatConfig{Interval: 30 * time.Second, Timeout: 90 * time.Second}, logger, m)
	h.SetMaxDevicesPerUser(maxDevices)
	return h, sessions, m
}

func authPacket(seq uint64, token, deviceID string) *v1.Packet {
	return &v1.Packet{
		Cmd: v1.Command_CMD_AUTH,
		Seq: seq,
		Payload: &v1.Packet_AuthReq{AuthReq: &v1.AuthRequest{
			Token: token, DeviceId: deviceID,
		}},
	}
}

func TestValidDeviceID(t *testing.T) {
	valid := []string{"default", "dev-1", "web_2", "ios:17.2", strings.Repeat("a", 128)}
	for _, id := range valid {
		if !validDeviceID(id) {
			t.Fatalf("device_id %q should be valid", id)
		}
	}
	invalid := []string{"", "has space", "bad/slash", "emoji-😀", strings.Repeat("a", 129), "line\nbreak"}
	for _, id := range invalid {
		if validDeviceID(id) {
			t.Fatalf("device_id %q should be invalid", id)
		}
	}
}

func TestHandleAuthEnforcesGlobalDeviceCap(t *testing.T) {
	h, sessions, m := newAuthTestHandler(t, 2)
	ctx := context.Background()
	token := testJWT(t, "secret", 1)

	c1 := NewConnection(nil, "cap-conn-1", 0, 0, nil)
	h.handleAuth(ctx, c1, authPacket(1, token, "dev-1"))
	if c1.State() != ConnStateAuthed {
		t.Fatalf("first device state = %v, want authed", c1.State())
	}

	c2 := NewConnection(nil, "cap-conn-2", 0, 0, nil)
	h.handleAuth(ctx, c2, authPacket(2, token, "dev-2"))
	if c2.State() != ConnStateAuthed {
		t.Fatalf("second device state = %v, want authed", c2.State())
	}

	c3 := NewConnection(nil, "cap-conn-3", 0, 0, nil)
	h.handleAuth(ctx, c3, authPacket(3, token, "dev-3"))
	if c3.State() != ConnStateClosed {
		t.Fatalf("third device state = %v, want closed", c3.State())
	}
	if pkt := readControlPacket(t, c3); pkt.GetError() == nil || pkt.GetError().GetCode() != errCodeTooManyDevices {
		t.Fatalf("third device error = %v, want code %d", pkt.GetError(), errCodeTooManyDevices)
	}
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), `reason="device_limit"`) {
		t.Fatalf("device-limit metric missing:\n%s", rec.Body.String())
	}

	// Re-authenticating an existing device is allowed at the cap and replaces
	// the older local socket.
	c4 := NewConnection(nil, "cap-conn-4", 0, 0, nil)
	h.handleAuth(ctx, c4, authPacket(4, token, "dev-1"))
	if c4.State() != ConnStateAuthed {
		t.Fatalf("same-device reconnect state = %v, want authed", c4.State())
	}
	if c1.State() != ConnStateClosed {
		t.Fatal("older connection for the same device should be replaced")
	}
	devices, err := sessions.GetDevices(ctx, 1)
	if err != nil {
		t.Fatalf("get devices: %v", err)
	}
	if len(devices) != 2 {
		t.Fatalf("device count = %d, want 2", len(devices))
	}
}

func TestHandleAuthRejectsInvalidDeviceID(t *testing.T) {
	h, _, _ := newAuthTestHandler(t, 8)
	c := NewConnection(nil, "invalid-device", 0, 0, nil)
	h.handleAuth(context.Background(), c, authPacket(1, testJWT(t, "secret", 1), "bad device!"))

	if c.State() != ConnStateConnected {
		t.Fatalf("state = %v, want still connected for retry", c.State())
	}
	if pkt := readControlPacket(t, c); pkt.GetError() == nil || pkt.GetError().GetCode() != 4001 {
		t.Fatalf("error = %v, want code 4001", pkt.GetError())
	}
}

func TestHandleAuthFailsClosedWhenSessionStoreIsUnavailable(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{
		Addr: mr.Addr(), MaxRetries: -1, DialTimeout: 100 * time.Millisecond,
	})
	t.Cleanup(func() { _ = client.Close() })
	logger := log.NewStdLogger(io.Discard)
	m := metrics.NewMetrics()
	h := NewHandler(NewManager(logger, m), NewSessionManager(client, "gateway-a"), nil, nil, []byte("secret"),
		HeartbeatConfig{Interval: 30 * time.Second, Timeout: 90 * time.Second}, logger, m)
	h.SetMaxDevicesPerUser(1)
	mr.Close()

	c := NewConnection(nil, "fail-closed", 0, 0, nil)
	h.handleAuth(context.Background(), c, authPacket(1, testJWT(t, "secret", 1), "dev-1"))
	if c.State() != ConnStateClosed {
		t.Fatalf("state = %v, want closed when the session route cannot be written", c.State())
	}
}

// closeOnSetSessionClient closes the connection while the SetSession Lua
// script is in flight, simulating an auth timeout or peer close that lands
// between the connection auth and the Redis route write.
type closeOnSetSessionClient struct {
	redis.UniversalClient
	conn *Connection
	once sync.Once
}

func (c *closeOnSetSessionClient) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	if strings.Contains(script, "redis.call('set'") {
		c.once.Do(func() { c.conn.Close() })
	}
	return c.UniversalClient.Eval(ctx, script, keys, args...)
}

func TestHandleAuthRemovesSessionRouteWhenConnectionClosesDuringSetSession(t *testing.T) {
	mr := miniredis.RunT(t)
	base := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = base.Close() })

	logger := log.NewStdLogger(io.Discard)
	m := metrics.NewMetrics()
	manager := NewManager(logger, m)
	c := NewConnection(nil, "close-during-set", 0, 0, func(closed *Connection) {
		manager.Remove(closed)
	})
	sessions := NewSessionManager(&closeOnSetSessionClient{
		UniversalClient: base,
		conn:            c,
	}, "gateway-a")
	h := NewHandler(manager, sessions, nil, nil, []byte("secret"),
		HeartbeatConfig{Interval: 30 * time.Second, Timeout: 90 * time.Second}, logger, m)
	h.SetMaxDevicesPerUser(0)

	h.handleAuth(context.Background(), c, authPacket(1, testJWT(t, "secret", 1), "dev-1"))

	if c.State() != ConnStateClosed {
		t.Fatalf("state = %v, want closed connection", c.State())
	}
	devices, err := sessions.GetDevices(context.Background(), 1)
	if err != nil {
		t.Fatalf("GetDevices: %v", err)
	}
	if len(devices) != 0 {
		t.Fatalf("device routes = %v, want none for a closed connection", devices)
	}
	if _, err := sessions.GetSession(context.Background(), 1); err != redis.Nil {
		t.Fatalf("GetSession err = %v, want redis.Nil (route removed)", err)
	}
	if got := manager.Count(); got != 0 {
		t.Fatalf("manager connections = %d, want 0", got)
	}
}
