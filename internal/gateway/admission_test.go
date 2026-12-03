package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"

	"github.com/go-kratos/kratos/v2/log"
	jwt5 "github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"
)

func testJWT(t *testing.T, secret string, userID int64) string {
	t.Helper()
	token, err := jwt5.NewWithClaims(jwt5.SigningMethodHS256, jwt5.MapClaims{
		"user_id": userID,
		"exp":     time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(secret))
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return token
}

func waitForNoConnections(t *testing.T, s *WebSocketServer) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.connMu.Lock()
		n := len(s.conns)
		s.connMu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("server still tracks connections")
}

func TestConnectionPushedHighWaterMarkAndCanonicalMsgID(t *testing.T) {
	c := NewConnection(nil, "pushed-state", 0, 0, nil)
	if c.IsKnownPushedSeq("grp_team", 5) {
		t.Fatal("fresh connection must not know any pushed seq")
	}
	c.MarkPushedMessages("grp_team", []*v1.MessagePush{
		{MsgId: 101, Topic: "grp_team", TopicSeq: 5},
		{MsgId: 102, Topic: "grp_team", TopicSeq: 6},
	})
	if !c.KnowsTopic("grp_team") {
		t.Fatal("pushed group topic was not recorded")
	}
	if !c.IsKnownPushedSeq("grp_team", 5) || !c.IsKnownPushedSeq("grp_team", 6) {
		t.Fatal("pushed seqs should be known")
	}
	if c.IsKnownPushedSeq("grp_team", 7) {
		t.Fatal("seq above the high-water mark must be rejected")
	}
	if c.IsKnownPushedSeq("grp_team", 0) {
		t.Fatal("seq 0 must never be plausible")
	}
	if id, ok := c.PushedMsgID("grp_team", 6); !ok || id != 102 {
		t.Fatalf("canonical msg_id = %d, %v; want 102, true", id, ok)
	}
	if _, ok := c.PushedMsgID("grp_team", 7); ok {
		t.Fatal("unknown seq must not resolve a msg_id")
	}

	// P2P topics are deliberately not tracked: their ACKs validate against
	// storage instead of the connection high-water mark.
	c.MarkPushedMessages("p2p_1_2", []*v1.MessagePush{{MsgId: 1, Topic: "p2p_1_2", TopicSeq: 1}})
	if c.IsKnownPushedSeq("p2p_1_2", 1) {
		t.Fatal("P2P topics must not enter the group pushed tracker")
	}
}

func TestConnectionMarkKnownSeqFromPull(t *testing.T) {
	c := NewConnection(nil, "pulled-state", 0, 0, nil)
	c.MarkKnownSeq("grp_team", 12)
	if !c.IsKnownPushedSeq("grp_team", 12) || c.IsKnownPushedSeq("grp_team", 13) {
		t.Fatal("pulled seq should raise the high-water mark exactly")
	}
}

func TestAuthTimerClosesUnauthenticatedConnection(t *testing.T) {
	c := NewConnection(nil, "auth-timeout", 0, 0, nil)
	closed := make(chan struct{})
	c.StartAuthTimer(30*time.Millisecond, func() {
		if c.FailIfUnauthenticated(1008, "timeout") {
			close(closed)
		}
	})
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("auth timeout did not fire")
	}
	if c.State() != ConnStateClosed {
		t.Fatalf("state = %v, want closed", c.State())
	}
	// A late auth must not resurrect a timed-out connection.
	if c.SetAuthed(1, "dev") {
		t.Fatal("SetAuthed succeeded after auth timeout")
	}
}

func TestAuthTimerCancelledByAuthentication(t *testing.T) {
	c := NewConnection(nil, "auth-in-time", 0, 0, nil)
	fired := make(chan struct{}, 1)
	c.StartAuthTimer(30*time.Millisecond, func() {
		fired <- struct{}{}
	})
	if !c.SetAuthed(1, "dev") {
		t.Fatal("SetAuthed before timeout failed")
	}
	select {
	case <-fired:
		t.Fatal("auth timeout fired after successful authentication")
	case <-time.After(100 * time.Millisecond):
	}
	if c.State() != ConnStateAuthed {
		t.Fatalf("state = %v, want authed", c.State())
	}
	if c.FailIfUnauthenticated(1008, "late") {
		t.Fatal("FailIfUnauthenticated closed an authenticated connection")
	}
}

func TestWebSocketServerRejectsAtTotalConnectionCap(t *testing.T) {
	s, m := newShutdownTestServer(t)
	s.SetAdmissionLimits(1, 5*time.Second)
	s.Start(context.Background())

	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http")

	first := dialTestServer(t, ts)
	waitForConnection(t, s)

	_, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err == nil {
		t.Fatal("second connection should be rejected at the cap")
	}
	if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("rejection status = %d, want %d", status, http.StatusServiceUnavailable)
	}
	_ = resp.Body.Close()

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), `reason="total_connections"`) {
		t.Fatalf("total-connection rejection metric missing:\n%s", rec.Body.String())
	}

	_ = first.Close()
	waitForNoConnections(t, s)

	third, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("connection after a slot freed: %v", err)
	}
	_ = third.Close()
}

func TestWebSocketServerClosesUnauthenticatedAfterAuthTimeout(t *testing.T) {
	s, m := newShutdownTestServer(t)
	s.SetAdmissionLimits(10, 100*time.Millisecond)
	s.Start(context.Background())

	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	client := dialTestServer(t, ts)
	waitForConnection(t, s)

	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := client.ReadMessage(); !websocket.IsCloseError(err, websocket.ClosePolicyViolation) {
		t.Fatalf("read error = %v, want close code %d", err, websocket.ClosePolicyViolation)
	}

	// The server writes the close frame before incrementing the metric, so
	// poll briefly instead of asserting immediately after the client read.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rec := httptest.NewRecorder()
		m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if strings.Contains(rec.Body.String(), `reason="auth_timeout"`) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("auth-timeout rejection metric missing")
}

func TestWebSocketServerAuthTimeoutKeepsAuthenticatedSocket(t *testing.T) {
	s, _ := newShutdownTestServer(t)
	s.SetAdmissionLimits(10, 100*time.Millisecond)
	s.Start(context.Background())

	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	client := dialTestServer(t, ts)
	waitForConnection(t, s)

	authData, err := proto.Marshal(&v1.Packet{
		Cmd: v1.Command_CMD_AUTH,
		Seq: 1,
		Payload: &v1.Packet_AuthReq{AuthReq: &v1.AuthRequest{
			Token: testJWT(t, "secret", 7), DeviceId: "dev-timeout",
		}},
	})
	if err != nil {
		t.Fatalf("marshal auth: %v", err)
	}
	if err := client.WriteMessage(websocket.BinaryMessage, authData); err != nil {
		t.Fatalf("write auth: %v", err)
	}
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, data, err := client.ReadMessage()
	if err != nil {
		t.Fatalf("read auth response: %v", err)
	}
	var authResp v1.Packet
	if err := proto.Unmarshal(data, &authResp); err != nil {
		t.Fatalf("unmarshal auth response: %v", err)
	}
	if authResp.GetAuthResp() == nil || !authResp.GetAuthResp().GetSuccess() {
		t.Fatalf("auth response = %v, want success", &authResp)
	}

	// Wait past the timeout; the timer must have been cancelled.
	time.Sleep(250 * time.Millisecond)
	heartbeat, _ := proto.Marshal(&v1.Packet{Cmd: v1.Command_CMD_HEARTBEAT, Seq: 2})
	if err := client.WriteMessage(websocket.BinaryMessage, heartbeat); err != nil {
		t.Fatalf("write heartbeat after auth timeout window: %v", err)
	}
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := client.ReadMessage(); err != nil {
		t.Fatalf("authenticated socket was closed by the auth timeout: %v", err)
	}
}

func TestManagerCloseByConnIDClosesReplacedSocket(t *testing.T) {
	m := NewManager(log.DefaultLogger)
	c := NewConnection(nil, "old-conn", 0, 0, nil)
	c.SetAuthed(42, "dev-1")
	m.Add(c)
	if !m.CloseByConnID("old-conn") {
		t.Fatal("expected CloseByConnID to find the local socket")
	}
	if c.State() != ConnStateClosed {
		t.Fatalf("state=%v want closed", c.State())
	}
}
