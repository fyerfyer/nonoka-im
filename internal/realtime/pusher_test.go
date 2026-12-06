package realtime

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/fyerfyer/nonoka-im/api/im/v1"

	"github.com/go-kratos/kratos/v2/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type offlineRouter struct{}

func (offlineRouter) ResolveUserNodes(context.Context, []int64) (map[string][]int64, error) {
	return map[string][]int64{}, nil
}
func (offlineRouter) ResolveUserNodesWithNodes(context.Context, []int64, []*GatewayNodeInfo) (map[string][]int64, error) {
	return map[string][]int64{}, nil
}
func (offlineRouter) GetAliveNodes(context.Context) ([]*GatewayNodeInfo, error) {
	return nil, nil
}
func (offlineRouter) GetAliveNodesMap(context.Context) (map[string]*GatewayNodeInfo, error) {
	return map[string]*GatewayNodeInfo{}, nil
}

// Offline users are durable-pull clients, not transient failures. Reporting
// them as failed made MsgWorker enqueue a Redis push retry (with the full
// message body) for every offline group member.
func TestBatchPushWithRoutingDoesNotReportOfflineUsersAsFailed(t *testing.T) {
	pusher, err := NewGatewayPusher([]string{"127.0.0.1:1"}, log.NewStdLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer pusher.Close()
	pusher.SetRouter(offlineRouter{})

	delivered, failed, err := pusher.BatchPushToUsers(context.Background(), []int64{1, 2}, &pb.MessagePush{MsgId: 1, Topic: "grp_x"})
	if err != nil {
		t.Fatalf("batch push: %v", err)
	}
	if delivered != 0 {
		t.Fatalf("delivered = %d, want 0", delivered)
	}
	if len(failed) != 0 {
		t.Fatalf("offline users reported as failed: %v", failed)
	}
}

func TestDynamicConnectionFailureCooldown(t *testing.T) {
	p := &GatewayPusher{
		log:              log.NewHelper(log.NewStdLogger(io.Discard)),
		dynamicConns:     make(map[string]*gatewayConn),
		dynamicFailUntil: make(map[string]time.Time),
	}
	addr := "127.0.0.1:1"
	p.markDynamicFailure(addr)

	start := time.Now()
	_, err := p.getOrCreateDynamicConn(context.Background(), addr)
	if err == nil || !strings.Contains(err.Error(), "cooling down") {
		t.Fatalf("getOrCreateDynamicConn error = %v, want cooldown", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("cooldown path waited %s; it must not dial", elapsed)
	}
}

func startBufconnGateway(t *testing.T) *bufconn.Listener {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return lis
}

func dialBufconn(t *testing.T, lis *bufconn.Listener) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	conn.Connect()
	deadline := time.Now().Add(2 * time.Second)
	for conn.GetState() != connectivity.Ready {
		if time.Now().After(deadline) {
			_ = conn.Close()
			t.Fatalf("bufconn connection state = %s, want READY", conn.GetState())
		}
		time.Sleep(time.Millisecond)
	}
	return conn
}

func TestDynamicConnGCReapsStaleNotReadyAndKeepsActive(t *testing.T) {
	lis := startBufconnGateway(t)
	active := dialBufconn(t, lis)
	stale := dialBufconn(t, lis)
	notReady, err := grpc.NewClient("127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("create idle connection: %v", err)
	}

	now := time.Now()
	p := &GatewayPusher{
		dynamicConns: map[string]*gatewayConn{
			"active":   {addr: "active", conn: active, createdAt: now},
			"stale":    {addr: "stale", conn: stale, createdAt: now.Add(-2 * maxDynamicConnAge)},
			"notready": {addr: "notready", conn: notReady, createdAt: now},
		},
		dynamicFailUntil: map[string]time.Time{
			"expired": now.Add(-time.Second),
			"live":    now.Add(time.Hour),
		},
		dynamicGCInterval: 5 * time.Millisecond,
	}
	p.startDynamicConnGC()

	deadline := time.Now().Add(2 * time.Second)
	for {
		p.dynamicMu.RLock()
		_, hasStale := p.dynamicConns["stale"]
		_, hasNotReady := p.dynamicConns["notready"]
		_, hasActive := p.dynamicConns["active"]
		_, hasExpired := p.dynamicFailUntil["expired"]
		_, hasLive := p.dynamicFailUntil["live"]
		p.dynamicMu.RUnlock()
		if !hasStale && !hasNotReady && !hasExpired {
			if !hasActive {
				t.Fatal("active dynamic connection was reaped")
			}
			if !hasLive {
				t.Fatal("unexpired cooldown was removed")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("GC did not reap stale conns: stale=%v notready=%v expiredCooldown=%v",
				hasStale, hasNotReady, hasExpired)
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := p.Close(); err != nil {
		t.Fatalf("close pusher: %v", err)
	}
	select {
	case <-p.gcDoneCh:
	case <-time.After(time.Second):
		t.Fatal("GC goroutine did not stop on Close")
	}
	// Close must stay safe when called more than once.
	if err := p.Close(); err != nil {
		t.Fatalf("second close pusher: %v", err)
	}
}
