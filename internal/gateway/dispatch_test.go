package gateway

import (
	"context"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pb "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/conf"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/redis/go-redis/v9"
)

func testLogger() log.Logger {
	return log.NewStdLogger(io.Discard)
}

func TestDedupeGatewayURLsKeepsSelectedFirst(t *testing.T) {
	nodes := []*GatewayNode{
		{NodeID: "a", URL: "ws://a/ws"},
		{NodeID: "b", URL: "ws://b/ws"},
		{NodeID: "a-dup", URL: "ws://a/ws"},
		{NodeID: "empty", URL: ""},
	}
	got := dedupeGatewayURLs("ws://b/ws", nodes)
	want := []string{"ws://b/ws", "ws://a/ws"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("urls = %v, want %v", got, want)
	}
}

func TestDedupeGatewayURLsPreservesEmptySelectedURL(t *testing.T) {
	nodes := []*GatewayNode{
		{NodeID: "a", URL: "ws://a/ws"},
		{NodeID: "empty", URL: ""},
	}
	got := dedupeGatewayURLs("", nodes)
	want := []string{"", "ws://a/ws"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("urls = %v, want %v", got, want)
	}

	if got := dedupeGatewayURLs("", nil); !reflect.DeepEqual(got, []string{""}) {
		t.Fatalf("urls = %v, want [\"\"]", got)
	}
}

func TestBuildLocalNodePrefersEnvironmentAddress(t *testing.T) {
	t.Setenv("GATEWAY_NODE_ID", "node-1")
	t.Setenv("GATEWAY_WS_ADDR", "ws://env-gateway/ws")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "node-1", GatewayUrl: "ws://static-gateway/ws"},
	}}

	node := buildLocalNode(dispatch, "node-1")
	if node.NodeID != "node-1" || node.URL != "ws://env-gateway/ws" {
		t.Fatalf("local node = %+v", node)
	}
}

func TestBuildLocalNodeFallsBackToStaticNode(t *testing.T) {
	t.Setenv("GATEWAY_NODE_ID", "node-1")
	t.Setenv("GATEWAY_WS_ADDR", "")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "node-2", GatewayUrl: "ws://other/ws"},
		{NodeId: "node-1", GatewayUrl: "ws://static-gateway/ws"},
	}}

	node := buildLocalNode(dispatch, "node-1")
	if node.URL != "ws://static-gateway/ws" {
		t.Fatalf("local node = %+v", node)
	}
}

func TestBuildLocalNodeUsesResolvedNodeIDOverEnvironment(t *testing.T) {
	// -node-id wins over the env default because main resolves it before DI.
	t.Setenv("GATEWAY_NODE_ID", "env-node")
	t.Setenv("GATEWAY_WS_ADDR", "")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "env-node", GatewayUrl: "ws://env-gateway/ws"},
		{NodeId: "flag-node", GatewayUrl: "ws://flag-gateway/ws"},
	}}

	node := buildLocalNode(dispatch, "flag-node")
	if node.NodeID != "flag-node" || node.URL != "ws://flag-gateway/ws" {
		t.Fatalf("local node = %+v, want resolved flag-node", node)
	}
}

func TestBuildLocalNodeFallsBackToResolvedNodeIDWhenEmpty(t *testing.T) {
	t.Setenv("GATEWAY_NODE_ID", "")
	t.Setenv("GATEWAY_WS_ADDR", "")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "env-node", GatewayUrl: "ws://env-gateway/ws"},
	}}

	node := buildLocalNode(dispatch, "resolved-node")
	if node.NodeID != "resolved-node" {
		t.Fatalf("local node = %+v, want resolved-node", node)
	}
	if node.URL != "ws://env-gateway/ws" {
		t.Fatalf("local node URL = %q, want first static gateway", node.URL)
	}
}

func TestBuildStaticNodesDedupesAndSkipsEmpty(t *testing.T) {
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "a", GatewayUrl: " ws://a/ws "},
		nil,
		{NodeId: "b", GatewayUrl: "ws://b/ws"},
		{NodeId: "a-dup", GatewayUrl: "ws://a/ws"},
		{NodeId: "empty", GatewayUrl: "   "},
	}}

	got := buildStaticNodes(dispatch)
	want := []*GatewayNode{
		{NodeID: "a", URL: "ws://a/ws"},
		{NodeID: "b", URL: "ws://b/ws"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("static nodes = %+v, want %+v", got, want)
	}
}

func TestDispatchServiceUsesResolvedNodeID(t *testing.T) {
	// The heartbeat registry would register "flag-node"; dispatch must use the
	// same ID even when only -node-id (not GATEWAY_NODE_ID) was set.
	t.Setenv("GATEWAY_NODE_ID", "env-node")
	t.Setenv("GATEWAY_WS_ADDR", "")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "env-node", GatewayUrl: "ws://env-gateway/ws"},
		{NodeId: "flag-node", GatewayUrl: "ws://flag-gateway/ws"},
	}}

	svc := NewDispatchService(nil, dispatch, "flag-node", testLogger())
	reply, err := svc.Gateway(context.Background(), &pb.GetGatewayRequest{})
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if reply.GatewayUrl != "ws://flag-gateway/ws" {
		t.Fatalf("gateway URL = %q, want flag-node URL", reply.GatewayUrl)
	}
	// The local URL is in the static list, so it must be first.
	wantURLs := []string{"ws://flag-gateway/ws", "ws://env-gateway/ws"}
	if !reflect.DeepEqual(reply.GatewayUrls, wantURLs) {
		t.Fatalf("gateway URLs = %v, want %v", reply.GatewayUrls, wantURLs)
	}
}

func TestDispatchServiceKeepsEnvironmentNodeIDBehavior(t *testing.T) {
	t.Setenv("GATEWAY_NODE_ID", "env-node")
	t.Setenv("GATEWAY_WS_ADDR", "")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "env-node", GatewayUrl: "ws://env-gateway/ws"},
		{NodeId: "other-node", GatewayUrl: "ws://other/ws"},
	}}

	svc := NewDispatchService(nil, dispatch, "env-node", testLogger())
	reply, err := svc.Gateway(context.Background(), &pb.GetGatewayRequest{})
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if reply.GatewayUrl != "ws://env-gateway/ws" {
		t.Fatalf("gateway URL = %q, want env-node URL", reply.GatewayUrl)
	}
}

func TestDispatchServiceFallsBackToStaticNodesWhenRedisEmpty(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "gw-a", GatewayUrl: "ws://gw-a/ws"},
		{NodeId: "gw-b", GatewayUrl: "ws://gw-b/ws"},
	}}
	svc := NewDispatchService(client, dispatch, "gw-b", testLogger())

	reply, err := svc.Gateway(context.Background(), &pb.GetGatewayRequest{})
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if reply.GatewayUrl != "ws://gw-b/ws" {
		t.Fatalf("gateway URL = %q, want local static node first", reply.GatewayUrl)
	}
	wantURLs := []string{"ws://gw-b/ws", "ws://gw-a/ws"}
	if !reflect.DeepEqual(reply.GatewayUrls, wantURLs) {
		t.Fatalf("gateway URLs = %v, want %v", reply.GatewayUrls, wantURLs)
	}
}

func TestDispatchServiceStaticFallbackSelectsNodeWhenLocalNotInList(t *testing.T) {
	t.Setenv("GATEWAY_WS_ADDR", "ws://local-only/ws")
	dispatch := &conf.Dispatch{
		Strategy: strategyLeastConnections,
		Gateways: []*conf.GatewayNode{
			{NodeId: "gw-a", GatewayUrl: "ws://gw-a/ws"},
			{NodeId: "gw-b", GatewayUrl: "ws://gw-b/ws"},
		},
	}
	svc := NewDispatchService(nil, dispatch, "local-node", testLogger())

	reply, err := svc.Gateway(context.Background(), &pb.GetGatewayRequest{UserId: 42})
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if reply.GatewayUrl != "ws://gw-a/ws" {
		t.Fatalf("gateway URL = %q, want selected static node", reply.GatewayUrl)
	}
	wantURLs := []string{"ws://gw-a/ws", "ws://gw-b/ws"}
	if !reflect.DeepEqual(reply.GatewayUrls, wantURLs) {
		t.Fatalf("gateway URLs = %v, want %v", reply.GatewayUrls, wantURLs)
	}
}

func TestDispatchServiceStaticFallbackWhenRedisFails(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "gw-a", GatewayUrl: "ws://gw-a/ws"},
		{NodeId: "gw-b", GatewayUrl: "ws://gw-b/ws"},
	}}
	svc := NewDispatchService(client, dispatch, "gw-a", testLogger())
	mr.Close()

	reply, err := svc.Gateway(context.Background(), &pb.GetGatewayRequest{})
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if reply.GatewayUrl != "ws://gw-a/ws" {
		t.Fatalf("gateway URL = %q, want local static node first", reply.GatewayUrl)
	}
	wantURLs := []string{"ws://gw-a/ws", "ws://gw-b/ws"}
	if !reflect.DeepEqual(reply.GatewayUrls, wantURLs) {
		t.Fatalf("gateway URLs = %v, want %v", reply.GatewayUrls, wantURLs)
	}
}

func TestDispatchServiceKeepsCachedSnapshotWhenRedisFails(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	ctx := context.Background()
	now := time.Now().Unix()
	if err := client.SAdd(ctx, "im:gateway:nodes", "gw-live").Err(); err != nil {
		t.Fatalf("seed node set: %v", err)
	}
	if err := client.HSet(ctx, "im:gateway:gw-live", map[string]interface{}{
		"url":       "ws://gw-live/ws",
		"grpc_addr": "gw-live:9002",
		"conns":     0,
		"heartbeat": now,
	}).Err(); err != nil {
		t.Fatalf("seed node metadata: %v", err)
	}

	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "gw-static", GatewayUrl: "ws://gw-static/ws"},
	}}
	svc := NewDispatchService(client, dispatch, "gw-static", testLogger())

	first, err := svc.Gateway(ctx, &pb.GetGatewayRequest{})
	if err != nil {
		t.Fatalf("first dispatch: %v", err)
	}
	mr.Close()

	second, err := svc.Gateway(ctx, &pb.GetGatewayRequest{})
	if err != nil {
		t.Fatalf("second dispatch: %v", err)
	}
	if second.GatewayUrl != "ws://gw-live/ws" {
		t.Fatalf("gateway URL = %q, want cached live node (first=%q)", second.GatewayUrl, first.GatewayUrl)
	}
	if len(second.GatewayUrls) != 1 || second.GatewayUrls[0] != "ws://gw-live/ws" {
		t.Fatalf("gateway URLs = %v, want cached live node only", second.GatewayUrls)
	}
}

func TestDispatchServiceLocalFallbackWithoutStaticList(t *testing.T) {
	t.Setenv("GATEWAY_WS_ADDR", "ws://local/ws")
	svc := NewDispatchService(nil, &conf.Dispatch{}, "local-node", testLogger())

	reply, err := svc.Gateway(context.Background(), &pb.GetGatewayRequest{})
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if reply.GatewayUrl != "ws://local/ws" {
		t.Fatalf("gateway URL = %q, want local URL", reply.GatewayUrl)
	}
	if reply.GatewayUrls != nil {
		t.Fatalf("gateway URLs = %v, want nil to preserve legacy fallback", reply.GatewayUrls)
	}
}
