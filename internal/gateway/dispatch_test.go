package gateway

import (
	"reflect"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/conf"
)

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

	node := buildLocalNode(dispatch)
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

	node := buildLocalNode(dispatch)
	if node.URL != "ws://static-gateway/ws" {
		t.Fatalf("local node = %+v", node)
	}
}
