package main

import (
	"context"
	"io"
	"testing"

	pb "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/conf"
	"github.com/fyerfyer/nonoka-im/internal/gateway"

	"github.com/go-kratos/kratos/v2/log"
)

func preserveResolvedID(t *testing.T) {
	t.Helper()
	original := id
	t.Cleanup(func() { id = original })
}

func TestProvideNodeIDStringUsesFlagResolvedID(t *testing.T) {
	preserveResolvedID(t)
	t.Setenv("GATEWAY_NODE_ID", "")
	id = "flag-node"

	if got := provideNodeIDString(); got != "flag-node" {
		t.Fatalf("node ID = %q, want -node-id value", got)
	}
}

func TestProvideNodeIDStringPrefersEnvironmentOverFlag(t *testing.T) {
	preserveResolvedID(t)
	t.Setenv("GATEWAY_NODE_ID", "env-node")
	id = "flag-node"

	if got := provideNodeIDString(); got != "env-node" {
		t.Fatalf("node ID = %q, want GATEWAY_NODE_ID to win", got)
	}
}

func TestDispatchServiceUsesResolvedNodeIDFromFlag(t *testing.T) {
	preserveResolvedID(t)
	t.Setenv("GATEWAY_NODE_ID", "")
	t.Setenv("GATEWAY_WS_ADDR", "")
	id = "flag-node"

	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "env-node", GatewayUrl: "ws://env-gateway/ws"},
		{NodeId: "flag-node", GatewayUrl: "ws://flag-gateway/ws"},
	}}
	// This mirrors wireApp: the same resolved string feeds both the registry
	// and NewDispatchService.
	svc := gateway.NewDispatchService(nil, dispatch, provideNodeIDString(), log.NewStdLogger(io.Discard))

	reply, err := svc.Gateway(context.Background(), &pb.GetGatewayRequest{})
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if reply.GatewayUrl != "ws://flag-gateway/ws" {
		t.Fatalf("gateway URL = %q, want flag-node URL", reply.GatewayUrl)
	}
}

func TestDispatchServiceUsesResolvedNodeIDFromEnvironment(t *testing.T) {
	preserveResolvedID(t)
	t.Setenv("GATEWAY_NODE_ID", "env-node")
	t.Setenv("GATEWAY_WS_ADDR", "")
	id = "flag-node"

	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "env-node", GatewayUrl: "ws://env-gateway/ws"},
		{NodeId: "flag-node", GatewayUrl: "ws://flag-gateway/ws"},
	}}
	svc := gateway.NewDispatchService(nil, dispatch, provideNodeIDString(), log.NewStdLogger(io.Discard))

	reply, err := svc.Gateway(context.Background(), &pb.GetGatewayRequest{})
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if reply.GatewayUrl != "ws://env-gateway/ws" {
		t.Fatalf("gateway URL = %q, want env-node URL (unchanged env behavior)", reply.GatewayUrl)
	}
}
