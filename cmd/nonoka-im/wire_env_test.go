package main

import (
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/conf"
)

func TestProvideGatewayURLPrefersEnvironment(t *testing.T) {
	t.Setenv("GATEWAY_WS_ADDR", "ws://env-gateway/ws")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "node-1", GatewayUrl: "ws://static-gateway/ws"},
	}}
	if got := provideGatewayURL(dispatch, NodeID("node-1")); got != "ws://env-gateway/ws" {
		t.Fatalf("gateway URL = %q, want env override", got)
	}
}

func TestProvideGatewayURLStaticFallback(t *testing.T) {
	t.Setenv("GATEWAY_WS_ADDR", "")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "node-2", GatewayUrl: "ws://other/ws"},
		{NodeId: "node-1", GatewayUrl: "ws://static-gateway/ws"},
	}}
	if got := provideGatewayURL(dispatch, NodeID("node-1")); got != "ws://static-gateway/ws" {
		t.Fatalf("gateway URL = %q, want matching static entry", got)
	}
	if got := provideGatewayURL(nil, NodeID("node-1")); got != "ws://localhost:8000/ws" {
		t.Fatalf("gateway URL without config = %q", got)
	}
}

func TestProvideGatewayGrpcAddrPrefersEnvironment(t *testing.T) {
	t.Setenv("GATEWAY_GRPC_ADDR", "env-gateway:9000")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "node-1", GatewayGrpcAddr: "static-gateway:9000"},
	}}
	if got := provideGatewayGrpcAddr(dispatch, nil, NodeID("node-1")); got != "env-gateway:9000" {
		t.Fatalf("gRPC addr = %q, want env override", got)
	}
}

func TestProvideGatewayGrpcAddrFallbacks(t *testing.T) {
	t.Setenv("GATEWAY_GRPC_ADDR", "")
	dispatch := &conf.Dispatch{Gateways: []*conf.GatewayNode{
		{NodeId: "node-2", GatewayGrpcAddr: "other:9000"},
		{NodeId: "node-1", GatewayGrpcAddr: "static-gateway:9000"},
	}}
	if got := provideGatewayGrpcAddr(dispatch, nil, NodeID("node-1")); got != "static-gateway:9000" {
		t.Fatalf("gRPC addr = %q, want matching static entry", got)
	}

	serverConf := &conf.Server{Grpc: &conf.Server_GRPC{Addr: "0.0.0.0:9002"}}
	if got := provideGatewayGrpcAddr(nil, serverConf, NodeID("node-1")); got != "0.0.0.0:9002" {
		t.Fatalf("gRPC addr = %q, want server.grpc fallback", got)
	}
	if got := provideGatewayGrpcAddr(nil, nil, NodeID("node-1")); got != "127.0.0.1:9000" {
		t.Fatalf("gRPC addr = %q, want localhost fallback", got)
	}
}
