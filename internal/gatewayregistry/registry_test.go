package gatewayregistry

import "testing"

func TestSessionKeysUseClusterSafeHashTag(t *testing.T) {
	if got := SessionKey(42); got != "im:session:{42}" {
		t.Fatalf("SessionKey=%q", got)
	}
	if got := DeviceSessionKey(42); got != "im:session:{42}:devices" {
		t.Fatalf("DeviceSessionKey=%q", got)
	}
	if got := SessionValue("node-a", "conn-1"); got != "node-a|conn-1" {
		t.Fatalf("SessionValue=%q", got)
	}
	if got := SessionNodeID("node-a|conn-1"); got != "node-a" {
		t.Fatalf("SessionNodeID=%q", got)
	}
	if got := SessionNodeID("legacy-node"); got != "legacy-node" {
		t.Fatalf("legacy SessionNodeID=%q", got)
	}
}

func TestNodeKey(t *testing.T) {
	if got := NodeKey("gateway-1"); got != "im:gateway:gateway-1" {
		t.Fatalf("NodeKey=%q", got)
	}
}
