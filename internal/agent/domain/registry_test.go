package domain

import (
	"strings"
	"testing"
)

func TestEffectiveMCPToolRisk(t *testing.T) {
	cases := []struct {
		visibility string
		stored     string
		want       string
	}{
		{VisibilityPrivate, MCPRiskReadOnly, MCPRiskReadOnly},
		{VisibilityPrivate, MCPRiskWrite, MCPRiskWrite},
		{VisibilityShared, MCPRiskReadOnly, MCPRiskWrite},
		{VisibilityShared, MCPRiskWrite, MCPRiskWrite},
		{VisibilityPublic, MCPRiskReadOnly, MCPRiskWrite},
		{"", MCPRiskReadOnly, MCPRiskWrite},
	}
	for _, tc := range cases {
		if got := EffectiveMCPToolRisk(tc.visibility, tc.stored); got != tc.want {
			t.Fatalf("EffectiveMCPToolRisk(%q, %q) = %q, want %q", tc.visibility, tc.stored, got, tc.want)
		}
	}
}

func TestMCPExposedNameIsProviderSafeAndDeterministic(t *testing.T) {
	if got := MCPExposedName(1, "echo"); got != "mcp_1_echo" {
		t.Fatalf("simple name = %q", got)
	}
	long := strings.Repeat("x", 200)
	for _, raw := range []string{"echo", "namespaced.tool", "a/b c", long, "😀"} {
		got := MCPExposedName(42, raw)
		if !ValidMCPExposedName(got) {
			t.Fatalf("MCPExposedName(%q) = %q is not provider-safe", raw, got)
		}
		if again := MCPExposedName(42, raw); again != got {
			t.Fatalf("mapping is not deterministic: %q != %q", got, again)
		}
	}
	if MCPExposedName(1, "a.b") == MCPExposedName(1, "a_b") {
		t.Fatal("rewritten and original names collide")
	}
	if ValidMCPExposedName(strings.Repeat("x", MCPExposedNameMaxLen+1)) {
		t.Fatal("oversized exposed name accepted")
	}
	if ValidMCPExposedName("bad name") {
		t.Fatal("exposed name with whitespace accepted")
	}
}
