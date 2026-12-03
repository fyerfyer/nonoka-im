package domain

import "testing"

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
