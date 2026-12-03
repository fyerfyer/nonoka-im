package integration

import (
	"encoding/json"
	"io"
	"net/http"
	"testing"
)

type mcpServerView struct {
	ID           int64  `json:"id"`
	ReviewStatus string `json:"reviewStatus"`
	Enabled      bool   `json:"enabled"`
	URL          string `json:"url"`
}

func decodeMCPServer(t *testing.T, resp *http.Response) mcpServerView {
	t.Helper()
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("mcp request: %d: %s", resp.StatusCode, body)
	}
	var server mcpServerView
	if err := json.Unmarshal(body, &server); err != nil || server.ID == 0 {
		t.Fatalf("decode mcp server: %v (%s)", err, body)
	}
	return server
}

// TestAgentMCPConnectionChangeRequiresReview verifies that an approved shared
// server is disabled and returns to pending when its URL changes, that the
// owner cannot re-enable it before review, and that private servers skip the
// review reset.
func TestAgentMCPConnectionChangeRequiresReview(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()

	tokenOwner, _ := registerAndLogin(t, "mcp-review-owner", "pass123456")
	tokenAdmin, userAdmin := registerAndLogin(t, "mcp-review-admin", "pass123456")
	if err := ts.openFGA.SetPlatformAdmin(t.Context(), userAdmin, true); err != nil {
		t.Fatalf("grant platform admin: %v", err)
	}
	fixtureA := startRegistryFixture(t)
	fixtureB := startRegistryFixture(t)

	shared := decodeMCPServer(t, httpPostAuth(t, testBaseURL+"/v1/mcp/servers", tokenOwner, map[string]any{
		"name": "review-shared", "url": fixtureA.URL, "authType": "none", "visibility": "shared",
	}))
	if shared.ReviewStatus != "pending" || !shared.Enabled {
		t.Fatalf("new shared server = %+v", shared)
	}
	approve := httpPostAuth(t, testBaseURL+"/v1/mcp/servers/"+int64Str(shared.ID)+"/review", tokenAdmin, map[string]any{"status": "approved"})
	approve.Body.Close()
	if approve.StatusCode != http.StatusOK {
		t.Fatalf("approve shared server: %d", approve.StatusCode)
	}

	updated := decodeMCPServer(t, httpPatchAuth(t, testBaseURL+"/v1/mcp/servers/"+int64Str(shared.ID), tokenOwner, map[string]any{
		"name": "review-shared", "url": fixtureB.URL, "authType": "none",
		"visibility": "shared", "enabled": true,
	}))
	if updated.ReviewStatus != "pending" || updated.Enabled || updated.URL != fixtureB.URL {
		t.Fatalf("shared connection change did not reset review: %+v", updated)
	}

	enable := httpPostAuth(t, testBaseURL+"/v1/mcp/servers/"+int64Str(shared.ID)+"/status", tokenOwner, map[string]any{"enabled": true})
	enable.Body.Close()
	if enable.StatusCode != http.StatusForbidden {
		t.Fatalf("owner enabled pending shared server: %d", enable.StatusCode)
	}

	approve = httpPostAuth(t, testBaseURL+"/v1/mcp/servers/"+int64Str(shared.ID)+"/review", tokenAdmin, map[string]any{"status": "approved"})
	approve.Body.Close()
	if approve.StatusCode != http.StatusOK {
		t.Fatalf("re-approve shared server: %d", approve.StatusCode)
	}
	enable = httpPostAuth(t, testBaseURL+"/v1/mcp/servers/"+int64Str(shared.ID)+"/status", tokenOwner, map[string]any{"enabled": true})
	enable.Body.Close()
	if enable.StatusCode != http.StatusOK {
		t.Fatalf("enable re-approved shared server: %d", enable.StatusCode)
	}

	private := decodeMCPServer(t, httpPostAuth(t, testBaseURL+"/v1/mcp/servers", tokenOwner, map[string]any{
		"name": "review-private", "url": fixtureA.URL, "authType": "none", "visibility": "private",
	}))
	private = decodeMCPServer(t, httpPatchAuth(t, testBaseURL+"/v1/mcp/servers/"+int64Str(private.ID), tokenOwner, map[string]any{
		"name": "review-private", "url": fixtureB.URL, "authType": "none",
		"visibility": "private", "enabled": true,
	}))
	if private.ReviewStatus != "approved" || !private.Enabled || private.URL != fixtureB.URL {
		t.Fatalf("private connection change reset review: %+v", private)
	}
}
