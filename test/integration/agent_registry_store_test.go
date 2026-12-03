package integration

import (
	"errors"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	platformdata "github.com/fyerfyer/nonoka-im/internal/data/platform"
)

// TestPlatformStoreDeleteServerCleansChildren verifies that deleting an MCP
// server revokes its discovered tools and every per-user credential.
func TestPlatformStoreDeleteServerCleansChildren(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := t.Context()
	store := platformdata.NewStore(ts.data.DB())

	server, err := store.CreateServer(ctx, domain.MCPServer{
		OwnerUserID: 990001, Name: "cleanup-server", DisplayName: "Cleanup Server",
		Transport: domain.MCPTransportHTTP, URL: "https://example.com/mcp",
		AuthType: domain.MCPAuthNone, Visibility: domain.VisibilityPrivate,
		ReviewStatus: domain.ReviewApproved, Enabled: true,
	})
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	if _, err := store.ReplaceTools(ctx, server.ID, []domain.MCPTool{{
		Name: "echo", Risk: domain.MCPRiskReadOnly, SchemaHash: "hash", Enabled: true,
		InputSchema: "{}", OutputSchema: "{}", Annotations: "{}",
	}}); err != nil {
		t.Fatalf("replace tools: %v", err)
	}
	if _, err := store.UpsertConnection(ctx, domain.MCPConnection{
		ServerID: server.ID, UserID: 990001, AuthType: domain.MCPAuthBearer,
		CredentialEnc: "sealed", Status: "connected",
	}); err != nil {
		t.Fatalf("upsert connection: %v", err)
	}

	if err := store.DeleteServer(ctx, server.ID); err != nil {
		t.Fatalf("delete server: %v", err)
	}
	var tools, connections int64
	if err := ts.data.DB().Raw(`SELECT count(*) FROM mcp_tools WHERE server_id = ?`, server.ID).Scan(&tools).Error; err != nil {
		t.Fatalf("count tools: %v", err)
	}
	if err := ts.data.DB().Raw(`SELECT count(*) FROM mcp_connections WHERE server_id = ?`, server.ID).Scan(&connections).Error; err != nil {
		t.Fatalf("count connections: %v", err)
	}
	if tools != 0 || connections != 0 {
		t.Fatalf("server children survived delete: tools=%d connections=%d", tools, connections)
	}
	if _, err := store.GetServerByID(ctx, server.ID); !errors.Is(err, domain.ErrMCPNotFound) {
		t.Fatalf("server still readable: %v", err)
	}
}

// TestPlatformStoreDeleteSkillRemovesVersions verifies that a deleted skill
// cannot leave stale immutable versions behind for the runtime to load.
func TestPlatformStoreDeleteSkillRemovesVersions(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()
	ctx := t.Context()
	store := platformdata.NewStore(ts.data.DB())

	skill, err := store.CreateSkill(ctx, 990002, "cleanup-skill", "Cleanup Skill", "",
		domain.VisibilityPrivate, domain.ReviewApproved)
	if err != nil {
		t.Fatalf("create skill: %v", err)
	}
	version, err := store.CreateSkillVersion(ctx, domain.SkillVersion{
		SkillID: skill.ID, Version: 1,
		Content: "---\nname: cleanup-skill\ndescription: d\n---\nbody", FrontMatter: "{}",
		Checksum: "hash", Status: domain.SkillVersionPublished,
		ReviewStatus: domain.ReviewApproved, CreatedBy: 990002,
	})
	if err != nil {
		t.Fatalf("create skill version: %v", err)
	}

	if err := store.DeleteSkill(ctx, skill.ID); err != nil {
		t.Fatalf("delete skill: %v", err)
	}
	var versions int64
	if err := ts.data.DB().Raw(`SELECT count(*) FROM skill_versions WHERE skill_id = ?`, skill.ID).Scan(&versions).Error; err != nil {
		t.Fatalf("count versions: %v", err)
	}
	if versions != 0 {
		t.Fatalf("skill versions survived delete: %d", versions)
	}
	if _, err := store.GetSkillByID(ctx, skill.ID); !errors.Is(err, domain.ErrSkillNotFound) {
		t.Fatalf("skill still readable: %v", err)
	}
	if _, err := store.GetSkillVersion(ctx, version.SkillID, version.Version); !errors.Is(err, domain.ErrSkillVersionNotFound) {
		t.Fatalf("version still readable: %v", err)
	}
}
