package admin

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

type mcpTestStore struct {
	PlatformStore // only MCP methods are exercised by these tests
	server        domain.MCPServer
	tools         []domain.MCPTool
	deleted       bool
}

func (s *mcpTestStore) CreateServer(_ context.Context, spec domain.MCPServer) (*domain.MCPServer, error) {
	s.server = spec
	if s.server.ID == 0 {
		s.server.ID = 1
	}
	created := s.server
	return &created, nil
}

func (s *mcpTestStore) ListAllServers(context.Context, bool) ([]domain.MCPServer, error) {
	if s.server.ID == 0 {
		return nil, nil
	}
	return []domain.MCPServer{s.server}, nil
}

func (s *mcpTestStore) DeleteServer(_ context.Context, id uint64) error {
	if s.server.ID != id {
		return domain.ErrMCPNotFound
	}
	s.deleted = true
	s.server = domain.MCPServer{}
	s.tools = nil
	return nil
}

func (s *mcpTestStore) GetServerByID(_ context.Context, id uint64) (*domain.MCPServer, error) {
	if s.server.ID != id {
		return nil, domain.ErrMCPNotFound
	}
	snap := s.server
	return &snap, nil
}

func (s *mcpTestStore) UpdateServer(_ context.Context, server domain.MCPServer) error {
	s.server = server
	return nil
}

func (s *mcpTestStore) SetServerEnabled(_ context.Context, id uint64, enabled bool) error {
	if s.server.ID != id {
		return domain.ErrMCPNotFound
	}
	s.server.Enabled = enabled
	return nil
}

func (s *mcpTestStore) ReplaceTools(_ context.Context, _ uint64, tools []domain.MCPTool) (bool, error) {
	s.tools = tools
	s.server.ToolsRevision++
	return true, nil
}

func (s *mcpTestStore) SetServerHealth(_ context.Context, _ uint64, status, lastErr string) error {
	s.server.HealthStatus = status
	s.server.LastError = lastErr
	return nil
}

func (s *mcpTestStore) ListTools(_ context.Context, _ uint64) ([]domain.MCPTool, error) {
	return s.tools, nil
}

type mcpTestDiscovery struct {
	tools  []domain.MCPTool
	err    error
	tested int
}

func (d *mcpTestDiscovery) Discover(_ context.Context, _ domain.MCPTarget) (*domain.MCPDiscoveryResult, error) {
	if d.err != nil {
		return nil, d.err
	}
	return &domain.MCPDiscoveryResult{Tools: d.tools}, nil
}

func (d *mcpTestDiscovery) Test(context.Context, domain.MCPTarget) error {
	d.tested++
	return d.err
}

type mcpTestSealer struct{}

func (mcpTestSealer) Seal(plain string) (string, error) { return "sealed:" + plain, nil }
func (mcpTestSealer) Open(sealed string) (string, error) {
	return strings.TrimPrefix(sealed, "sealed:"), nil
}

type mcpTestAuthz struct {
	Authorizer
	admin bool
}

func (a mcpTestAuthz) CanManagePlatform(context.Context, int64) error {
	if a.admin {
		return nil
	}
	return errors.New("denied")
}

func newMCPTestService(server domain.MCPServer) (*MCPService, *mcpTestStore) {
	store := &mcpTestStore{
		server: server,
		tools: []domain.MCPTool{{
			ServerID: server.ID, Name: "echo", Risk: domain.MCPRiskWrite, Enabled: true,
		}},
	}
	svc := &MCPService{
		Store:     store,
		Authz:     mcpTestAuthz{},
		Discovery: &mcpTestDiscovery{tools: store.tools},
		Sealer:    mcpTestSealer{},
	}
	return svc, store
}

func mcpInputFor(server domain.MCPServer) MCPInput {
	enabled := server.Enabled
	return MCPInput{
		Name: server.Name, DisplayName: server.DisplayName, Description: server.Description,
		URL: server.URL, Transport: server.Transport, AuthType: server.AuthType,
		Visibility: server.Visibility, Enabled: &enabled,
	}
}

func sharedServer() domain.MCPServer {
	return domain.MCPServer{
		ID: 1, OwnerUserID: 7, Name: "shared-fixture", DisplayName: "Shared Fixture",
		Transport: domain.MCPTransportHTTP, URL: "https://old.example.com/mcp",
		AuthType: domain.MCPAuthNone, Visibility: domain.VisibilityShared,
		ReviewStatus: domain.ReviewApproved, Enabled: true, ToolsRevision: 1,
	}
}

func TestUpdateSharedConnectionResetsReviewAndDisables(t *testing.T) {
	base := sharedServer()
	svc, store := newMCPTestService(base)
	input := mcpInputFor(base)
	input.URL = "https://new.example.com/mcp"

	updated, err := svc.Update(context.Background(), base.OwnerUserID, base.ID, input)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.ReviewStatus != domain.ReviewPending {
		t.Fatalf("review status = %q, want pending", updated.ReviewStatus)
	}
	if updated.Enabled {
		t.Fatal("pending shared server remained enabled")
	}
	if store.server.ReviewStatus != domain.ReviewPending || store.server.Enabled {
		t.Fatalf("review reset not persisted: %+v", store.server)
	}
	if updated.URL != input.URL {
		t.Fatalf("url = %q, want %q", updated.URL, input.URL)
	}
}

func TestUpdatePartialConnectionChangeKeepsVisibilityAndRequiresReview(t *testing.T) {
	base := sharedServer()
	svc, store := newMCPTestService(base)

	updated, err := svc.Update(context.Background(), base.OwnerUserID, base.ID, MCPInput{
		URL: "https://new.example.com/mcp",
	})
	if err != nil {
		t.Fatalf("partial update: %v", err)
	}
	if updated.Visibility != domain.VisibilityShared {
		t.Fatalf("visibility = %q, want %q", updated.Visibility, domain.VisibilityShared)
	}
	if updated.AuthType != domain.MCPAuthNone || updated.Transport != domain.MCPTransportHTTP {
		t.Fatalf("connection defaults changed: auth=%q transport=%q", updated.AuthType, updated.Transport)
	}
	if updated.ReviewStatus != domain.ReviewPending || updated.Enabled {
		t.Fatalf("partial connection change must require review and disable: %+v", updated)
	}
	if store.server.Name != base.Name {
		t.Fatalf("omitted name changed to %q", store.server.Name)
	}
}

func TestUpdatePartialConnectionChangePreservesCredential(t *testing.T) {
	base := sharedServer()
	base.AuthType = domain.MCPAuthBearer
	base.CredentialEnc = "sealed:secret-token"
	svc, store := newMCPTestService(base)

	updated, err := svc.Update(context.Background(), base.OwnerUserID, base.ID, MCPInput{
		URL: "https://new.example.com/mcp",
	})
	if err != nil {
		t.Fatalf("partial update: %v", err)
	}
	if updated.AuthType != domain.MCPAuthBearer {
		t.Fatalf("auth type = %q, want bearer", updated.AuthType)
	}
	if store.server.CredentialEnc != base.CredentialEnc {
		t.Fatalf("credential changed to %q, want preserved", store.server.CredentialEnc)
	}
}

func TestUpdateSharedConnectionChangesRequireReview(t *testing.T) {
	cases := []struct {
		name   string
		base   domain.MCPServer
		mutate func(*MCPInput)
	}{
		{
			name: "url", base: sharedServer(),
			mutate: func(in *MCPInput) { in.URL = "https://new.example.com/mcp" },
		},
		{
			name: "auth type", base: sharedServer(),
			mutate: func(in *MCPInput) {
				in.AuthType = domain.MCPAuthBearer
				in.Credential = "token"
			},
		},
		{
			name: "credential",
			base: func() domain.MCPServer {
				s := sharedServer()
				s.AuthType = domain.MCPAuthBearer
				s.CredentialEnc = "sealed:old-token"
				return s
			}(),
			mutate: func(in *MCPInput) {
				in.AuthType = domain.MCPAuthBearer
				in.Credential = "new-token"
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := newMCPTestService(tc.base)
			input := mcpInputFor(tc.base)
			tc.mutate(&input)
			updated, err := svc.Update(context.Background(), tc.base.OwnerUserID, tc.base.ID, input)
			if err != nil {
				t.Fatalf("update: %v", err)
			}
			if updated.ReviewStatus != domain.ReviewPending || updated.Enabled {
				t.Fatalf("connection change kept approval: %+v", updated)
			}
		})
	}
}

func TestUpdatePrivateServerKeepsApproval(t *testing.T) {
	base := sharedServer()
	base.Visibility = domain.VisibilityPrivate
	svc, _ := newMCPTestService(base)
	input := mcpInputFor(base)
	input.URL = "https://new.example.com/mcp"

	updated, err := svc.Update(context.Background(), base.OwnerUserID, base.ID, input)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.ReviewStatus != domain.ReviewApproved || !updated.Enabled {
		t.Fatalf("private update changed review: %+v", updated)
	}
}

func TestUpdateSharedMetadataKeepsApproval(t *testing.T) {
	base := sharedServer()
	svc, _ := newMCPTestService(base)
	input := mcpInputFor(base)
	input.Description = "metadata only"

	updated, err := svc.Update(context.Background(), base.OwnerUserID, base.ID, input)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.ReviewStatus != domain.ReviewApproved || !updated.Enabled {
		t.Fatalf("metadata update reset review: %+v", updated)
	}
}

func TestOwnerCannotEnablePendingSharedServer(t *testing.T) {
	base := sharedServer()
	base.ReviewStatus = domain.ReviewPending
	base.Enabled = false
	svc, store := newMCPTestService(base)

	if err := svc.SetStatus(context.Background(), base.OwnerUserID, base.ID, true); !errors.Is(err, ErrForbidden) {
		t.Fatalf("enable pending shared error = %v, want forbidden", err)
	}
	if store.server.Enabled {
		t.Fatal("pending shared server was enabled")
	}
}

func TestApprovedSharedServerCanBeEnabled(t *testing.T) {
	base := sharedServer()
	base.Enabled = false
	svc, store := newMCPTestService(base)

	if err := svc.SetStatus(context.Background(), base.OwnerUserID, base.ID, true); err != nil {
		t.Fatalf("enable approved shared: %v", err)
	}
	if !store.server.Enabled {
		t.Fatal("approved shared server was not enabled")
	}
}

func TestRegisterHonorsDisabledInput(t *testing.T) {
	store := &mcpTestStore{}
	svc := &MCPService{
		Store:     store,
		Authz:     mcpTestAuthz{},
		Discovery: &mcpTestDiscovery{},
		Sealer:    mcpTestSealer{},
	}
	disabled := false
	server, err := svc.Register(context.Background(), 7, MCPInput{
		Name: "disabled", URL: "https://example.com/mcp", Transport: domain.MCPTransportHTTP,
		AuthType: domain.MCPAuthNone, Visibility: domain.VisibilityPrivate, Enabled: &disabled,
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if server.Enabled {
		t.Fatal("register ignored enabled=false")
	}
}

func TestRegisterForcesPendingSharedServerDisabled(t *testing.T) {
	store := &mcpTestStore{}
	svc := &MCPService{
		Store:     store,
		Authz:     mcpTestAuthz{},
		Discovery: &mcpTestDiscovery{},
		Sealer:    mcpTestSealer{},
	}
	enabled := true
	server, err := svc.Register(context.Background(), 7, MCPInput{
		Name: "pending", URL: "https://example.com/mcp", Transport: domain.MCPTransportHTTP,
		AuthType: domain.MCPAuthNone, Visibility: domain.VisibilityShared, Enabled: &enabled,
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	if server.ReviewStatus != domain.ReviewPending || server.Enabled {
		t.Fatalf("pending shared server = %+v", server)
	}
}

func TestUpdateWithoutEnabledPreservesState(t *testing.T) {
	base := sharedServer()
	base.Enabled = false
	svc, store := newMCPTestService(base)
	input := mcpInputFor(base)
	input.Enabled = nil
	input.Description = "metadata only"

	updated, err := svc.Update(context.Background(), base.OwnerUserID, base.ID, input)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.Enabled {
		t.Fatal("omitted enabled re-enabled a disabled server")
	}
	if store.server.Enabled {
		t.Fatal("omitted enabled changed the stored state")
	}
}

func TestUpdatePersistsName(t *testing.T) {
	base := sharedServer()
	svc, store := newMCPTestService(base)
	input := mcpInputFor(base)
	input.Name = "renamed-server"

	updated, err := svc.Update(context.Background(), base.OwnerUserID, base.ID, input)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.Name != "renamed-server" || store.server.Name != "renamed-server" {
		t.Fatalf("name not persisted: %+v", updated)
	}
}

func TestUpdateAuthNoneClearsCredential(t *testing.T) {
	base := sharedServer()
	base.AuthType = domain.MCPAuthBearer
	base.CredentialEnc = "sealed:old-token"
	svc, store := newMCPTestService(base)
	input := mcpInputFor(base)
	input.AuthType = domain.MCPAuthNone
	input.Credential = ""

	updated, err := svc.Update(context.Background(), base.OwnerUserID, base.ID, input)
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if updated.CredentialEnc != "" || store.server.CredentialEnc != "" {
		t.Fatalf("credential not cleared on auth=none: %+v", updated)
	}
}

func TestDeleteServerRemovesResources(t *testing.T) {
	base := sharedServer()
	svc, store := newMCPTestService(base)
	if err := svc.Delete(context.Background(), base.OwnerUserID, base.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if !store.deleted || store.server.ID != 0 || len(store.tools) != 0 {
		t.Fatalf("server resources not deleted: deleted=%v server=%+v tools=%d", store.deleted, store.server, len(store.tools))
	}
}

func TestHealthCheckSkipsPendingServers(t *testing.T) {
	base := sharedServer()
	base.ReviewStatus = domain.ReviewPending
	base.Enabled = true // legacy row
	store := &mcpTestStore{server: base}
	discovery := &mcpTestDiscovery{}
	svc := &MCPService{Store: store, Authz: mcpTestAuthz{}, Discovery: discovery, Sealer: mcpTestSealer{}}

	svc.HealthCheckAll(context.Background())
	if discovery.tested != 0 {
		t.Fatalf("pending server was health-checked %d times", discovery.tested)
	}
}
