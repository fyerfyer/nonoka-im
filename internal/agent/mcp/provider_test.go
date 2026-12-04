package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	mcpgo "github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"

	einotool "github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"
	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
	"github.com/fyerfyer/nonoka-im/internal/agent/tools"
	"github.com/fyerfyer/nonoka-im/internal/authz"
)

type fakeStore struct {
	server      *domain.MCPServer
	tools       map[string]*domain.MCPTool
	connections map[int64]*domain.MCPConnection
}

func (f *fakeStore) GetServerByID(_ context.Context, id uint64) (*domain.MCPServer, error) {
	if f.server == nil || f.server.ID != id {
		return nil, domain.ErrMCPNotFound
	}
	snap := *f.server
	return &snap, nil
}

func (f *fakeStore) GetTool(_ context.Context, serverID uint64, name string) (*domain.MCPTool, error) {
	if t, ok := f.tools[name]; ok && t.ServerID == serverID {
		snap := *t
		return &snap, nil
	}
	return nil, domain.ErrMCPToolNotFound
}

func (f *fakeStore) GetConnection(_ context.Context, serverID uint64, userID int64) (*domain.MCPConnection, error) {
	if c, ok := f.connections[userID]; ok && c.ServerID == serverID {
		snap := *c
		return &snap, nil
	}
	return nil, domain.ErrMCPConnectionNotFound
}

func (f *fakeStore) TouchConnection(context.Context, uint64) error { return nil }

type guardRecorder struct{ calls []string }

func (g *guardRecorder) CanExecuteTool(_ context.Context, _, _ int64, tool, _, _, _ string) error {
	g.calls = append(g.calls, tool)
	return nil
}

type denyGuard struct{}

func (denyGuard) CanExecuteTool(context.Context, int64, int64, string, string, string, string) error {
	return authz.ErrDenied
}

func newFixtureServer(t *testing.T) *httptest.Server {
	t.Helper()
	s := server.NewMCPServer("fixture", "1.0.0")
	echo := mcpgo.NewTool("echo",
		mcpgo.WithDescription("Echo the input text back"),
		mcpgo.WithString("text", mcpgo.Required(), mcpgo.Description("Text to echo")),
		mcpgo.WithReadOnlyHintAnnotation(true),
	)
	s.AddTool(echo, func(_ context.Context, req mcpgo.CallToolRequest) (*mcpgo.CallToolResult, error) {
		text, _ := req.RequireString("text")
		return mcpgo.NewToolResultText("echo:" + text), nil
	})
	hidden := mcpgo.NewTool("hidden", mcpgo.WithDescription("Not exposed"))
	s.AddTool(hidden, func(_ context.Context, _ mcpgo.CallToolRequest) (*mcpgo.CallToolResult, error) {
		return mcpgo.NewToolResultText("hidden result"), nil
	})
	httpServer := server.NewStreamableHTTPServer(s)
	srv := httptest.NewServer(httpServer)
	t.Cleanup(srv.Close)
	return srv
}

func fixtureStore(t *testing.T, srv *httptest.Server) *fakeStore {
	t.Helper()
	server := &domain.MCPServer{
		ID: 1, OwnerUserID: 7, Name: "fixture", DisplayName: "Fixture",
		Transport: domain.MCPTransportHTTP, URL: srv.URL, AuthType: domain.MCPAuthNone,
		Visibility: domain.VisibilityPrivate, ReviewStatus: domain.ReviewApproved,
		Enabled: true, ToolsRevision: 1,
	}
	hash := sha256.Sum256([]byte("schema"))
	return &fakeStore{
		server: server,
		tools: map[string]*domain.MCPTool{
			"echo":   {ServerID: 1, Name: "echo", Risk: domain.MCPRiskReadOnly, SchemaHash: hex.EncodeToString(hash[:]), Enabled: true},
			"hidden": {ServerID: 1, Name: "hidden", Risk: domain.MCPRiskWrite, SchemaHash: "other", Enabled: true},
		},
		connections: map[int64]*domain.MCPConnection{},
	}
}

func testGuard() *Guard {
	return &Guard{AllowPrivate: true, AllowInsecure: true}
}

func TestProviderExposesOnlyBoundTools(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	p := &Provider{Store: store, Guard: testGuard(), ToolGuard: &guardRecorder{}, Timeout: 5 * time.Second}

	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9, Topic: "p2p_7_9"})
	ts, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}})
	if err != nil || len(ts) != 1 {
		t.Fatalf("tools: %v, %v", ts, err)
	}
	info, err := ts[0].Info(ctx)
	if err != nil || info.Name != "mcp_1_echo" {
		t.Fatalf("exposed name: %+v, %v", info, err)
	}
	if _, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "missing"}}); err == nil {
		t.Fatalf("unknown tool exposed")
	}
	store.server.Enabled = false
	if _, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}}); err == nil {
		t.Fatalf("disabled server still serves tools")
	}
}

func TestProviderInvalidatesCachedClient(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	p := &Provider{Store: store, Guard: testGuard(), ToolGuard: &guardRecorder{}, Timeout: 5 * time.Second}
	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9})
	if _, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}}); err != nil {
		t.Fatal(err)
	}
	store.server.Enabled = false
	if _, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}}); err == nil {
		t.Fatal("disabled server still serves cached tools")
	}
	store.server.Enabled = true
	store.server.ToolsRevision = 2
	if _, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "hidden"}}); err != nil {
		t.Fatalf("config change did not rebuild tools: %v", err)
	}
	store.server = nil
	if _, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}}); err == nil {
		t.Fatal("deleted server still serves cached tools")
	}
}

func TestProviderEvictsIdleClients(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	p := &Provider{Store: store, Guard: testGuard(), ToolGuard: &guardRecorder{}, Timeout: 5 * time.Second, IdleTTL: time.Minute}
	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9})
	if _, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}}); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	before := len(p.clients)
	p.mu.Unlock()
	if before != 1 {
		t.Fatalf("expected one cached client, got %d", before)
	}
	if evicted := p.EvictIdle(time.Now().Add(2 * time.Minute)); evicted != 1 {
		t.Fatalf("expected one idle eviction, got %d", evicted)
	}
	p.Close()
}

type legacyNameGuard struct {
	legacy string
	calls  []string
}

func (g *legacyNameGuard) CanExecuteTool(_ context.Context, _, _ int64, tool, _, _, _ string) error {
	g.calls = append(g.calls, tool)
	if tool != g.legacy {
		return authz.ErrDenied
	}
	return nil
}

func TestProviderRenamesLegacyExposedNameAndKeepsBinding(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	const legacy = "mcp_1_echo.legacy"
	guard := &legacyNameGuard{legacy: legacy}
	p := &Provider{Store: store, Guard: testGuard(), ToolGuard: guard, Timeout: 5 * time.Second}
	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9, Topic: "p2p_7_9"})

	ts, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo", Exposed: legacy}})
	if err != nil || len(ts) != 1 {
		t.Fatalf("tools: %v, %v", ts, err)
	}
	info, err := ts[0].Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.Name == legacy || !domain.ValidMCPExposedName(info.Name) {
		t.Fatalf("legacy exposed name was not sanitized: %q", info.Name)
	}
	inner, ok := ts[0].(interface {
		InvokableRun(ctx context.Context, argumentsInJSON string, opts ...einotool.Option) (string, error)
	})
	if !ok {
		t.Fatal("tool not invokable")
	}
	out, err := inner.InvokableRun(ctx, `{"text":"hello"}`)
	if err != nil || !strings.Contains(out, "echo:hello") {
		t.Fatalf("legacy binding invoke = %q, %v", out, err)
	}
	if len(guard.calls) != 2 || guard.calls[0] != info.Name || guard.calls[1] != legacy {
		t.Fatalf("guard calls = %v, want canonical then legacy", guard.calls)
	}
}

func TestGuardedToolAuthorizesEveryCall(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	guard := &guardRecorder{}
	p := &Provider{Store: store, Guard: testGuard(), ToolGuard: guard, Timeout: 5 * time.Second}
	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9, Topic: "p2p_7_9"})
	ts, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}})
	if err != nil {
		t.Fatal(err)
	}
	inner, ok := ts[0].(interface {
		InvokableRun(ctx context.Context, argumentsInJSON string, opts ...einotool.Option) (string, error)
	})
	if !ok {
		t.Fatalf("tool not invokable")
	}
	out, err := inner.InvokableRun(ctx, `{"text":"hello"}`)
	if err != nil {
		t.Fatalf("invoke: %v", err)
	}
	if !strings.Contains(out, "echo:hello") {
		t.Fatalf("unexpected result %q", out)
	}
	if len(guard.calls) != 1 || guard.calls[0] != "mcp_1_echo" {
		t.Fatalf("guard calls: %v", guard.calls)
	}
	if _, err := inner.InvokableRun(context.Background(), `{"text":"x"}`); err == nil {
		t.Fatalf("invoke without run context allowed")
	}
}

func TestProviderFailsWithoutGuard(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	p := &Provider{Store: store, Guard: testGuard(), Timeout: 5 * time.Second}
	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9})
	ts, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}})
	if err != nil {
		t.Fatal(err)
	}
	inner := ts[0].(interface {
		InvokableRun(ctx context.Context, argumentsInJSON string, opts ...einotool.Option) (string, error)
	})
	if _, err := inner.InvokableRun(ctx, `{"text":"x"}`); err == nil {
		t.Fatalf("invoke without guard allowed")
	}
}

func TestProviderPrivateServerRequiresOwningActor(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	p := &Provider{Store: store, Guard: testGuard(), ToolGuard: &guardRecorder{}, Timeout: 5 * time.Second}

	if _, err := p.Tools(context.Background(), []port.MCPTool{{ServerID: 1, Tool: "echo"}}); err == nil {
		t.Fatal("private server served without a run context")
	}
	other := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 8, AgentID: 9})
	if _, err := p.Tools(other, []port.MCPTool{{ServerID: 1, Tool: "echo"}}); err == nil {
		t.Fatal("private server served another user")
	}
	owner := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9})
	if _, err := p.Tools(owner, []port.MCPTool{{ServerID: 1, Tool: "echo"}}); err != nil {
		t.Fatalf("owner denied private server: %v", err)
	}
}

func TestProviderRevalidatesURLBeforeCachedConnect(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	p := &Provider{Store: store, Guard: testGuard(), ToolGuard: &guardRecorder{}, Timeout: 5 * time.Second}
	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9})
	if _, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}}); err != nil {
		t.Fatal(err)
	}
	// The server was approved and cached while safe; a later URL change must
	// still be blocked by the runtime guard before the cached client is reused.
	store.server.URL = "http://169.254.169.254/mcp"
	p.Guard = &Guard{AllowInsecure: true}
	if _, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}}); !errors.Is(err, domain.ErrInvalidMCPTarget) {
		t.Fatalf("unsafe runtime target error = %v", err)
	}
}

func TestProviderSanitizesLegacyExposedName(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	p := &Provider{Store: store, Guard: testGuard(), ToolGuard: &guardRecorder{}, Timeout: 5 * time.Second}
	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9})
	ts, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo", Exposed: "bad name"}})
	if err != nil || len(ts) != 1 {
		t.Fatalf("legacy exposed name rejected: %v, %v", ts, err)
	}
	info, err := ts[0].Info(ctx)
	if err != nil || !domain.ValidMCPExposedName(info.Name) {
		t.Fatalf("legacy exposed name was not sanitized: %+v, %v", info, err)
	}
}

func TestAuthorizationDenialIsTypedNonInfra(t *testing.T) {
	srv := newFixtureServer(t)
	store := fixtureStore(t, srv)
	p := &Provider{Store: store, Guard: testGuard(), ToolGuard: denyGuard{}, Timeout: 5 * time.Second, CircuitFailures: 1}
	ctx := tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: 7, AgentID: 9})
	ts, err := p.Tools(ctx, []port.MCPTool{{ServerID: 1, Tool: "echo"}})
	if err != nil {
		t.Fatal(err)
	}
	inner := ts[0].(interface {
		InvokableRun(ctx context.Context, argumentsInJSON string, opts ...einotool.Option) (string, error)
	})
	_, err = inner.InvokableRun(ctx, `{"text":"x"}`)
	if err == nil {
		t.Fatal("denied call succeeded")
	}
	if class, retryable := port.Classify(err); class != port.ClassAuthDenied || retryable {
		t.Fatalf("denial class = %s retryable=%v", class, retryable)
	}
	if mcpFailureIsInfra(err) {
		t.Fatal("authorization denial classified as infrastructure failure")
	}
}

func TestDiscoverReturnsSchemasAndRisk(t *testing.T) {
	srv := newFixtureServer(t)
	p := &Provider{Guard: testGuard(), Timeout: 5 * time.Second}
	res, err := p.Discover(context.Background(), domain.MCPTarget{
		URL: srv.URL, Transport: domain.MCPTransportHTTP,
		AuthType: domain.MCPAuthNone, Visibility: domain.VisibilityPrivate,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Tools) != 2 {
		t.Fatalf("expected 2 tools, got %d", len(res.Tools))
	}
	for _, tool := range res.Tools {
		if tool.SchemaHash == "" || tool.InputSchema == "" {
			t.Fatalf("tool metadata incomplete: %+v", tool)
		}
		if tool.Name == "echo" && tool.Risk != domain.MCPRiskReadOnly {
			t.Fatalf("read-only annotation not honored: %+v", tool)
		}
	}
}

func TestSSRFGuardRejectsPrivateTargets(t *testing.T) {
	g := &Guard{}
	for _, raw := range []string{"http://127.0.0.1:1/mcp", "http://169.254.169.254/mcp", "https://10.0.0.5/mcp"} {
		if err := g.ValidateURL(raw); err == nil {
			t.Fatalf("private target accepted: %s", raw)
		}
	}
	if err := g.ValidateURL("https://example.com/mcp"); err != nil {
		t.Fatalf("public https rejected: %v", err)
	}
}

func TestAuthHeadersSupportsBearerAndCustomHeader(t *testing.T) {
	bearer, err := authHeaders(domain.MCPAuthBearer, "secret-token")
	if err != nil || bearer["Authorization"] != "Bearer secret-token" {
		t.Fatalf("bearer headers: %+v, %v", bearer, err)
	}
	header, err := authHeaders(domain.MCPAuthHeader, `{"name":"X-API-Key","value":"header-secret"}`)
	if err != nil || header["X-API-Key"] != "header-secret" {
		t.Fatalf("custom header: %+v, %v", header, err)
	}
	if _, err := authHeaders(domain.MCPAuthBearer, ""); err == nil {
		t.Fatal("empty bearer token accepted")
	}
	if _, err := authHeaders(domain.MCPAuthHeader, `{"name":"bad header","value":"x"}`); err == nil {
		t.Fatal("invalid header name accepted")
	}
}

func TestDiscoverDoesNotTrustReadOnlyForSharedServers(t *testing.T) {
	srv := newFixtureServer(t)
	p := &Provider{Guard: testGuard(), Timeout: 5 * time.Second}
	for _, visibility := range []string{domain.VisibilityShared, domain.VisibilityPublic, ""} {
		res, err := p.Discover(context.Background(), domain.MCPTarget{
			URL: srv.URL, Transport: domain.MCPTransportHTTP,
			AuthType: domain.MCPAuthNone, Visibility: visibility,
		})
		if err != nil {
			t.Fatalf("%q discover: %v", visibility, err)
		}
		for _, tool := range res.Tools {
			if tool.Name == "echo" && tool.Risk != domain.MCPRiskWrite {
				t.Fatalf("%q server trusted readOnlyHint: %+v", visibility, tool)
			}
		}
	}
}

func TestSanitizeDiscoveredToolsBoundsCountAndDescription(t *testing.T) {
	tools := make([]mcpgo.Tool, 0, maxDiscoveryTools+2)
	for i := 0; i < maxDiscoveryTools+2; i++ {
		tools = append(tools, mcpgo.NewTool(fmt.Sprintf("tool_%d", i)))
	}
	sanitized, err := sanitizeDiscoveredTools(tools)
	if err != nil {
		t.Fatalf("sanitize count: %v", err)
	}
	if len(sanitized) != maxDiscoveryTools {
		t.Fatalf("tool count = %d, want %d", len(sanitized), maxDiscoveryTools)
	}

	long := mcpgo.NewTool("long", mcpgo.WithDescription(strings.Repeat("界", maxToolDescriptionBytes)))
	sanitized, err = sanitizeDiscoveredTools([]mcpgo.Tool{long})
	if err != nil {
		t.Fatalf("sanitize description: %v", err)
	}
	if len(sanitized[0].Description) > maxToolDescriptionBytes || !utf8.ValidString(sanitized[0].Description) {
		t.Fatalf("description not bounded safely: %d bytes", len(sanitized[0].Description))
	}
}

func TestSanitizeDiscoveredToolsRejectsOversizedSchemas(t *testing.T) {
	raw := json.RawMessage(`{"type":"object","properties":{"x":{"description":"` +
		strings.Repeat("a", maxToolSchemaBytes) + `"}}}`)
	if _, err := sanitizeDiscoveredTools([]mcpgo.Tool{
		mcpgo.NewToolWithRawSchema("huge", "desc", raw),
	}); err == nil {
		t.Fatal("oversized schema accepted")
	}

	var total []mcpgo.Tool
	for i := 0; i < 20; i++ {
		schema := json.RawMessage(fmt.Sprintf(`{"type":"object","description":%q}`, strings.Repeat("b", 60<<10)))
		total = append(total, mcpgo.NewToolWithRawSchema(fmt.Sprintf("total_%d", i), "desc", schema))
	}
	if _, err := sanitizeDiscoveredTools(total); err == nil {
		t.Fatal("oversized discovery total accepted")
	}
}

func TestSanitizeDiscoveredToolsRejectsInvalidNames(t *testing.T) {
	if _, err := sanitizeDiscoveredTools([]mcpgo.Tool{mcpgo.NewTool("bad name")}); err == nil {
		t.Fatal("tool name with whitespace accepted")
	}
}

type runtimeToolStub struct {
	info *schema.ToolInfo
}

func (t runtimeToolStub) Info(context.Context) (*schema.ToolInfo, error) { return t.info, nil }

func TestBoundRuntimeToolsCapsCount(t *testing.T) {
	raw := make([]einotool.BaseTool, 0, maxDiscoveryTools+2)
	for i := 0; i < maxDiscoveryTools+2; i++ {
		raw = append(raw, runtimeToolStub{info: &schema.ToolInfo{Name: fmt.Sprintf("tool_%d", i)}})
	}
	got, err := boundRuntimeTools(context.Background(), raw)
	if err != nil {
		t.Fatalf("bound runtime tools: %v", err)
	}
	if len(got) != maxDiscoveryTools {
		t.Fatalf("runtime tool count = %d, want %d", len(got), maxDiscoveryTools)
	}
}

func TestTruncateResultBoundsTextAndNonText(t *testing.T) {
	longText := strings.Repeat("界", maxTextResultBytes)
	result := truncateResult(&mcpgo.CallToolResult{Content: []mcpgo.Content{mcpgo.NewTextContent(longText)}})
	text, ok := result.Content[0].(mcpgo.TextContent)
	if !ok {
		t.Fatalf("text content type = %T", result.Content[0])
	}
	if len(text.Text) > maxTextResultBytes || !utf8.ValidString(text.Text) {
		t.Fatalf("text not bounded safely: %d bytes", len(text.Text))
	}

	image := truncateResult(&mcpgo.CallToolResult{Content: []mcpgo.Content{
		mcpgo.NewImageContent(strings.Repeat("a", maxBinaryResultBytes+1), "image/png"),
	}})
	if _, ok := image.Content[0].(mcpgo.TextContent); !ok {
		t.Fatalf("oversized image kept as %T", image.Content[0])
	}

	audio := truncateResult(&mcpgo.CallToolResult{Content: []mcpgo.Content{
		mcpgo.NewAudioContent(strings.Repeat("a", maxBinaryResultBytes+1), "audio/wav"),
	}})
	if _, ok := audio.Content[0].(mcpgo.TextContent); !ok {
		t.Fatalf("oversized audio kept as %T", audio.Content[0])
	}

	blob := truncateResult(&mcpgo.CallToolResult{Content: []mcpgo.Content{
		mcpgo.NewEmbeddedResource(mcpgo.BlobResourceContents{
			URI: "file:///x", Blob: strings.Repeat("a", maxBinaryResultBytes+1),
		}),
	}})
	embedded, ok := blob.Content[0].(mcpgo.EmbeddedResource)
	if !ok {
		t.Fatalf("embedded content type = %T", blob.Content[0])
	}
	if textResource, ok := embedded.Resource.(mcpgo.TextResourceContents); !ok || !strings.Contains(textResource.Text, "omitted") {
		t.Fatalf("oversized blob not replaced: %#v", embedded.Resource)
	}

	structured := truncateResult(&mcpgo.CallToolResult{
		StructuredContent: strings.Repeat("x", maxResultBytes+1),
	})
	if structured.StructuredContent != nil {
		t.Fatal("oversized structured content kept")
	}
}

func TestTruncateResultEnforcesTotalBudget(t *testing.T) {
	content := make([]mcpgo.Content, 0, 10)
	for i := 0; i < 10; i++ {
		content = append(content, mcpgo.NewTextContent(strings.Repeat("a", maxTextResultBytes)))
	}
	result := truncateResult(&mcpgo.CallToolResult{Content: content})
	if len(result.Content) >= len(content) {
		t.Fatalf("total budget not enforced: %d items", len(result.Content))
	}
	last, ok := result.Content[len(result.Content)-1].(mcpgo.TextContent)
	if !ok || !strings.Contains(last.Text, "truncated") {
		t.Fatalf("missing truncation notice: %#v", result.Content[len(result.Content)-1])
	}
	total := 0
	for _, item := range result.Content {
		total += resultContentBytes(item)
	}
	if total > maxResultBytes+len(last.Text) {
		t.Fatalf("result exceeds total budget: %d bytes", total)
	}
}

func TestTruncateResultPreservesSmallContent(t *testing.T) {
	result := truncateResult(&mcpgo.CallToolResult{Content: []mcpgo.Content{mcpgo.NewTextContent("ok")}})
	text, ok := result.Content[0].(mcpgo.TextContent)
	if !ok || text.Text != "ok" {
		t.Fatalf("small content changed: %#v", result.Content)
	}
}
