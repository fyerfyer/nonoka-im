// Package mcp connects the agent runtime to platform-registered MCP servers.
// It also implements discovery, SSRF-safe transport and credential isolation
// for the management usecases.
package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	mcpc "github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/client/transport"
	"github.com/mark3labs/mcp-go/mcp"
	"golang.org/x/sync/singleflight"

	mcptool "github.com/cloudwego/eino-ext/components/tool/mcp"
	"github.com/cloudwego/eino/components/tool"
	"github.com/cloudwego/eino/schema"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentmetrics "github.com/fyerfyer/nonoka-im/internal/agent/metrics"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
	"github.com/fyerfyer/nonoka-im/internal/agent/tools"
	"github.com/fyerfyer/nonoka-im/internal/authz"
)

// Store resolves registry entries and per-user connections.
type Store interface {
	GetServerByID(ctx context.Context, id uint64) (*domain.MCPServer, error)
	GetTool(ctx context.Context, serverID uint64, name string) (*domain.MCPTool, error)
	GetConnection(ctx context.Context, serverID uint64, userID int64) (*domain.MCPConnection, error)
	TouchConnection(ctx context.Context, id uint64) error
}

// Sealer decrypts stored MCP credentials.
type Sealer interface {
	Open(sealed string) (string, error)
}

// Target aliases the domain connection target.
type Target = domain.MCPTarget

// DiscoveryResult aliases the domain discovery result.
type DiscoveryResult = domain.MCPDiscoveryResult

// Provider builds guarded Eino tools for the MCP bindings of one agent run and
// provides discovery/health primitives for management usecases.
type Provider struct {
	Store     Store
	Sealer    Sealer
	Guard     *Guard
	ToolGuard tools.Guard
	Timeout   time.Duration
	// IdleTTL closes MCP clients that have not been used for this long.
	IdleTTL time.Duration
	// MaxClients bounds the number of cached connections.
	MaxClients int
	// MaxConcurrentCalls bounds in-flight MCP tool calls per replica across
	// every server. Zero disables the global limit.
	MaxConcurrentCalls int
	// MaxConcurrentPerServer bounds in-flight calls to one MCP server. Zero
	// disables the per-server limit.
	MaxConcurrentPerServer int
	// CircuitFailures opens a per-server circuit after this many consecutive
	// infrastructure failures or timeouts. Zero disables the breaker.
	CircuitFailures int
	// CircuitCooldown is how long an open circuit rejects calls before one
	// half-open probe is allowed. Values <= 0 use 30s when the breaker is on.
	CircuitCooldown time.Duration
	// Metrics optionally records MCP concurrency, call results and circuit
	// state. It is nil-safe.
	Metrics *agentmetrics.Metrics

	mu      sync.Mutex
	clients map[string]*clientEntry
	// sf collapses concurrent first connections for the same server+auth so
	// one cache replacement cannot close a client another run is still using.
	sf      singleflight.Group
	retired []retiredEntry
	// limiter is shared by every tool this provider creates so the caps and
	// circuit state apply per replica, not per run.
	limiter *callLimiter
}

type retiredEntry struct {
	entry   *clientEntry
	closeAt time.Time
}

// mcpRetireGrace keeps a replaced client alive long enough for an in-flight
// tool call (bounded by mcpToolCallTimeout) to finish before it is closed.
const mcpRetireGrace = mcpToolCallTimeout + 5*time.Second

type clientEntry struct {
	client   *mcpc.Client
	tools    map[string]tool.BaseTool // keyed by raw MCP tool name
	server   *domain.MCPServer
	authHash string
	lastUsed time.Time
}

// ExposedName is the runtime tool name for one MCP tool.
func ExposedName(serverID uint64, toolName string) string {
	return domain.MCPExposedName(serverID, toolName)
}

// Tools resolves every binding to a guarded tool. Bindings pointing at
// unknown, disabled, stale or unauthorized tools fail instead of silently
// dropping.
func (p *Provider) Tools(ctx context.Context, bindings []port.MCPTool) ([]tool.BaseTool, error) {
	result := make([]tool.BaseTool, 0, len(bindings))
	limiter := p.toolLimiter()
	for _, binding := range bindings {
		if binding.ServerID == 0 || binding.Tool == "" {
			return nil, fmt.Errorf("invalid mcp binding")
		}
		current, err := p.Store.GetTool(ctx, binding.ServerID, binding.Tool)
		if err != nil {
			return nil, fmt.Errorf("mcp tool %d/%s: %w", binding.ServerID, binding.Tool, err)
		}
		if binding.SchemaHash != "" && current.SchemaHash != binding.SchemaHash {
			return nil, fmt.Errorf("mcp tool %d/%s schema changed; republish the agent", binding.ServerID, binding.Tool)
		}
		entry, err := p.entry(ctx, binding.ServerID)
		if err != nil {
			return nil, err
		}
		raw, ok := entry.tools[binding.Tool]
		if !ok {
			return nil, fmt.Errorf("tool %q not found on mcp server %d", binding.Tool, binding.ServerID)
		}
		exposed := binding.Exposed
		if exposed == "" {
			exposed = ExposedName(binding.ServerID, binding.Tool)
		}
		legacyExposed := ""
		if !domain.ValidMCPExposedName(exposed) {
			// Versions published before names were sanitized still carry raw
			// server tool names. Recompute the canonical name at runtime and keep
			// the old name as an authorization fallback so existing OpenFGA
			// tuples keep working without republishing every agent.
			canonical := ExposedName(binding.ServerID, binding.Tool)
			if canonical == exposed {
				return nil, fmt.Errorf("mcp tool %d/%s has invalid exposed name %q; republish the agent", binding.ServerID, binding.Tool, exposed)
			}
			legacyExposed = exposed
			exposed = canonical
		}
		result = append(result, &guardedTool{
			inner: raw, guard: p.ToolGuard, exposed: exposed, legacyExposed: legacyExposed,
			serverID: binding.ServerID, serverName: mcpServerLabel(binding.ServerID, entry.server.Name),
			limiter: limiter,
		})
	}
	return result, nil
}

// toolLimiter lazily creates the shared limiter from the provider's startup
// configuration. Tools created after this call keep the same limiter, so the
// caps are replica-wide and survive across runs and reconnections.
func (p *Provider) toolLimiter() *callLimiter {
	if p.MaxConcurrentCalls <= 0 && p.MaxConcurrentPerServer <= 0 && p.CircuitFailures <= 0 && p.Metrics == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.limiter == nil {
		p.limiter = newCallLimiter(p.MaxConcurrentCalls, p.MaxConcurrentPerServer, p.CircuitFailures, p.CircuitCooldown, p.Metrics)
	}
	return p.limiter
}

// Discover connects with the supplied target credential (or none) and returns
// the complete tools/list snapshot. It never reads the database.
func (p *Provider) Discover(ctx context.Context, target Target) (*DiscoveryResult, error) {
	if err := p.validateTarget(target); err != nil {
		return nil, err
	}
	cli, listed, _, err := p.connect(ctx, target)
	if err != nil {
		if isAuthError(err) {
			return &DiscoveryResult{NeedsAuth: true}, domain.ErrMCPAuthRequired
		}
		return nil, err
	}
	defer cli.Close()
	out := make([]domain.MCPTool, 0, len(listed))
	for _, t := range listed {
		input, err := toolInputSchema(t)
		if err != nil {
			return nil, err
		}
		output, err := toolOutputSchema(t)
		if err != nil {
			return nil, err
		}
		annotations, err := json.Marshal(t.Annotations)
		if err != nil {
			return nil, fmt.Errorf("encode mcp tool annotations: %w", err)
		}
		hash := sha256.Sum256(append(append(input, output...), annotations...))
		out = append(out, domain.MCPTool{
			Name: t.Name, Description: t.Description,
			InputSchema: string(input), OutputSchema: string(output), Annotations: string(annotations),
			Risk: mcpToolRisk(t, target.Visibility), SchemaHash: hex.EncodeToString(hash[:]), Enabled: true,
			DiscoveredAt: time.Now(), UpdatedAt: time.Now(),
		})
	}
	return &DiscoveryResult{Tools: out}, nil
}

// mcpToolRisk classifies a discovered tool. MCP annotations are controlled by
// the remote server, so readOnlyHint is only trusted for private servers where
// the owner is the sole consumer. Shared and public servers always produce
// write risk: their bindings default to "ask" and every call is recorded in
// the side-effect ledger even if the owner later chooses "auto". Unknown
// annotations are write.
func mcpToolRisk(t mcp.Tool, visibility string) string {
	if visibility != domain.VisibilityPrivate {
		return domain.MCPRiskWrite
	}
	if t.Annotations.ReadOnlyHint != nil && *t.Annotations.ReadOnlyHint {
		// Private servers are consumed only by their owner, so honor the
		// read-only hint (MCP SDKs default destructiveHint to true).
		return domain.MCPRiskReadOnly
	}
	return domain.MCPRiskWrite
}

// Test performs initialize + tools/list and reports whether the target works.
func (p *Provider) Test(ctx context.Context, target Target) error {
	if err := p.validateTarget(target); err != nil {
		return err
	}
	cli, _, _, err := p.connect(ctx, target)
	if err != nil {
		return err
	}
	return cli.Close()
}

func (p *Provider) validateTarget(target Target) error {
	if target.URL == "" {
		return fmt.Errorf("MCP server URL is required")
	}
	if target.Transport != "" && target.Transport != domain.MCPTransportHTTP {
		return fmt.Errorf("unsupported MCP transport %q", target.Transport)
	}
	if p.Guard == nil {
		return fmt.Errorf("MCP network guard unavailable")
	}
	if err := p.Guard.ValidateURL(target.URL); err != nil {
		return fmt.Errorf("%w: %v", domain.ErrInvalidMCPTarget, err)
	}
	return nil
}

func (p *Provider) entry(ctx context.Context, serverID uint64) (*clientEntry, error) {
	run, _ := tools.GetRunContext(ctx)
	server, err := p.Store.GetServerByID(ctx, serverID)
	if err != nil {
		if errors.Is(err, domain.ErrMCPNotFound) {
			p.evict(serverID)
		}
		return nil, err
	}
	if !server.Enabled {
		p.evict(serverID)
		return nil, fmt.Errorf("mcp server %q is disabled", server.Name)
	}
	if server.Visibility != domain.VisibilityPrivate && server.ReviewStatus != domain.ReviewApproved {
		return nil, domain.ErrMCPReviewRequired
	}
	if server.Visibility == domain.VisibilityPrivate &&
		(run.ActorUserID <= 0 || run.ActorUserID != server.OwnerUserID) {
		return nil, fmt.Errorf("mcp server %q is private", server.Name)
	}
	target, err := p.targetForActor(ctx, server, run.ActorUserID)
	if err != nil {
		return nil, err
	}
	// Re-validate at runtime: an approved server whose URL later becomes
	// unsafe must stop working even when a client is already cached.
	if err := p.validateTarget(target); err != nil {
		return nil, err
	}
	authHash := sha256.Sum256([]byte(target.AuthType + "\x00" + target.Credential))
	authHex := hex.EncodeToString(authHash[:])
	key := fmt.Sprintf("%d:%x", serverID, authHash[:8])
	value, err, _ := p.sf.Do(key, func() (any, error) {
		p.mu.Lock()
		if cached, ok := p.clients[key]; ok && sameServerConfig(cached.server, server, cached.authHash, authHex) {
			cached.lastUsed = time.Now()
			p.mu.Unlock()
			return cached, nil
		}
		p.mu.Unlock()

		cli, _, rawTools, err := p.connect(ctx, target)
		if err != nil {
			if isAuthError(err) {
				return nil, domain.ErrMCPAuthRequired
			}
			return nil, err
		}
		entry := &clientEntry{client: cli, tools: make(map[string]tool.BaseTool, len(rawTools)), server: server, authHash: authHex, lastUsed: time.Now()}
		for _, t := range rawTools {
			if info, ierr := t.Info(ctx); ierr == nil && info != nil {
				entry.tools[info.Name] = t
			}
		}
		var retired []*clientEntry
		p.mu.Lock()
		if p.clients == nil {
			p.clients = make(map[string]*clientEntry)
		}
		if old := p.clients[key]; old != nil && old != entry {
			retired = append(retired, old)
		}
		if p.MaxClients > 0 && len(p.clients) >= p.MaxClients {
			var oldestKey string
			var oldest time.Time
			for k, cached := range p.clients {
				if k == key {
					continue
				}
				if oldestKey == "" || cached.lastUsed.Before(oldest) {
					oldestKey, oldest = k, cached.lastUsed
				}
			}
			if oldestKey != "" {
				retired = append(retired, p.clients[oldestKey])
				delete(p.clients, oldestKey)
			}
		}
		p.clients[key] = entry
		p.mu.Unlock()
		p.retire(retired)
		return entry, nil
	})
	if err != nil {
		return nil, err
	}
	entry, _ := value.(*clientEntry)
	if entry == nil {
		return nil, fmt.Errorf("mcp client cache returned no entry")
	}
	p.flushRetired()
	return entry, nil
}

// retire keeps replaced clients alive for a grace period so an in-flight tool
// call can finish. Closing a replaced client immediately could break another
// concurrent run using the same server+credential.
func (p *Provider) retire(entries []*clientEntry) {
	if len(entries) == 0 {
		p.flushRetired()
		return
	}
	now := time.Now()
	p.mu.Lock()
	for _, entry := range entries {
		if entry != nil {
			p.retired = append(p.retired, retiredEntry{entry: entry, closeAt: now.Add(mcpRetireGrace)})
		}
	}
	p.mu.Unlock()
	p.flushRetired()
}

func (p *Provider) flushRetired() {
	now := time.Now()
	p.mu.Lock()
	due := make([]*clientEntry, 0)
	kept := p.retired[:0]
	for _, entry := range p.retired {
		if !now.Before(entry.closeAt) {
			due = append(due, entry.entry)
			continue
		}
		kept = append(kept, entry)
	}
	p.retired = kept
	p.mu.Unlock()
	for _, entry := range due {
		if entry != nil && entry.client != nil {
			entry.client.Close()
		}
	}
}

// targetForActor enforces credential isolation: the owner may use the server
// credential, everyone else must have a personal connection when auth is
// required.
func (p *Provider) targetForActor(ctx context.Context, server *domain.MCPServer, actorID int64) (Target, error) {
	target := Target{URL: server.URL, Transport: server.Transport, AuthType: server.AuthType}
	if server.AuthType == "" || server.AuthType == domain.MCPAuthNone {
		return target, nil
	}
	if actorID > 0 && actorID == server.OwnerUserID && server.CredentialEnc != "" {
		cred, err := p.openCredential(server.CredentialEnc)
		if err != nil {
			return Target{}, err
		}
		target.Credential = cred
		return target, nil
	}
	conn, err := p.Store.GetConnection(ctx, server.ID, actorID)
	if err != nil {
		if errors.Is(err, domain.ErrMCPConnectionNotFound) {
			return Target{}, domain.ErrMCPAuthRequired
		}
		return Target{}, err
	}
	if conn.Status != "connected" {
		return Target{}, domain.ErrMCPAuthRequired
	}
	cred, err := p.openCredential(conn.CredentialEnc)
	if err != nil {
		return Target{}, err
	}
	target.Credential = cred
	if conn.ID > 0 {
		_ = p.Store.TouchConnection(context.WithoutCancel(ctx), conn.ID)
	}
	return target, nil
}

func (p *Provider) openCredential(sealed string) (string, error) {
	if p.Sealer == nil {
		return "", fmt.Errorf("MCP credential sealer unavailable")
	}
	return p.Sealer.Open(sealed)
}

func (p *Provider) connect(ctx context.Context, target Target) (*mcpc.Client, []mcp.Tool, []tool.BaseTool, error) {
	// Every connection path goes through this check so a discovery/health
	// probe cannot be the only line of defense. The dialer still re-checks the
	// resolved IP; this rejects an unsafe URL before any network work.
	if err := p.validateTarget(target); err != nil {
		return nil, nil, nil, err
	}
	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	headers, err := authHeaders(target.AuthType, target.Credential)
	if err != nil {
		return nil, nil, nil, err
	}
	httpClient := p.Guard.HTTPClient(timeout)
	opts := []transport.StreamableHTTPCOption{
		transport.WithHTTPTimeout(timeout),
		transport.WithHTTPBasicClient(httpClient),
	}
	if len(headers) > 0 {
		opts = append(opts, transport.WithHTTPHeaders(headers))
	}
	cli, err := mcpc.NewStreamableHttpClient(target.URL, opts...)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("connect mcp server: %w", err)
	}
	initCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if _, err := cli.Initialize(initCtx, mcp.InitializeRequest{}); err != nil {
		cli.Close()
		return nil, nil, nil, fmt.Errorf("initialize mcp server: %w", err)
	}
	listCtx, cancel2 := context.WithTimeout(ctx, timeout)
	defer cancel2()
	listed, err := cli.ListTools(listCtx, mcp.ListToolsRequest{})
	if err != nil {
		cli.Close()
		return nil, nil, nil, fmt.Errorf("list mcp tools: %w", err)
	}
	sanitized, err := sanitizeDiscoveredTools(listed.Tools)
	if err != nil {
		cli.Close()
		return nil, nil, nil, err
	}
	names := make([]string, 0, len(sanitized))
	for _, t := range sanitized {
		names = append(names, t.Name)
	}
	rawTools, err := mcptool.GetTools(listCtx, &mcptool.Config{
		Cli:          cli,
		ToolNameList: names,
		ToolCallResultHandler: func(_ context.Context, _ string, result *mcp.CallToolResult) (*mcp.CallToolResult, error) {
			return truncateResult(result), nil
		},
	})
	if err != nil {
		cli.Close()
		return nil, nil, nil, fmt.Errorf("discover mcp tools: %w", err)
	}
	rawTools, err = boundRuntimeTools(ctx, rawTools)
	if err != nil {
		cli.Close()
		return nil, nil, nil, err
	}
	return cli, sanitized, rawTools, nil
}

func authHeaders(authType, credential string) (map[string]string, error) {
	switch authType {
	case "", domain.MCPAuthNone:
		return nil, nil
	case domain.MCPAuthBearer:
		if strings.TrimSpace(credential) == "" {
			return nil, domain.ErrMCPAuthRequired
		}
		return map[string]string{"Authorization": "Bearer " + credential}, nil
	case domain.MCPAuthHeader:
		var spec struct {
			Name  string `json:"name"`
			Value string `json:"value"`
		}
		if err := json.Unmarshal([]byte(credential), &spec); err != nil || spec.Name == "" || spec.Value == "" {
			return nil, fmt.Errorf("MCP header credential must be {\"name\":\"X-...\",\"value\":\"...\"}")
		}
		if !validHeaderName(spec.Name) {
			return nil, fmt.Errorf("invalid MCP header name")
		}
		return map[string]string{spec.Name: spec.Value}, nil
	default:
		return nil, fmt.Errorf("unsupported MCP auth type %q", authType)
	}
}

func validHeaderName(name string) bool {
	for _, r := range name {
		if !(r == '-' || r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z') {
			return false
		}
	}
	return name != ""
}

func isAuthError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, domain.ErrMCPAuthRequired) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "401") || strings.Contains(msg, "403") ||
		strings.Contains(msg, "unauthorized") || strings.Contains(msg, "forbidden")
}

// evict retires cached clients for a server (disabled/deleted/reconfigured).
// It must not close them synchronously: another run may still be executing a
// tool call on the old client.
func (p *Provider) evict(serverID uint64) {
	prefix := fmt.Sprintf("%d:", serverID)
	p.mu.Lock()
	var stale []*clientEntry
	for key, entry := range p.clients {
		if strings.HasPrefix(key, prefix) {
			stale = append(stale, entry)
			delete(p.clients, key)
		}
	}
	p.mu.Unlock()
	p.retire(stale)
}

// EvictIdle closes clients unused for longer than IdleTTL.
func (p *Provider) EvictIdle(now time.Time) int {
	if p.IdleTTL <= 0 {
		return 0
	}
	p.mu.Lock()
	var stale []*clientEntry
	for key, entry := range p.clients {
		if now.Sub(entry.lastUsed) > p.IdleTTL {
			stale = append(stale, entry)
			delete(p.clients, key)
		}
	}
	p.mu.Unlock()
	for _, entry := range stale {
		entry.client.Close()
	}
	p.flushRetired()
	return len(stale)
}

func (p *Provider) StartJanitor(ctx context.Context, interval time.Duration) {
	if p.IdleTTL <= 0 {
		return
	}
	if interval <= 0 {
		interval = max(p.IdleTTL/2, time.Minute)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			p.EvictIdle(now)
		}
	}
}

func (p *Provider) Close() {
	p.mu.Lock()
	entries := make([]*clientEntry, 0, len(p.clients)+len(p.retired))
	for key, entry := range p.clients {
		entries = append(entries, entry)
		delete(p.clients, key)
	}
	for _, retired := range p.retired {
		entries = append(entries, retired.entry)
	}
	p.retired = nil
	p.mu.Unlock()
	for _, entry := range entries {
		if entry != nil && entry.client != nil {
			entry.client.Close()
		}
	}
}

func sameServerConfig(snapshot, fresh *domain.MCPServer, oldAuth, newAuth string) bool {
	return oldAuth == newAuth &&
		snapshot.Transport == fresh.Transport &&
		snapshot.URL == fresh.URL &&
		snapshot.ToolsRevision == fresh.ToolsRevision
}

const (
	// Discovery limits bound what a remote MCP server can persist or expose to
	// the model. Tool count is truncated; oversized schemas are rejected because
	// truncating JSON would corrupt them. Descriptions are truncated safely on
	// UTF-8 boundaries.
	maxDiscoveryTools       = 128
	maxToolNameBytes        = 256
	maxToolDescriptionBytes = 8 << 10
	maxToolSchemaBytes      = 64 << 10
	maxToolAnnotationsBytes = 8 << 10
	maxDiscoveryTotalBytes  = 1 << 20

	// Result limits bound the JSON returned by tools/call before Eino marshals
	// it into the model context. Non-text payloads are replaced with a short
	// notice instead of being silently truncated into invalid base64.
	maxResultBytes       = 256 << 10
	maxTextResultBytes   = 64 << 10
	maxBinaryResultBytes = 64 << 10
)

const mcpToolCallTimeout = 20 * time.Second

func sanitizeDiscoveredTools(listed []mcp.Tool) ([]mcp.Tool, error) {
	if len(listed) > maxDiscoveryTools {
		listed = listed[:maxDiscoveryTools]
	}
	out := make([]mcp.Tool, 0, len(listed))
	total := 0
	for _, t := range listed {
		t.Name = strings.TrimSpace(t.Name)
		if err := validateToolName(t.Name); err != nil {
			return nil, err
		}
		t.Description = truncateUTF8BytesWithMarker(t.Description, maxToolDescriptionBytes)
		input, err := toolInputSchema(t)
		if err != nil {
			return nil, fmt.Errorf("mcp tool %q input schema: %w", t.Name, err)
		}
		output, err := toolOutputSchema(t)
		if err != nil {
			return nil, fmt.Errorf("mcp tool %q output schema: %w", t.Name, err)
		}
		annotations, err := json.Marshal(t.Annotations)
		if err != nil {
			return nil, fmt.Errorf("mcp tool %q annotations: %w", t.Name, err)
		}
		if len(input) > maxToolSchemaBytes {
			return nil, fmt.Errorf("mcp tool %q input schema exceeds %d bytes", t.Name, maxToolSchemaBytes)
		}
		if len(output) > maxToolSchemaBytes {
			return nil, fmt.Errorf("mcp tool %q output schema exceeds %d bytes", t.Name, maxToolSchemaBytes)
		}
		if len(annotations) > maxToolAnnotationsBytes {
			return nil, fmt.Errorf("mcp tool %q annotations exceed %d bytes", t.Name, maxToolAnnotationsBytes)
		}
		size := len(t.Name) + len(t.Description) + len(input) + len(output) + len(annotations)
		if total+size > maxDiscoveryTotalBytes {
			return nil, fmt.Errorf("mcp discovery exceeds %d total bytes", maxDiscoveryTotalBytes)
		}
		total += size
		out = append(out, t)
	}
	return out, nil
}

func validateToolName(name string) error {
	if name == "" || len(name) > maxToolNameBytes {
		return fmt.Errorf("mcp tool name is empty or exceeds %d bytes", maxToolNameBytes)
	}
	for _, r := range name {
		if unicode.IsControl(r) || unicode.IsSpace(r) || r == '/' {
			return fmt.Errorf("mcp tool name %q contains invalid characters", name)
		}
	}
	return nil
}

func toolInputSchema(t mcp.Tool) ([]byte, error) {
	return toolSchemaBytes(t.RawInputSchema, t.InputSchema)
}

func toolOutputSchema(t mcp.Tool) ([]byte, error) {
	return toolSchemaBytes(t.RawOutputSchema, t.OutputSchema)
}

func toolSchemaBytes(raw json.RawMessage, fallback any) ([]byte, error) {
	if len(raw) > 0 {
		if !json.Valid(raw) {
			return nil, fmt.Errorf("invalid JSON schema")
		}
		return raw, nil
	}
	return json.Marshal(fallback)
}

// boundRuntimeTools re-checks the Eino tool list (built from a second
// tools/list response) so a server cannot bypass discovery limits by returning
// different schemas during the runtime connection.
func boundRuntimeTools(ctx context.Context, raw []tool.BaseTool) ([]tool.BaseTool, error) {
	limit := len(raw)
	if limit > maxDiscoveryTools {
		limit = maxDiscoveryTools
	}
	out := make([]tool.BaseTool, 0, limit)
	for _, t := range raw {
		if len(out) >= maxDiscoveryTools {
			break
		}
		info, err := t.Info(ctx)
		if err != nil || info == nil {
			continue
		}
		if err := validateRuntimeToolInfo(info); err != nil {
			continue
		}
		out = append(out, t)
	}
	return out, nil
}

func validateRuntimeToolInfo(info *schema.ToolInfo) error {
	if err := validateToolName(info.Name); err != nil {
		return err
	}
	if len(info.Desc) > maxToolDescriptionBytes {
		return fmt.Errorf("mcp tool description exceeds %d bytes", maxToolDescriptionBytes)
	}
	if info.ParamsOneOf == nil {
		return nil
	}
	js, err := info.ParamsOneOf.ToJSONSchema()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(js)
	if err != nil {
		return err
	}
	if len(raw) > maxToolSchemaBytes {
		return fmt.Errorf("mcp tool schema exceeds %d bytes", maxToolSchemaBytes)
	}
	return nil
}

func truncateResult(result *mcp.CallToolResult) *mcp.CallToolResult {
	if result == nil {
		return nil
	}
	bounded := make([]mcp.Content, 0, len(result.Content))
	total := 0
	for _, content := range result.Content {
		content = boundResultContent(content)
		size := resultContentBytes(content)
		if total+size > maxResultBytes {
			bounded = append(bounded, mcp.NewTextContent(fmt.Sprintf("[mcp result truncated after %d bytes]", total)))
			break
		}
		total += size
		bounded = append(bounded, content)
	}
	result.Content = bounded
	if result.StructuredContent != nil {
		if raw, err := json.Marshal(result.StructuredContent); err != nil || len(raw) > maxResultBytes {
			result.StructuredContent = nil
		}
	}
	if len(result.RawStructuredContent) > maxResultBytes {
		result.RawStructuredContent = nil
	}
	if result.Meta != nil {
		if raw, err := json.Marshal(result.Meta); err != nil || len(raw) > maxResultBytes {
			result.Meta = nil
		}
	}
	if len(result.RequestState) > maxResultBytes {
		result.RequestState = ""
	}
	if len(result.InputRequests) > 0 {
		if raw, err := json.Marshal(result.InputRequests); err != nil || len(raw) > maxResultBytes {
			result.InputRequests = nil
		}
	}
	return result
}

func boundResultContent(content mcp.Content) mcp.Content {
	switch c := content.(type) {
	case mcp.TextContent:
		c.Text = truncateUTF8BytesWithMarker(c.Text, maxTextResultBytes)
		return c
	case *mcp.TextContent:
		if c == nil {
			return mcp.NewTextContent("")
		}
		copied := *c
		copied.Text = truncateUTF8BytesWithMarker(copied.Text, maxTextResultBytes)
		return &copied
	case mcp.ImageContent:
		if len(c.Data) > maxBinaryResultBytes {
			return mcp.NewTextContent(fmt.Sprintf("[image omitted: %d bytes]", len(c.Data)))
		}
		return c
	case *mcp.ImageContent:
		if c == nil {
			return mcp.NewTextContent("")
		}
		if len(c.Data) > maxBinaryResultBytes {
			return mcp.NewTextContent(fmt.Sprintf("[image omitted: %d bytes]", len(c.Data)))
		}
		return c
	case mcp.AudioContent:
		if len(c.Data) > maxBinaryResultBytes {
			return mcp.NewTextContent(fmt.Sprintf("[audio omitted: %d bytes]", len(c.Data)))
		}
		return c
	case *mcp.AudioContent:
		if c == nil {
			return mcp.NewTextContent("")
		}
		if len(c.Data) > maxBinaryResultBytes {
			return mcp.NewTextContent(fmt.Sprintf("[audio omitted: %d bytes]", len(c.Data)))
		}
		return c
	case mcp.EmbeddedResource:
		return boundEmbeddedResource(c)
	case *mcp.EmbeddedResource:
		if c == nil {
			return mcp.NewTextContent("")
		}
		bounded := boundEmbeddedResource(*c)
		return &bounded
	default:
		raw, err := json.Marshal(content)
		if err != nil || len(raw) > maxResultBytes {
			return mcp.NewTextContent("[mcp content omitted: unsupported or oversized]")
		}
		return content
	}
}

func boundEmbeddedResource(c mcp.EmbeddedResource) mcp.EmbeddedResource {
	switch r := c.Resource.(type) {
	case mcp.TextResourceContents:
		r.Text = truncateUTF8BytesWithMarker(r.Text, maxTextResultBytes)
		c.Resource = r
	case *mcp.TextResourceContents:
		if r == nil {
			return c
		}
		copied := *r
		copied.Text = truncateUTF8BytesWithMarker(copied.Text, maxTextResultBytes)
		c.Resource = &copied
	case mcp.BlobResourceContents:
		if len(r.Blob) > maxBinaryResultBytes {
			return mcp.NewEmbeddedResource(mcp.TextResourceContents{
				URI: r.URI, MIMEType: "text/plain",
				Text: fmt.Sprintf("[embedded resource omitted: %d bytes]", len(r.Blob)),
			})
		}
	case *mcp.BlobResourceContents:
		if r == nil {
			return c
		}
		if len(r.Blob) > maxBinaryResultBytes {
			return mcp.NewEmbeddedResource(mcp.TextResourceContents{
				URI: r.URI, MIMEType: "text/plain",
				Text: fmt.Sprintf("[embedded resource omitted: %d bytes]", len(r.Blob)),
			})
		}
	}
	return c
}

func resultContentBytes(content mcp.Content) int {
	raw, err := json.Marshal(content)
	if err != nil {
		return maxResultBytes
	}
	return len(raw)
}

func truncateUTF8BytesWithMarker(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if len(s) <= max {
		return s
	}
	const marker = "...[truncated]"
	if max <= len(marker) {
		return truncateUTF8Bytes(s, max)
	}
	return truncateUTF8Bytes(s, max-len(marker)) + marker
}

func truncateUTF8Bytes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	if len(s) <= max {
		return s
	}
	b := []byte(s)[:max]
	for len(b) > 0 && !utf8.Valid(b) {
		b = b[:len(b)-1]
	}
	return string(b)
}

// toolDenied distinguishes a policy denial from an authorization outage. The
// denial must be a non-infra typed error so it never opens the server circuit.
func toolDenied(guard tools.Guard, err error) bool {
	if errors.Is(err, authz.ErrDenied) {
		return true
	}
	classifier, ok := guard.(tools.DeniedClassifier)
	return ok && classifier.IsDenied(err)
}

// guardedTool renames an MCP tool to its exposed name and authorizes every
// call through the shared guard. MCP tools carry no IM resource, so the
// resource scope is "external".
type guardedTool struct {
	inner   tool.BaseTool
	guard   tools.Guard
	exposed string
	// legacyExposed is the pre-sanitization name stored in old agent versions.
	// Authorization falls back to it so existing OpenFGA tuple bindings remain
	// valid until the agent is republished.
	legacyExposed string
	serverID      uint64
	serverName    string
	limiter       *callLimiter
}

func (g *guardedTool) Info(ctx context.Context) (*schema.ToolInfo, error) {
	info, err := g.inner.Info(ctx)
	if err != nil || info == nil {
		return info, err
	}
	copied := *info
	copied.Name = g.exposed
	return &copied, nil
}

func (g *guardedTool) InvokableRun(ctx context.Context, argumentsInJSON string, opts ...tool.Option) (out string, err error) {
	rc, ok := tools.GetRunContext(ctx)
	if !ok {
		return "", fmt.Errorf("run context missing")
	}
	if g.guard == nil {
		return "", fmt.Errorf("tool authorization unavailable")
	}
	err = g.guard.CanExecuteTool(ctx, rc.ActorUserID, rc.AgentID, g.exposed, rc.Topic, "external", "")
	if err != nil && g.legacyExposed != "" {
		// Old agent versions were published with the raw MCP tool name. Their
		// OpenFGA binding still uses that name even though the model now sees the
		// sanitized one.
		err = g.guard.CanExecuteTool(ctx, rc.ActorUserID, rc.AgentID, g.legacyExposed, rc.Topic, "external", "")
	}
	if err != nil {
		if toolDenied(g.guard, err) {
			// Policy denials are terminal and say nothing about server health.
			// The typed class keeps the MCP circuit breaker from opening.
			return "", &port.Error{Class: port.ClassAuthDenied, Err: fmt.Errorf("tool %s not authorized", g.exposed)}
		}
		return "", &port.Error{Class: port.ClassTransientInfra, Err: err}
	}
	inner, ok := g.inner.(tool.InvokableTool)
	if !ok {
		return "", fmt.Errorf("mcp tool %s is not invokable", g.exposed)
	}
	ctx, cancel := context.WithTimeout(ctx, mcpToolCallTimeout)
	defer cancel()
	permit, err := g.limiter.acquire(ctx, g.serverID, g.serverName)
	if err != nil {
		return "", err
	}
	defer func() { permit.Done(err) }()
	return inner.InvokableRun(ctx, argumentsInJSON, opts...)
}
