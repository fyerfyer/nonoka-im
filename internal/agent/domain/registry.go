package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"
)

const (
	VisibilityPrivate = "private"
	VisibilityShared  = "shared"
	VisibilityPublic  = "public"

	ReviewPending  = "pending"
	ReviewApproved = "approved"
	ReviewRejected = "rejected"

	MCPHealthUnknown   = "unknown"
	MCPHealthHealthy   = "healthy"
	MCPHealthNeedsAuth = "needs_auth"
	MCPHealthError     = "error"

	MCPTransportHTTP = "streamable_http"

	MCPAuthNone   = "none"
	MCPAuthBearer = "bearer"
	MCPAuthHeader = "header"

	MCPRiskReadOnly = "read_only"
	MCPRiskWrite    = "write"

	SkillVersionPublished  = "published"
	SkillVersionDeprecated = "deprecated"
)

// MCPServer is a user- or platform-owned remote MCP server. Provider
// credentials stay encrypted and are never returned by the API.
type MCPServer struct {
	ID            uint64
	OwnerUserID   int64
	Name          string
	DisplayName   string
	Description   string
	Transport     string // streamable_http
	URL           string
	AuthType      string // none | bearer | header
	CredentialEnc string
	Visibility    string // private | shared | public
	ReviewStatus  string // pending | approved | rejected
	ReviewReason  string
	ReviewBy      int64
	ReviewAt      *time.Time
	HealthStatus  string // unknown | healthy | needs_auth | error
	LastCheckedAt *time.Time
	LastError     string
	Enabled       bool
	ToolsRevision int64
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// MCPTool is one discovered tool under an MCP server.
type MCPTool struct {
	ID           uint64
	ServerID     uint64
	Name         string
	Description  string
	InputSchema  string
	OutputSchema string
	Annotations  string
	Risk         string // read_only | write
	SchemaHash   string
	Enabled      bool
	DiscoveredAt time.Time
	UpdatedAt    time.Time
}

// MCPExposedNameMaxLen is the provider limit for a model-facing tool name.
const MCPExposedNameMaxLen = 64

// MCPExposedName is the model-facing name of one MCP tool. The server ID makes
// it stable across owners with identical server names. Provider tool names may
// only contain [A-Za-z0-9_-] and are capped at 64 characters, so invalid runes
// are replaced deterministically. Names that had to be rewritten or shortened
// carry a short hash suffix to keep distinct remote tools distinct.
func MCPExposedName(serverID uint64, tool string) string {
	prefix := fmt.Sprintf("mcp_%d_", serverID)
	cleaned := make([]byte, 0, len(tool))
	rewritten := false
	for i := 0; i < len(tool); i++ {
		c := tool[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			cleaned = append(cleaned, c)
			continue
		}
		cleaned = append(cleaned, '_')
		rewritten = true
	}
	if len(cleaned) == 0 {
		cleaned = []byte("tool")
	}
	maxToolLen := MCPExposedNameMaxLen - len(prefix)
	if maxToolLen < 1 {
		maxToolLen = 1
	}
	if !rewritten && len(cleaned) <= maxToolLen {
		return prefix + string(cleaned)
	}
	sum := sha256.Sum256([]byte(tool))
	suffix := "_" + hex.EncodeToString(sum[:4])
	keep := maxToolLen - len(suffix)
	if keep < 0 {
		keep = 0
	}
	if len(cleaned) > keep {
		cleaned = cleaned[:keep]
	}
	return prefix + string(cleaned) + suffix
}

// ValidMCPExposedName reports whether a model-facing MCP tool name satisfies
// the provider constraints.
func ValidMCPExposedName(name string) bool {
	if len(name) == 0 || len(name) > MCPExposedNameMaxLen {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}

// EffectiveMCPToolRisk applies the platform trust policy. Annotations on shared
// and public servers are server-controlled, so those tools are always write
// regardless of what was stored earlier. Only private servers may keep a
// read_only classification. This also protects legacy rows discovered before
// the policy tightened.
func EffectiveMCPToolRisk(visibility, storedRisk string) string {
	if visibility != VisibilityPrivate {
		return MCPRiskWrite
	}
	if storedRisk == MCPRiskReadOnly {
		return MCPRiskReadOnly
	}
	return MCPRiskWrite
}

// MCPTarget is one concrete MCP connection target (server-level or per-user).
// Visibility is carried into discovery so the adapter can decide whether the
// server's self-declared annotations are trusted for risk classification.
type MCPTarget struct {
	URL        string
	Transport  string
	AuthType   string
	Credential string
	Visibility string
}

// MCPDiscoveryResult is one tools/list snapshot plus the health outcome.
type MCPDiscoveryResult struct {
	Tools     []MCPTool
	NeedsAuth bool
}

// MCPConnection is one user's credential for one MCP server. It is deliberately
// separate from the server-level credential so shared servers never reuse the
// owner's identity for another actor.
type MCPConnection struct {
	ID            uint64
	ServerID      uint64
	UserID        int64
	AuthType      string
	CredentialEnc string
	Status        string // connected | needs_auth | error
	ExpiresAt     *time.Time
	LastUsedAt    *time.Time
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// Skill is the stable, versioned skill identity. Versions are immutable.
type Skill struct {
	ID            uint64
	OwnerUserID   int64
	Slug          string
	DisplayName   string
	Description   string
	Visibility    string // private | shared | public
	ReviewStatus  string // pending | approved | rejected
	LatestVersion int64
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// SkillVersion is one immutable SKILL.md snapshot.
type SkillVersion struct {
	ID           uint64
	SkillID      uint64
	Version      int64
	Content      string
	FrontMatter  string
	Checksum     string
	Status       string // published | deprecated
	ReviewStatus string // pending | approved | rejected
	ReviewReason string
	ReviewBy     int64
	ReviewAt     *time.Time
	CreatedBy    int64
	CreatedAt    time.Time
	UpdatedAt    time.Time
}
