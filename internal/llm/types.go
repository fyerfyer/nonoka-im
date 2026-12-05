package llm

import (
	"errors"
	"time"
)

var (
	ErrInvalidInput        = errors.New("invalid model input")
	ErrForbidden           = errors.New("platform admin required")
	ErrNotFound            = errors.New("model not found")
	ErrConflict            = errors.New("model already exists")
	ErrModelInUse          = errors.New("model is referenced by an agent")
	ErrKeyMissing          = errors.New("provider key is not configured")
	ErrProviderRejected    = errors.New("provider rejected the request")
	ErrProviderUnavailable = errors.New("provider is unavailable")
)

// SeedConfig describes the optional first-run catalog entry. It is read from
// LLM_BOOTSTRAP_* environment variables; operators can edit the row later.
type SeedConfig struct {
	Enabled                    bool
	Provider                   string
	BaseURL                    string
	KeyRef                     string
	ModelKey                   string
	DisplayName                string
	MaxTokensField             string
	ReasoningEffort            string
	ContextWindow              int
	MaxOutputTokens            int
	SupportsTools              bool
	SupportsVision             bool
	InputPricePerMTok          float64
	OutputPricePerMTok         float64
	InputCacheReadPricePerMTok float64
}

// Config is the catalog service configuration. Retry and HTTP tuning belong to
// the runtime adapter, not the catalog.
type Config struct {
	Seed SeedConfig
	// AllowedKeyRefs is the explicit allowlist of environment variable names
	// that key_ref may reference. It prevents a platform admin from pointing a
	// catalog row at unrelated process secrets (for example POSTGRES_DSN) and
	// sending them to an arbitrary endpoint. Empty uses
	// DefaultAllowedKeyRefs.
	AllowedKeyRefs []string
	// AllowMissingKey resolves an endpoint with an empty credential instead of
	// failing when key_ref is not configured. It exists for the fake Agent
	// runtime used by load tests and the K8s lab, where no model call is made.
	// Production must leave it false so a missing provider secret fails closed
	// before a run starts.
	AllowMissingKey bool
}

// ProbeModel is one model returned by a provider's GET /v1/models endpoint.
type ProbeModel struct {
	ModelKey        string
	OwnedBy         string
	ContextWindow   int
	MaxOutputTokens int
	SupportsVision  bool
}

// ProviderDefaults are used by the bootstrap seed when only the provider name
// is configured.
type ProviderDefaults struct {
	BaseURL string
	KeyRef  string
	Model   string
}

var providerDefaults = map[string]ProviderDefaults{
	"deepseek": {
		BaseURL: "https://api.deepseek.com/v1",
		KeyRef:  "DEEPSEEK_API_KEY",
		Model:   "deepseek-flash",
	},
	"openai": {
		BaseURL: "https://api.openai.com/v1",
		KeyRef:  "OPENAI_API_KEY",
		Model:   "gpt-4o-mini",
	},
	"openrouter": {
		BaseURL: "https://openrouter.ai/api/v1",
		KeyRef:  "OPENROUTER_API_KEY",
		Model:   "openai/gpt-4o-mini",
	},
}

func providerDefault(provider string) ProviderDefaults {
	return providerDefaults[provider]
}

// HTTPTimeout bounds provider discovery calls.
const probeTimeout = 15 * time.Second
