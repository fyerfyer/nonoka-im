package domain

import "time"

// Model is one curated entry in the platform model catalog.
//
// ModelKey is the provider-local model identifier sent in inference requests
// (for example "deepseek-flash"). BaseURL is the provider's OpenAI-compatible
// endpoint (for example "https://api.deepseek.com/v1") and KeyRef names the
// environment variable that holds the provider credential. Credential values
// are never stored in the catalog or exposed by the API.
type Model struct {
	ID                         uint64
	ModelKey                   string
	Provider                   string
	BaseURL                    string
	KeyRef                     string
	MaxTokensField             string
	ReasoningEffort            string
	DisplayName                string
	Icon                       string
	ContextWindow              int
	MaxOutputTokens            int
	SupportsTools              bool
	SupportsVision             bool
	SupportsReasoning          bool
	InputPricePerMTok          float64
	OutputPricePerMTok         float64
	InputCacheReadPricePerMTok float64
	Enabled                    bool
	Curated                    bool
	Recommended                bool
	SortOrder                  int
	CreatedAt                  time.Time
	UpdatedAt                  time.Time
}

// ModelInput creates a catalog entry. Admin-only; provider credentials are
// referenced by KeyRef rather than supplied as values.
type ModelInput struct {
	ModelKey                   string
	Provider                   string
	BaseURL                    string
	KeyRef                     string
	MaxTokensField             string
	ReasoningEffort            string
	DisplayName                string
	Icon                       string
	ContextWindow              int
	MaxOutputTokens            int
	SupportsTools              bool
	SupportsVision             bool
	SupportsReasoning          bool
	InputPricePerMTok          float64
	OutputPricePerMTok         float64
	InputCacheReadPricePerMTok float64
	Enabled                    bool
	Curated                    bool
	Recommended                bool
	SortOrder                  int
}

// ModelUpdate is a partial update of a catalog entry. Nil fields keep their
// current value; pointers also allow clearing optional strings.
type ModelUpdate struct {
	ModelKey                   *string
	Provider                   *string
	BaseURL                    *string
	KeyRef                     *string
	MaxTokensField             *string
	ReasoningEffort            *string
	DisplayName                *string
	Icon                       *string
	ContextWindow              *int
	MaxOutputTokens            *int
	SupportsTools              *bool
	SupportsVision             *bool
	SupportsReasoning          *bool
	InputPricePerMTok          *float64
	OutputPricePerMTok         *float64
	InputCacheReadPricePerMTok *float64
	Enabled                    *bool
	Curated                    *bool
	Recommended                *bool
	SortOrder                  *int
}

const (
	// MaxTokensFieldMaxTokens is the widely supported Chat Completions field.
	MaxTokensFieldMaxTokens = "max_tokens"
	// MaxTokensFieldCompletion is OpenAI's newer output limit field. Some
	// compatible providers accept but ignore it, so it is opt-in per model.
	MaxTokensFieldCompletion = "max_completion_tokens"
)
