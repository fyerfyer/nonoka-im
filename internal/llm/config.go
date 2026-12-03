package llm

import (
	"os"
	"strconv"
	"strings"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

// DefaultAllowedKeyRefs is the safe provider-credential allowlist used when
// LLM_ALLOWED_KEY_REFS is unset. Only named provider API keys belong here;
// generic application secrets (POSTGRES_DSN, AGENT_SECRET_KEY, ...) must never
// be added.
var DefaultAllowedKeyRefs = []string{
	"DEEPSEEK_API_KEY",
	"OPENAI_API_KEY",
	"OPENROUTER_API_KEY",
	"ANTHROPIC_API_KEY",
	"GEMINI_API_KEY",
	"MISTRAL_API_KEY",
	"GROQ_API_KEY",
	"XAI_API_KEY",
	"TOGETHER_API_KEY",
	"FIREWORKS_API_KEY",
	"AZURE_OPENAI_API_KEY",
	"PERPLEXITY_API_KEY",
	"COHERE_API_KEY",
}

// ConfigFromEnv builds the catalog configuration from LLM_BOOTSTRAP_* and
// LLM_ALLOWED_KEY_REFS env variables. Secrets are referenced by KeyRef; their
// values are never read here.
func ConfigFromEnv() Config {
	provider := strings.TrimSpace(os.Getenv("LLM_BOOTSTRAP_PROVIDER"))
	if provider == "" {
		provider = "deepseek"
	}
	def := providerDefault(provider)

	modelKey := envString("LLM_BOOTSTRAP_MODEL", def.Model)
	contextWindow := envInt("LLM_BOOTSTRAP_CONTEXT_WINDOW", defaultContextWindow(provider, modelKey))
	maxOutput := envInt("LLM_BOOTSTRAP_MAX_OUTPUT_TOKENS", 8192)

	inputPrice := envFloat("LLM_BOOTSTRAP_INPUT_PRICE_PER_MTOK", defaultInputPrice(provider, modelKey))
	outputPrice := envFloat("LLM_BOOTSTRAP_OUTPUT_PRICE_PER_MTOK", defaultOutputPrice(provider, modelKey))
	cacheReadPrice := envFloat("LLM_BOOTSTRAP_INPUT_CACHE_READ_PRICE_PER_MTOK", defaultCacheReadPrice(provider, modelKey))

	return Config{Seed: SeedConfig{
		Enabled:                    envBool("LLM_BOOTSTRAP_ENABLED", true),
		Provider:                   provider,
		BaseURL:                    envString("LLM_BOOTSTRAP_BASE_URL", def.BaseURL),
		KeyRef:                     envString("LLM_BOOTSTRAP_KEY_REF", def.KeyRef),
		ModelKey:                   modelKey,
		DisplayName:                envString("LLM_BOOTSTRAP_DISPLAY_NAME", defaultDisplayName(provider, modelKey)),
		MaxTokensField:             envString("LLM_BOOTSTRAP_MAX_TOKENS_FIELD", domain.MaxTokensFieldMaxTokens),
		ReasoningEffort:            strings.TrimSpace(os.Getenv("LLM_BOOTSTRAP_REASONING_EFFORT")),
		ContextWindow:              contextWindow,
		MaxOutputTokens:            maxOutput,
		SupportsTools:              envBool("LLM_BOOTSTRAP_SUPPORTS_TOOLS", true),
		SupportsVision:             envBool("LLM_BOOTSTRAP_SUPPORTS_VISION", false),
		InputPricePerMTok:          inputPrice,
		OutputPricePerMTok:         outputPrice,
		InputCacheReadPricePerMTok: cacheReadPrice,
	}, AllowedKeyRefs: envList("LLM_ALLOWED_KEY_REFS")}
}

func defaultContextWindow(provider, modelKey string) int {
	if provider == "deepseek" && strings.HasPrefix(modelKey, "deepseek-") {
		return 1_048_576
	}
	return 65536
}

func defaultDisplayName(provider, modelKey string) string {
	switch {
	case provider == "deepseek" && modelKey == "deepseek-flash":
		return "DeepSeek Flash"
	case provider == "deepseek" && modelKey == "deepseek-v4-pro":
		return "DeepSeek V4 Pro"
	case modelKey == "":
		return provider
	default:
		return modelKey
	}
}

func defaultInputPrice(provider, modelKey string) float64 {
	if provider == "deepseek" && modelKey == "deepseek-flash" {
		return 0.30 // peak cache-miss list price; used for estimates only
	}
	return 0
}

func defaultOutputPrice(provider, modelKey string) float64 {
	if provider == "deepseek" && modelKey == "deepseek-flash" {
		return 1.20
	}
	return 0
}

func defaultCacheReadPrice(provider, modelKey string) float64 {
	if provider == "deepseek" && modelKey == "deepseek-flash" {
		return 0.006
	}
	return 0
}

func envString(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
}

func envFloat(key string, fallback float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v < 0 {
		return fallback
	}
	return v
}

func envBool(key string, fallback bool) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return fallback
	}
	return v
}

func envList(key string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if value := strings.TrimSpace(part); value != "" {
			out = append(out, value)
		}
	}
	return out
}
