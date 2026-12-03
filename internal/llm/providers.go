package llm

import (
	"os"
	"strings"
)

// EnvKeyResolver resolves a key_ref from the process environment.
type EnvKeyResolver struct{}

func (EnvKeyResolver) Resolve(ref string) (string, bool) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", true
	}
	value := strings.TrimSpace(os.Getenv(ref))
	return value, value != ""
}

// StaticKeyResolver is used by tests and embedders that do not use env vars.
type StaticKeyResolver map[string]string

func (r StaticKeyResolver) Resolve(ref string) (string, bool) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", true
	}
	value := strings.TrimSpace(r[ref])
	return value, value != ""
}

// KeyConfigured reports whether a catalog row's key reference can be resolved.
// An empty key_ref means the endpoint does not require authentication.
func (s *Service) KeyConfigured(ref string) bool {
	if s == nil || s.Keys == nil {
		return false
	}
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return true
	}
	if err := s.validateKeyRef(ref); err != nil {
		return false
	}
	_, ok := s.Keys.Resolve(ref)
	return ok
}

func normalizeProvider(provider string) string {
	return strings.ToLower(strings.TrimSpace(provider))
}

func supportedMaxTokensField(value string) bool {
	switch value {
	case "", "max_tokens", "max_completion_tokens":
		return true
	default:
		return false
	}
}

func supportedReasoningEffort(value string) bool {
	switch value {
	case "", "none", "minimal", "low", "medium", "high", "max":
		return true
	default:
		return false
	}
}
