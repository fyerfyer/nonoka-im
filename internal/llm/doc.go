// Package llm owns the platform model catalog and resolves a run's direct
// OpenAI-compatible provider endpoint. Provider credentials are referenced by
// environment variable names (key_ref) and never stored in the catalog. key_ref
// values are restricted to the explicit provider-key allowlist in
// LLM_ALLOWED_KEY_REFS (or DefaultAllowedKeyRefs) so unrelated process secrets
// cannot be sent to a provider endpoint.
package llm
