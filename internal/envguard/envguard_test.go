package envguard

import (
	"strings"
	"testing"
)

func TestIsProduction(t *testing.T) {
	for _, env := range []string{"production", " Production ", "PRODUCTION"} {
		if !IsProduction(env) {
			t.Fatalf("IsProduction(%q) = false", env)
		}
	}
	for _, env := range []string{"", "dev", "demo", "staging"} {
		if IsProduction(env) {
			t.Fatalf("IsProduction(%q) = true", env)
		}
	}
}

func TestWeak(t *testing.T) {
	weak := []string{
		"",
		"nonoka-local-agent-worker-jwt-secret-change-me",
		"nonoka-local-agent-secret-key-change-me",
		"nonoka-local-internal-push-token",
		"change-me-shared-internal-push-token",
		"docker-jwt-secret-do-not-use-in-production",
		"CHANGEME",
	}
	for _, value := range weak {
		if !Weak(value) {
			t.Fatalf("Weak(%q) = false, want true", value)
		}
	}
	strong := []string{
		strings.Repeat("a", 32),
		"8f14e45fceea167a5a36dedd4bea2543",
		"a-random-token-that-is-not-a-placeholder",
	}
	for _, value := range strong {
		if Weak(value) {
			t.Fatalf("Weak(%q) = true, want false", value)
		}
	}
}

func TestValidateProductionRejectsDemoDefaults(t *testing.T) {
	demo := map[string]string{
		"AGENT_WORKER_JWT_SECRET": "nonoka-local-agent-worker-jwt-secret-change-me",
		"AGENT_SECRET_KEY":        "nonoka-local-agent-secret-key-change-me",
		"BOT_SECRET_KEY":          "nonoka-local-agent-secret-key-change-me",
		"INTERNAL_PUSH_TOKEN":     "nonoka-local-internal-push-token",
	}
	for name, value := range demo {
		t.Run(name, func(t *testing.T) {
			opts := Options{
				Env:    "production",
				Getenv: func(key string) string { return map[string]string{name: value}[key] },
			}
			err := opts.Validate(Secret{Name: name, Required: true, MinLength: 32})
			if err == nil {
				t.Fatalf("%s: expected error for demo value", name)
			}
			if !strings.Contains(err.Error(), "weak") && !strings.Contains(err.Error(), "demo") {
				t.Fatalf("%s: unexpected error: %v", name, err)
			}
		})
	}
}

func TestValidateProductionRequiresSecrets(t *testing.T) {
	opts := Options{Env: "production"}
	err := opts.Validate(
		Secret{Name: "AGENT_WORKER_JWT_SECRET", Required: true, MinLength: 32},
		Secret{Name: "INTERNAL_PUSH_TOKEN", Required: true, MinLength: 32},
	)
	if err == nil {
		t.Fatal("expected missing required secret error")
	}
	if !strings.Contains(err.Error(), "AGENT_WORKER_JWT_SECRET") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateProductionRejectsShortValues(t *testing.T) {
	opts := Options{
		Env:    "production",
		Getenv: func(string) string { return "short-secret" },
	}
	err := opts.Validate(Secret{Name: "AGENT_SECRET_KEY", Required: true, MinLength: 32})
	if err == nil || !strings.Contains(err.Error(), "at least 32 bytes") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateProductionAcceptsStrongValues(t *testing.T) {
	values := map[string]string{
		"AGENT_WORKER_JWT_SECRET": strings.Repeat("j", 32),
		"AGENT_SECRET_KEY":        strings.Repeat("s", 32),
		"BOT_SECRET_KEY":          strings.Repeat("b", 32),
		"INTERNAL_PUSH_TOKEN":     strings.Repeat("p", 32),
	}
	opts := Options{
		Env:    "production",
		Getenv: func(key string) string { return values[key] },
	}
	err := opts.Validate(
		Secret{Name: "AGENT_WORKER_JWT_SECRET", Required: true, MinLength: 32},
		Secret{Name: "AGENT_SECRET_KEY", Required: true, MinLength: 32},
		Secret{Name: "BOT_SECRET_KEY", Required: true, MinLength: 32},
		Secret{Name: "INTERNAL_PUSH_TOKEN", Required: true, MinLength: 32},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateLocalWarnsOnly(t *testing.T) {
	var warnings []string
	opts := Options{
		Env:    "dev",
		Getenv: func(string) string { return "nonoka-local-internal-push-token" },
		Warnf: func(format string, args ...any) {
			warnings = append(warnings, format)
		},
	}
	err := opts.Validate(Secret{Name: "INTERNAL_PUSH_TOKEN", Required: true, MinLength: 32})
	if err != nil {
		t.Fatalf("local validation returned error: %v", err)
	}
	if len(warnings) != 1 {
		t.Fatalf("warnings = %d, want 1", len(warnings))
	}
}

func TestValidateFallback(t *testing.T) {
	values := map[string]string{"AGENT_SECRET_KEY": strings.Repeat("s", 32)}
	opts := Options{
		Env:    "production",
		Getenv: func(key string) string { return values[key] },
	}
	err := opts.Validate(Secret{
		Name: "BOT_SECRET_KEY", Fallback: "AGENT_SECRET_KEY", Required: true, MinLength: 32,
	})
	if err != nil {
		t.Fatalf("fallback rejected: %v", err)
	}

	empty := Options{Env: "production"}
	err = empty.Validate(Secret{
		Name: "BOT_SECRET_KEY", Fallback: "AGENT_SECRET_KEY", Required: true, MinLength: 32,
	})
	if err == nil {
		t.Fatal("expected error when primary and fallback are empty")
	}
	if !strings.Contains(err.Error(), "BOT_SECRET_KEY") {
		t.Fatalf("unexpected error: %v", err)
	}
}
