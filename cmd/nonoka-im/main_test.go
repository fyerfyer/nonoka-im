package main

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/conf"

	"github.com/go-kratos/kratos/v2/config"
	"github.com/go-kratos/kratos/v2/config/file"
)

func TestWeakJWTSecret(t *testing.T) {
	weak := []string{
		"",
		"short",
		"change-me-in-production-use-random-string",
		"docker-jwt-secret-do-not-use-in-production",
	}
	for _, secret := range weak {
		if !weakJWTSecret(secret) {
			t.Fatalf("secret %q should be weak", secret)
		}
	}
	strong := strings.Repeat("x", 32)
	if weakJWTSecret(strong) {
		t.Fatal("32-byte random-looking secret should not be weak")
	}
}

func safeProductionConfig() *conf.Bootstrap {
	return &conf.Bootstrap{
		Auth:    &conf.Auth{JwtSecret: strings.Repeat("x", 32)},
		Gateway: &conf.GatewayConfig{AllowedOrigins: []string{"https://im.example.com"}},
	}
}

func safeProductionEnv() map[string]string {
	return map[string]string{
		"OBSERVABILITY_PPROF_DISABLED": "1",
		"INTERNAL_PUSH_TOKEN":          "internal-secret",
	}
}

func envGetter(env map[string]string) func(string) string {
	return func(key string) string { return env[key] }
}

func hasIssue(issues []string, substr string) bool {
	for _, issue := range issues {
		if strings.Contains(issue, substr) {
			return true
		}
	}
	return false
}

func TestProductionConfigViolationsSafe(t *testing.T) {
	issues := productionConfigViolations(safeProductionConfig(), envGetter(safeProductionEnv()))
	if len(issues) != 0 {
		t.Fatalf("safe production config reported issues: %v", issues)
	}
}

func TestProductionConfigViolationsFailsClosed(t *testing.T) {
	bc := &conf.Bootstrap{Auth: &conf.Auth{JwtSecret: ""}}
	issues := productionConfigViolations(bc, envGetter(nil))
	for _, want := range []string{"jwt_secret", "allowed_origins", "pprof", "INTERNAL_PUSH_TOKEN"} {
		if !hasIssue(issues, want) {
			t.Fatalf("missing issue containing %q in %v", want, issues)
		}
	}
	if len(issues) != 4 {
		t.Fatalf("issues = %v, want 4", issues)
	}
}

func TestProductionConfigViolationsPPROFTokenOrDisable(t *testing.T) {
	withToken := safeProductionEnv()
	delete(withToken, "OBSERVABILITY_PPROF_DISABLED")
	withToken["OBSERVABILITY_PPROF_TOKEN"] = "pprof-secret"
	if issues := productionConfigViolations(safeProductionConfig(), envGetter(withToken)); len(issues) != 0 {
		t.Fatalf("pprof token should satisfy production gate: %v", issues)
	}

	disabled := safeProductionEnv()
	disabled["OBSERVABILITY_PPROF_DISABLED"] = "true"
	delete(disabled, "OBSERVABILITY_PPROF_TOKEN")
	if issues := productionConfigViolations(safeProductionConfig(), envGetter(disabled)); len(issues) != 0 {
		t.Fatalf("pprof disable should satisfy production gate: %v", issues)
	}
}

func TestProductionConfigViolationsRejectWeakSharedSecrets(t *testing.T) {
	env := safeProductionEnv()
	env["INTERNAL_PUSH_TOKEN"] = "nonoka-local-internal-push-token"
	env["AGENT_WORKER_JWT_SECRET"] = "nonoka-local-agent-worker-jwt-secret-change-me"
	issues := productionConfigViolations(safeProductionConfig(), envGetter(env))
	if !hasIssue(issues, "INTERNAL_PUSH_TOKEN") || !hasIssue(issues, "AGENT_WORKER_JWT_SECRET") {
		t.Fatalf("weak shared secrets not rejected: %v", issues)
	}
}

func TestConfigFilesDefineGatewayAdmission(t *testing.T) {
	files := []string{
		"config.yaml",
		"config.docker.yaml",
		"config.scale.yaml",
		"config.perf.yaml",
		"config.test.yaml",
		"config.test.gateway1.yaml",
		"config.test.gateway2.yaml",
		"config.cluster.yaml",
	}
	for _, name := range files {
		t.Run(name, func(t *testing.T) {
			c := config.New(config.WithSource(file.NewSource(filepath.Join("..", "..", "configs", name))))
			defer c.Close()
			if err := c.Load(); err != nil {
				t.Fatalf("load %s: %v", name, err)
			}
			var bc conf.Bootstrap
			if err := c.Scan(&bc); err != nil {
				t.Fatalf("scan %s: %v", name, err)
			}
			gw := bc.GetGateway()
			if gw.GetMaxConnections() <= 0 {
				t.Fatalf("%s: gateway.max_connections must be positive", name)
			}
			if gw.GetMaxDevicesPerUser() <= 0 {
				t.Fatalf("%s: gateway.max_devices_per_user must be positive", name)
			}
			if gw.GetAuthTimeout() == nil || gw.GetAuthTimeout().AsDuration() <= 0 {
				t.Fatalf("%s: gateway.auth_timeout must be a positive duration", name)
			}
			if gw.GetAckRateLimit() == nil || gw.GetAckRateLimit().GetMsgPerSec() <= 0 || gw.GetAckRateLimit().GetBurst() <= 0 {
				t.Fatalf("%s: gateway.ack_rate_limit must be configured", name)
			}
		})
	}
}
