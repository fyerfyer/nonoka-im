package authz

import (
	"strings"
	"testing"
)

func clearOpenFGAEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"OPENFGA_API_URL", "OPENFGA_STORE_ID", "OPENFGA_MODEL_ID",
		"OPENFGA_AUTO_BOOTSTRAP", "NONOKA_ENV", "OPENFGA_STORE_NAME",
	} {
		t.Setenv(key, "")
	}
}

func TestOpenFGAAutoBootstrapRejectedInProduction(t *testing.T) {
	clearOpenFGAEnv(t)
	t.Setenv("NONOKA_ENV", "production")
	t.Setenv("OPENFGA_AUTO_BOOTSTRAP", "true")
	t.Setenv("OPENFGA_API_URL", "http://127.0.0.1:1")

	_, err := NewOpenFGAFromEnvWithOptions(CacheOptions{})
	if err == nil {
		t.Fatal("auto bootstrap in production succeeded, want error")
	}
	if !strings.Contains(err.Error(), "OPENFGA_AUTO_BOOTSTRAP") ||
		!strings.Contains(err.Error(), "OPENFGA_STORE_ID") ||
		!strings.Contains(err.Error(), "OPENFGA_MODEL_ID") {
		t.Fatalf("error = %v, want explicit pinned store/model guidance", err)
	}
}

func TestOpenFGAAutoBootstrapAllowedOutsideProduction(t *testing.T) {
	clearOpenFGAEnv(t)
	t.Setenv("NONOKA_ENV", "development")
	t.Setenv("OPENFGA_AUTO_BOOTSTRAP", "1")

	// Missing API URL fails before any network request, proving the production
	// guard did not trigger in the dev/test profile.
	_, err := NewOpenFGAFromEnvWithOptions(CacheOptions{})
	if err == nil {
		t.Fatal("auto bootstrap without API URL succeeded, want error")
	}
	if !strings.Contains(err.Error(), "OPENFGA_API_URL") {
		t.Fatalf("error = %v, want missing API URL", err)
	}
}

func TestOpenFGAPinnedConfigStillValidatedWithoutBootstrap(t *testing.T) {
	clearOpenFGAEnv(t)
	t.Setenv("NONOKA_ENV", "production")

	_, err := NewOpenFGAFromEnvWithOptions(CacheOptions{})
	if err == nil {
		t.Fatal("missing pinned OpenFGA config succeeded, want error")
	}
	if strings.Contains(err.Error(), "OPENFGA_AUTO_BOOTSTRAP") {
		t.Fatalf("error = %v, should not mention auto bootstrap", err)
	}
}
