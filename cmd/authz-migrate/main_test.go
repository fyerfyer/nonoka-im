package main

import "testing"

func TestOpenFGACredentialsFollowsTokenEnv(t *testing.T) {
	t.Setenv("OPENFGA_API_TOKEN", "")
	if creds := openFGACredentials(); creds != nil {
		t.Fatal("credentials should be nil when OPENFGA_API_TOKEN is empty")
	}

	t.Setenv("OPENFGA_API_TOKEN", "preshared-test-token")
	creds := openFGACredentials()
	if creds == nil {
		t.Fatal("credentials should be configured when OPENFGA_API_TOKEN is set")
	}
}
