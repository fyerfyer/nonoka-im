package sdk_test

import (
	"context"
	"errors"
	"testing"

	"github.com/fyerfyer/nonoka-im/pkg/sdk"
)

// This test lives in the external sdk_test package so it exercises the public
// import path and API surface exactly like a separate module would.
func TestExternalImportLifecycleAndContextCancellation(t *testing.T) {
	client, err := sdk.New(sdk.Config{
		BaseURL:     "http://127.0.0.1:1",
		TokenSource: sdk.StaticToken("token"),
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.Users.Search(ctx, "alice", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request = %v, want context.Canceled", err)
	}
	if _, err := client.Files.Upload(ctx, "note.txt", []byte("hi")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled upload = %v, want context.Canceled", err)
	}

	if err := client.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
}
