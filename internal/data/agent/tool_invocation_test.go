package agentdata

import (
	"context"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

func TestBeginToolInvocationUsesSemanticArgumentsIdentity(t *testing.T) {
	store := setupTestAgentStore(t)
	ctx := context.Background()
	runID := uint64(time.Now().UnixNano())
	t.Cleanup(func() {
		_ = store.db.Where("run_id = ?", runID).Delete(&ToolInvocationRow{}).Error
	})

	first, created, err := store.BeginToolInvocation(ctx, &domain.ToolInvocation{
		RunID: runID, ToolCallID: "call-1", Tool: "send_message", ArgsHash: "hash-a",
		Status: domain.ToolInvocationStarted,
	})
	if err != nil || !created {
		t.Fatalf("first insert: created=%v err=%v", created, err)
	}
	// A model retry can invent a new tool_call_id for the same write. The
	// semantic args identity must return the original ledger row instead of
	// executing the side effect again.
	replay, created, err := store.BeginToolInvocation(ctx, &domain.ToolInvocation{
		RunID: runID, ToolCallID: "call-2", Tool: "send_message", ArgsHash: "hash-a",
		Status: domain.ToolInvocationStarted,
	})
	if err != nil || created {
		t.Fatalf("semantic replay: created=%v err=%v", created, err)
	}
	if replay.ID != first.ID || replay.ToolCallID != "call-1" {
		t.Fatalf("replay returned a different row: %+v (want %+v)", replay, first)
	}

	// Reusing one tool_call_id with different arguments is a hard collision:
	// replaying either cached result would be unsafe.
	if _, _, err := store.BeginToolInvocation(ctx, &domain.ToolInvocation{
		RunID: runID, ToolCallID: "call-1", Tool: "send_message", ArgsHash: "hash-b",
		Status: domain.ToolInvocationStarted,
	}); err == nil {
		t.Fatal("different arguments under the same call ID must fail closed")
	}
}
