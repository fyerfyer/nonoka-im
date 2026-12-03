package authz

import (
	"context"
	"testing"
)

func allowTuples(allowed map[string]bool) func(context.Context, string, string, string) (bool, error) {
	return func(_ context.Context, subject, relation, object string) (bool, error) {
		return allowed[subject+"#"+relation+"@"+object], nil
	}
}

func TestCanExecuteToolFileMustBelongToCurrentTopic(t *testing.T) {
	const agentID = int64(7)
	base := map[string]bool{
		"user:1#can_use@agent:7":                               true,
		"agent:7#can_execute@agent_tool:7.read_file":           true,
		"user:1#can_access@topic:grp_current":                  true,
		"user:1#can_access@topic:grp_other":                    true,
		"user:1#can_read@file:other-conversation":              true, // via shared_topic elsewhere
		"topic:grp_current#shared_topic@file:current":          true,
		"topic:grp_other#shared_topic@file:other-conversation": true,
	}
	az := newTestOpenFGA(t, CacheOptions{Disabled: true}, allowTuples(base))
	ctx := context.Background()

	// A file shared into this group is readable by a group run.
	if err := az.CanExecuteTool(ctx, 1, agentID, "read_file", "grp_current", "file", "current"); err != nil {
		t.Fatalf("file shared with current topic denied: %v", err)
	}
	// A file shared only into another conversation is not readable here even
	// though the actor's global file ACL (can_read) passes.
	if err := az.CanExecuteTool(ctx, 1, agentID, "read_file", "grp_current", "file", "other-conversation"); err == nil {
		t.Fatal("file from another conversation allowed in current topic")
	}
}

func TestCanExecuteToolFileP2POwnerAndShare(t *testing.T) {
	const agentID = int64(7)
	base := map[string]bool{
		"user:1#can_use@agent:7":                      true,
		"agent:7#can_execute@agent_tool:7.read_file":  true,
		"user:1#owner@file:own-upload":                true,
		"topic:p2p_1_2#shared_topic@file:shared-here": true,
		"user:1#can_read@file:foreign":                true,
	}
	az := newTestOpenFGA(t, CacheOptions{Disabled: true}, allowTuples(base))
	ctx := context.Background()

	// The owner may use their own upload in a P2P conversation they are in.
	if err := az.CanExecuteTool(ctx, 1, agentID, "read_file", "p2p_1_2", "file", "own-upload"); err != nil {
		t.Fatalf("owner P2P file denied: %v", err)
	}
	// A file explicitly shared into the P2P topic is also visible.
	if err := az.CanExecuteTool(ctx, 1, agentID, "read_file", "p2p_1_2", "file", "shared-here"); err != nil {
		t.Fatalf("file shared with P2P topic denied: %v", err)
	}
	// Someone else's file readable through another topic is denied.
	if err := az.CanExecuteTool(ctx, 1, agentID, "read_file", "p2p_1_2", "file", "foreign"); err == nil {
		t.Fatal("foreign P2P file allowed")
	}
}

func TestCanExecuteToolFileGroupOwnerStillNeedsShare(t *testing.T) {
	const agentID = int64(7)
	base := map[string]bool{
		"user:1#can_use@agent:7":                     true,
		"agent:7#can_execute@agent_tool:7.read_file": true,
		"user:1#can_access@topic:grp_1":              true,
		"user:1#owner@file:own-upload":               true,
	}
	az := newTestOpenFGA(t, CacheOptions{Disabled: true}, allowTuples(base))
	if err := az.CanExecuteTool(context.Background(), 1, agentID, "read_file", "grp_1", "file", "own-upload"); err == nil {
		t.Fatal("group run allowed owner file that was not shared with the group")
	}
}
