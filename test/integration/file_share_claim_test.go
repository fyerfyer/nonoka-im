package integration

import (
	"context"
	"testing"

	imdata "github.com/fyerfyer/nonoka-im/internal/data/im"
)

func TestFileShareClaimsDeduplicateAndRelease(t *testing.T) {
	d, cleanup := setupGroupMemberTest(t)
	defer cleanup()
	ctx := context.Background()
	claims := imdata.NewFileShareClaims(d.Redis)

	claimed, err := claims.ClaimShare(ctx, "file-1", "grp_share")
	if err != nil || !claimed {
		t.Fatalf("first claim = %v/%v, want true", claimed, err)
	}
	claimed, err = claims.ClaimShare(ctx, "file-1", "grp_share")
	if err != nil || claimed {
		t.Fatalf("repeated claim = %v/%v, want false", claimed, err)
	}
	claimed, err = claims.ClaimShare(ctx, "file-1", "grp_other")
	if err != nil || !claimed {
		t.Fatalf("claim for another topic = %v/%v, want true", claimed, err)
	}

	claims.ReleaseShare(ctx, "file-1", "grp_share")
	claimed, err = claims.ClaimShare(ctx, "file-1", "grp_share")
	if err != nil || !claimed {
		t.Fatalf("claim after release = %v/%v, want true", claimed, err)
	}
}
