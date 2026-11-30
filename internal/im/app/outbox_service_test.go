package app

import (
	"context"
	"testing"
	"time"
)

type rebuildHeadRepoStub struct {
	OutboxRepository
	calls int
}

func (r *rebuildHeadRepoStub) RebuildOutboxHeads(context.Context) error {
	r.calls++
	return nil
}

func TestOutboxServiceRunRebuildsHeadsBeforeRelay(t *testing.T) {
	repo := &rebuildHeadRepoStub{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	svc := &OutboxService{Repo: repo}
	svc.Run(ctx, time.Millisecond)

	if repo.calls != 1 {
		t.Fatalf("RebuildOutboxHeads calls = %d, want 1", repo.calls)
	}
}
