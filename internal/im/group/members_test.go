package group

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/redis/go-redis/v9"
)

type fakeMemberRepo struct {
	mu      sync.Mutex
	members map[string]map[int64]struct{}
}

func newFakeMemberRepo(ids ...int64) *fakeMemberRepo {
	members := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		members[id] = struct{}{}
	}
	return &fakeMemberRepo{members: map[string]map[int64]struct{}{"g1": members}}
}

func (r *fakeMemberRepo) GetMembers(_ context.Context, groupID string) ([]int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]int64, 0, len(r.members[groupID]))
	for id := range r.members[groupID] {
		out = append(out, id)
	}
	return out, nil
}

func (r *fakeMemberRepo) AddMember(_ context.Context, groupID string, userID int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.members[groupID] == nil {
		r.members[groupID] = make(map[int64]struct{})
	}
	r.members[groupID][userID] = struct{}{}
	return nil
}

func (r *fakeMemberRepo) RemoveMember(_ context.Context, groupID string, userID int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.members[groupID], userID)
	return nil
}

// toggleEvalClient injects a Redis EVAL failure while the underlying keys
// remain readable. That makes the stale shared member set observable, which is
// exactly the failure mode a short cache TTL has to bound.
type toggleEvalClient struct {
	redis.UniversalClient
	fail atomic.Bool
}

func (c *toggleEvalClient) Eval(ctx context.Context, script string, keys []string, args ...interface{}) *redis.Cmd {
	if c.fail.Load() {
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(errors.New("injected redis eval failure"))
		return cmd
	}
	return c.UniversalClient.Eval(ctx, script, keys, args...)
}

func TestSharedMemberCacheTTLBoundsFailedInvalidation(t *testing.T) {
	mr := miniredis.RunT(t)
	base := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = base.Close() })
	client := &toggleEvalClient{UniversalClient: base}

	repo := newFakeMemberRepo(1, 2)
	svc := NewService(repo, client, log.DefaultLogger)
	ctx := context.Background()

	members, err := svc.GetGroupMembers(ctx, "g1")
	if err != nil || len(members) != 2 {
		t.Fatalf("warm cache = %v/%v, want two members", members, err)
	}
	ttl, err := base.TTL(ctx, svc.key("g1")).Result()
	if err != nil {
		t.Fatalf("read shared cache TTL: %v", err)
	}
	if ttl <= 0 || ttl > defaultSharedCacheTTL {
		t.Fatalf("shared cache TTL = %v, want (0, %v]", ttl, defaultSharedCacheTTL)
	}

	client.fail.Store(true)
	if err := svc.RemoveGroupMember(ctx, "g1", 1); err == nil {
		t.Fatal("invalidation failure must be surfaced")
	}
	cached, err := base.SMembers(ctx, svc.key("g1")).Result()
	if err != nil {
		t.Fatalf("read stale shared cache: %v", err)
	}
	if len(cached) != 2 {
		t.Fatalf("stale shared cache = %v, want both original members", cached)
	}

	// A failed invalidation can keep fanning out to member 1 only until the
	// short shared TTL expires. After that the next read reloads PostgreSQL.
	mr.FastForward(defaultSharedCacheTTL + time.Second)
	client.fail.Store(false)
	members, err = svc.GetGroupMembers(ctx, "g1")
	if err != nil {
		t.Fatalf("reload after TTL: %v", err)
	}
	if len(members) != 1 || members[0] != 2 {
		t.Fatalf("members after TTL = %v, want only remaining member 2", members)
	}
}
