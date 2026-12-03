// Package group provides group membership caching and bot-user indexing for
// the IM delivery pipeline.
package group

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/redis/go-redis/v9"
)

// MemberRepository is the persistent membership source.
type MemberRepository interface {
	GetMembers(ctx context.Context, groupID string) ([]int64, error)
	AddMember(ctx context.Context, groupID string, userID int64) error
	RemoveMember(ctx context.Context, groupID string, userID int64) error
}

type memberCacheEntry struct {
	ids     []int64
	expires time.Time
}

// defaultSharedCacheTTL bounds the leak when a Redis invalidation cannot be
// completed. The local L1 cache is 5s; the shared set is intentionally short so
// a removed member stops receiving fan-out shortly even if every invalidation
// retry (or the whole gateway) fails. A longer-lived generation key still
// prevents a concurrent reader from writing a pre-invalidation snapshot back.
const defaultSharedCacheTTL = 15 * time.Second

// Service resolves group membership through an in-process L1 cache backed by
// a Redis L2 cache and PostgreSQL. Group messages hit this path once per
// message; avoiding a Redis round-trip here matters for large groups.
type Service struct {
	repo  MemberRepository
	redis redis.UniversalClient
	log   *log.Helper

	cacheMu   sync.RWMutex
	cache     map[string]memberCacheEntry
	cacheTTL  time.Duration
	sharedTTL time.Duration
	lastPrune time.Time
}

func NewService(repo MemberRepository, redis redis.UniversalClient, logger log.Logger) *Service {
	return &Service{
		repo: repo, redis: redis, log: log.NewHelper(logger),
		cache: make(map[string]memberCacheEntry), cacheTTL: 5 * time.Second,
		sharedTTL: defaultSharedCacheTTL,
	}
}

// SetCacheTTL overrides the local membership cache TTL. Must be called before
// the service starts serving traffic.
func (s *Service) SetCacheTTL(ttl time.Duration) {
	if ttl > 0 {
		s.cacheTTL = ttl
	}
}

// SetSharedCacheTTL overrides the Redis membership set TTL. It bounds how long
// a failed invalidation can keep delivering to a removed member.
func (s *Service) SetSharedCacheTTL(ttl time.Duration) {
	if ttl > 0 {
		s.sharedTTL = ttl
	}
}

func (s *Service) key(groupID string) string { return "im:group:members:{" + groupID + "}" }

func (s *Service) versionKey(groupID string) string {
	return "im:group:members:version:{" + groupID + "}"
}

// storeMembersScript writes a snapshot only if no membership invalidation
// happened since the caller read the version. It fixes the classic cache-aside
// race where a reader that started before a remove writes the old set back
// with a fresh TTL after InvalidateGroupMembers deleted it.
const storeMembersScript = `
local current = redis.call('get', KEYS[2]) or '0'
if current ~= ARGV[1] then
  return 0
end
redis.call('del', KEYS[1])
if #ARGV > 2 then
  redis.call('sadd', KEYS[1], unpack(ARGV, 3))
  redis.call('expire', KEYS[1], ARGV[2])
end
return 1
`

// invalidateMembersScript atomically drops the shared set and advances the
// generation. A read that captured the old generation can no longer write back.
const invalidateMembersScript = `
redis.call('del', KEYS[1])
local version = redis.call('incr', KEYS[2])
redis.call('expire', KEYS[2], ARGV[1])
return version
`

func (s *Service) cached(groupID string) ([]int64, bool) {
	s.cacheMu.RLock()
	entry, ok := s.cache[groupID]
	s.cacheMu.RUnlock()
	if !ok || time.Now().After(entry.expires) {
		if ok {
			s.cacheMu.Lock()
			delete(s.cache, groupID)
			s.cacheMu.Unlock()
		}
		return nil, false
	}
	out := make([]int64, len(entry.ids))
	copy(out, entry.ids)
	return out, true
}

func (s *Service) remember(groupID string, ids []int64) {
	if len(ids) == 0 {
		return
	}
	copied := make([]int64, len(ids))
	copy(copied, ids)
	ttl := s.cacheTTL
	if ttl <= 0 {
		ttl = 5 * time.Second
	}
	s.cacheMu.Lock()
	now := time.Now()
	if s.lastPrune.IsZero() || now.Sub(s.lastPrune) > ttl {
		for key, entry := range s.cache {
			if now.After(entry.expires) {
				delete(s.cache, key)
			}
		}
		s.lastPrune = now
	}
	s.cache[groupID] = memberCacheEntry{ids: copied, expires: now.Add(ttl)}
	s.cacheMu.Unlock()
}

func (s *Service) forget(groupID string) {
	s.cacheMu.Lock()
	delete(s.cache, groupID)
	s.cacheMu.Unlock()
}

func (s *Service) GetGroupMembers(ctx context.Context, groupID string) ([]int64, error) {
	if ids, ok := s.cached(groupID); ok {
		return ids, nil
	}

	var versionBefore string
	if s.redis != nil {
		version, err := s.redis.Get(ctx, s.versionKey(groupID)).Result()
		switch {
		case err == nil:
			versionBefore = version
		case err == redis.Nil:
			versionBefore = "0"
		default:
			// Redis is unavailable; still serve from PostgreSQL but do not
			// attempt a shared-cache write without a generation token.
			s.log.Warnf("read group member cache version failed: group=%s err=%v", groupID, err)
		}

		members, err := s.redis.SMembers(ctx, s.key(groupID)).Result()
		if err == nil && len(members) > 0 {
			ids := parseMemberIDs(members, groupID, s.log)
			s.remember(groupID, ids)
			return ids, nil
		}
	}

	ids, err := s.repo.GetMembers(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("get group members: %w", err)
	}
	cacheSafe := s.redis == nil || versionBefore == ""
	if s.redis != nil && versionBefore != "" && len(ids) > 0 {
		ttlSeconds := int64(s.sharedTTL / time.Second)
		if ttlSeconds < 1 {
			ttlSeconds = 1
		}
		args := make([]interface{}, 0, len(ids)+2)
		args = append(args, versionBefore, ttlSeconds)
		for _, id := range ids {
			args = append(args, id)
		}
		stored, evalErr := s.redis.Eval(ctx, storeMembersScript, []string{s.key(groupID), s.versionKey(groupID)}, args...).Int()
		if evalErr != nil {
			s.log.Warnf("warm group member cache failed: group=%s err=%v", groupID, evalErr)
		} else {
			cacheSafe = stored == 1
			if stored == 0 {
				// A membership mutation won the race; do not cache the stale
				// snapshot in L1 either.
				s.log.Debugf("group member snapshot discarded after invalidation: group=%s", groupID)
			}
		}
	}
	if cacheSafe && len(ids) > 0 {
		s.remember(groupID, ids)
	}
	return ids, nil
}

const (
	memberChangeChannel = "im:group:members:changes"
)

// StartInvalidationSubscriber invalidates this process's L1 cache when another
// process changes group membership. It blocks until ctx is canceled.
func (s *Service) StartInvalidationSubscriber(ctx context.Context) {
	if s == nil || s.redis == nil {
		return
	}
	pubsub := s.redis.Subscribe(ctx, memberChangeChannel)
	defer pubsub.Close()
	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			s.forget(msg.Payload)
		}
	}
}

// InvalidateGroupMembers drops the local L1 entry and the shared Redis set.
// Membership writes must call this instead of incrementally mutating a cached
// set: a cold key would otherwise become a partial, non-expiring set.
func (s *Service) InvalidateGroupMembers(ctx context.Context, groupID string) error {
	if s == nil {
		return nil
	}
	s.forget(groupID)
	if s.redis == nil {
		return nil
	}
	if err := s.redis.Eval(ctx, invalidateMembersScript, []string{s.key(groupID), s.versionKey(groupID)}, int64(24*time.Hour/time.Second)).Err(); err != nil {
		return fmt.Errorf("invalidate group members cache: %w", err)
	}
	// Best-effort notification for other processes' L1 caches. The Redis DEL
	// is the source of truth; a failed publish only leaves a 5s TTL window.
	_ = s.redis.Publish(ctx, memberChangeChannel, groupID).Err()
	return nil
}

func (s *Service) AddGroupMember(ctx context.Context, groupID string, userID int64) error {
	if err := s.repo.AddMember(ctx, groupID, userID); err != nil {
		return fmt.Errorf("add group member: %w", err)
	}
	// Never maintain a partial set incrementally. A read after this call
	// repopulates the complete member list from PostgreSQL.
	return s.InvalidateGroupMembers(ctx, groupID)
}

func (s *Service) RemoveGroupMember(ctx context.Context, groupID string, userID int64) error {
	// Persist the removal first. Invalidating before the database write would
	// hide the member from fan-out for the cache TTL if the write failed.
	if err := s.repo.RemoveMember(ctx, groupID, userID); err != nil {
		return fmt.Errorf("remove group member: %w", err)
	}
	return s.InvalidateGroupMembers(ctx, groupID)
}

// IsGroupMember reports membership through the same L1/L2 cache used by
// fan-out. It is a read/authz fallback: a failed invalidation is bounded by the
// short shared TTL instead of causing a PostgreSQL query on every pull.
func (s *Service) IsGroupMember(ctx context.Context, groupID string, userID int64) (bool, error) {
	ids, err := s.GetGroupMembers(ctx, groupID)
	if err != nil {
		return false, err
	}
	for _, id := range ids {
		if id == userID {
			return true, nil
		}
	}
	return false, nil
}

func parseMemberIDs(members []string, groupID string, logger *log.Helper) []int64 {
	result := make([]int64, 0, len(members))
	for _, member := range members {
		id, err := strconv.ParseInt(member, 10, 64)
		if err != nil {
			logger.Warnf("invalid member id in group %s: %s", groupID, member)
			continue
		}
		result = append(result, id)
	}
	return result
}

// InMemoryService is a small implementation used by tests.
type InMemoryService struct {
	mu      sync.RWMutex
	members map[string]map[int64]struct{}
}

func NewInMemoryService() *InMemoryService {
	return &InMemoryService{members: make(map[string]map[int64]struct{})}
}

func (s *InMemoryService) GetGroupMembers(_ context.Context, groupID string) ([]int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	group := s.members[groupID]
	out := make([]int64, 0, len(group))
	for id := range group {
		out = append(out, id)
	}
	return out, nil
}

func (s *InMemoryService) AddGroupMember(_ context.Context, groupID string, userID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.members[groupID] == nil {
		s.members[groupID] = make(map[int64]struct{})
	}
	s.members[groupID][userID] = struct{}{}
	return nil
}

func (s *InMemoryService) RemoveGroupMember(_ context.Context, groupID string, userID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.members[groupID], userID)
	return nil
}

var _ = context.Background
