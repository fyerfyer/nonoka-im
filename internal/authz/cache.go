package authz

import (
	"container/list"
	"strings"
	"time"
)

const (
	// DefaultPositiveCacheTTL is how long an allowed check is cached.
	DefaultPositiveCacheTTL = 30 * time.Second
	// DefaultDenyCacheTTL is how long a denied check is cached. Denials are
	// kept shorter so a newly granted relation becomes visible quickly.
	DefaultDenyCacheTTL = 2 * time.Second
	// DefaultCacheMaxEntries bounds the process-local check cache.
	DefaultCacheMaxEntries = 100_000
)

// CacheOptions controls the process-local authorization check cache. The zero
// value keeps the production defaults (30s allow, 2s deny, 100k entries).
type CacheOptions struct {
	// PositiveTTL is the lifetime of an allowed check. Defaults to 30s.
	PositiveTTL time.Duration
	// DenyTTL is the lifetime of a denied check. Defaults to 2s and is clamped
	// to PositiveTTL when it would outlive an allow.
	DenyTTL time.Duration
	// MaxEntries bounds the number of cached tuples. Defaults to 100000.
	MaxEntries int
	// Disabled bypasses the cache entirely while keeping the singleflight
	// collapse for concurrent identical checks.
	Disabled bool
}

func (o CacheOptions) withDefaults() CacheOptions {
	if o.PositiveTTL <= 0 {
		o.PositiveTTL = DefaultPositiveCacheTTL
	}
	if o.DenyTTL <= 0 {
		o.DenyTTL = DefaultDenyCacheTTL
	}
	if o.DenyTTL > o.PositiveTTL {
		o.DenyTTL = o.PositiveTTL
	}
	if o.MaxEntries <= 0 {
		o.MaxEntries = DefaultCacheMaxEntries
	}
	return o
}

// CacheStats is a point-in-time snapshot of the process-local check cache.
// DenyHits is a subset of Hits. Entries counts only entries that have not
// expired; expired entries are removed lazily by pruning/eviction.
type CacheStats struct {
	Hits      uint64
	Misses    uint64
	DenyHits  uint64
	Entries   int
	Evictions uint64
}

type cachedCheck struct {
	allowed bool
	expires time.Time
	// element points at this key in cacheOrder so capacity eviction and
	// per-key invalidation can unlink in O(1).
	element *list.Element
}

// cacheKey is the tuple identity used by both the local cache and the
// cross-replica invalidation bus.
func cacheKey(subject, relation, object string) string {
	return subject + "|" + relation + "|" + object
}

func (a *OpenFGA) cacheLookup(key string, now time.Time) (allowed, ok bool) {
	a.cacheMu.RLock()
	entry, found := a.cache[key]
	a.cacheMu.RUnlock()
	if !found || !now.Before(entry.expires) {
		return false, false
	}
	return entry.allowed, true
}

// cacheStore inserts an allow/deny result only when the cache generation is
// still the one captured before the remote check. The generation check runs
// under cacheMu, so it cannot interleave with clearCache/invalidateKey: an
// invalidation that lands while a check is in flight always wins.
func (a *OpenFGA) cacheStore(key string, allowed bool, expires time.Time, generation uint64) {
	a.cacheMu.Lock()
	defer a.cacheMu.Unlock()
	if a.generation.Load() != generation {
		return
	}
	a.ensureCacheLocked()
	now := time.Now()
	a.maybePruneLocked(now)
	if entry, ok := a.cache[key]; ok {
		entry.allowed = allowed
		entry.expires = expires
		a.cache[key] = entry
		if entry.element != nil {
			a.cacheOrder.MoveToBack(entry.element)
		}
		return
	}
	element := a.cacheOrder.PushBack(key)
	a.cache[key] = cachedCheck{allowed: allowed, expires: expires, element: element}
	a.evictLocked()
}

func (a *OpenFGA) ensureCacheLocked() {
	if a.cache == nil {
		a.cache = make(map[string]cachedCheck)
	}
	if a.cacheOrder == nil {
		a.cacheOrder = list.New()
	}
}

func (a *OpenFGA) maybePruneLocked(now time.Time) {
	interval := a.cacheOpts.PositiveTTL
	if interval <= 0 {
		interval = DefaultPositiveCacheTTL
	}
	if interval > time.Minute {
		interval = time.Minute
	}
	if !a.lastPrune.IsZero() && now.Sub(a.lastPrune) < interval {
		return
	}
	a.pruneExpiredLocked(now)
	a.lastPrune = now
}

func (a *OpenFGA) pruneExpiredLocked(now time.Time) {
	for key, entry := range a.cache {
		if now.Before(entry.expires) {
			continue
		}
		delete(a.cache, key)
		if entry.element != nil {
			a.cacheOrder.Remove(entry.element)
		}
	}
}

// evictLocked drops the oldest inserted entries until the cache is back under
// its configured bound. Cache hits do not refresh recency, so this is
// deliberately an oldest-first (roughly LRU) policy rather than a second
// write lock on every hot check.
func (a *OpenFGA) evictLocked() {
	maxEntries := a.cacheOpts.MaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultCacheMaxEntries
	}
	for len(a.cache) > maxEntries {
		front := a.cacheOrder.Front()
		if front == nil {
			return
		}
		key, _ := front.Value.(string)
		a.cacheOrder.Remove(front)
		entry, ok := a.cache[key]
		if !ok || entry.element != front {
			// Stale order node left by an overwrite or per-key delete.
			continue
		}
		delete(a.cache, key)
		a.cacheEvictions.Add(1)
	}
}

// clearCache drops all cached checks. Writes are rare compared with checks;
// clearing everything keeps group membership and share changes immediately
// visible without maintaining reverse indexes.
func (a *OpenFGA) clearCache() {
	if a == nil {
		return
	}
	a.cacheMu.Lock()
	a.generation.Add(1)
	a.cache = make(map[string]cachedCheck)
	a.cacheOrder = list.New()
	a.cacheMu.Unlock()
}

func (a *OpenFGA) invalidateKey(key string) {
	if a == nil {
		return
	}
	a.cacheMu.Lock()
	a.generation.Add(1)
	if entry, ok := a.cache[key]; ok {
		delete(a.cache, key)
		if entry.element != nil {
			a.cacheOrder.Remove(entry.element)
		}
	}
	a.cacheMu.Unlock()
}

// Invalidate drops one tuple from the local cache (key is the same value the
// invalidation bus carries). An empty key or "*" clears the whole cache. It is
// safe to call from a bus subscription goroutine.
func (a *OpenFGA) Invalidate(key string) {
	if a == nil {
		return
	}
	key = strings.TrimSpace(key)
	if key == "" || key == "*" {
		a.clearCache()
		return
	}
	a.invalidateKey(key)
}

// CacheStats returns a thread-safe snapshot of cache counters.
func (a *OpenFGA) CacheStats() CacheStats {
	if a == nil {
		return CacheStats{}
	}
	now := time.Now()
	a.cacheMu.RLock()
	entries := 0
	for _, entry := range a.cache {
		if now.Before(entry.expires) {
			entries++
		}
	}
	a.cacheMu.RUnlock()
	return CacheStats{
		Hits:      a.cacheHits.Load(),
		Misses:    a.cacheMisses.Load(),
		DenyHits:  a.denyHits.Load(),
		Entries:   entries,
		Evictions: a.cacheEvictions.Load(),
	}
}
