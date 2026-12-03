// Package runtimecache caches the immutable-ish configuration an agent run
// needs: the agent row, its published version, the model endpoint and MCP
// server/tool definitions. Authorization decisions are intentionally not
// cached here; they have their own OpenFGA cache.
package runtimecache

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	agentmetrics "github.com/fyerfyer/nonoka-im/internal/agent/metrics"

	"golang.org/x/sync/singleflight"
)

const (
	defaultAgentTTL = 15 * time.Second
	defaultModelTTL = 15 * time.Second
	defaultMCPTTL   = 30 * time.Second
	defaultMaxItems = 10000
)

// Options controls cache lifetimes. Zero values use the defaults above.
type Options struct {
	AgentTTL   time.Duration
	ModelTTL   time.Duration
	MCPTTL     time.Duration
	MaxEntries int
	Metrics    *agentmetrics.Metrics
}

func (o Options) normalized() Options {
	if o.AgentTTL <= 0 {
		o.AgentTTL = defaultAgentTTL
	}
	if o.ModelTTL <= 0 {
		o.ModelTTL = defaultModelTTL
	}
	if o.MCPTTL <= 0 {
		o.MCPTTL = defaultMCPTTL
	}
	if o.MaxEntries <= 0 {
		o.MaxEntries = defaultMaxItems
	}
	return o
}

type entry struct {
	value    any
	expires  time.Time
	lastUsed time.Time
}

// Cache is a bounded in-process TTL cache with singleflight loading and a
// generation counter that prevents a slow load from restoring a value that was
// invalidated while the load was in flight.
type Cache struct {
	opts Options

	mu      sync.Mutex
	entries map[string]entry
	gen     atomic.Uint64
	sf      singleflight.Group
}

func New(opts Options) *Cache {
	return &Cache{opts: opts.normalized(), entries: make(map[string]entry)}
}

// Len returns the number of live entries.
func (c *Cache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func (c *Cache) get(ctx context.Context, kind, key string, ttl time.Duration, load func(context.Context) (any, error)) (any, error) {
	if c == nil {
		return load(ctx)
	}
	now := time.Now()
	c.mu.Lock()
	current, ok := c.entries[key]
	if ok && now.Before(current.expires) {
		current.lastUsed = now
		c.entries[key] = current
		c.mu.Unlock()
		c.observe(kind, true)
		return current.value, nil
	}
	c.mu.Unlock()
	c.observe(kind, false)

	generation := c.gen.Load()
	value, err, _ := c.sf.Do(key, func() (any, error) {
		now := time.Now()
		c.mu.Lock()
		current, ok := c.entries[key]
		if ok && now.Before(current.expires) {
			current.lastUsed = now
			c.entries[key] = current
			c.mu.Unlock()
			return current.value, nil
		}
		c.mu.Unlock()

		loaded, err := load(ctx)
		if err != nil {
			return nil, err
		}
		if c.gen.Load() == generation {
			c.store(key, loaded, time.Now().Add(ttl))
		}
		return loaded, nil
	})
	if err != nil {
		return nil, err
	}
	return value, nil
}

func (c *Cache) store(key string, value any, expires time.Time) {
	now := time.Now()
	c.mu.Lock()
	if len(c.entries) >= c.opts.MaxEntries {
		c.evictLocked(now)
	}
	c.entries[key] = entry{value: value, expires: expires, lastUsed: now}
	c.mu.Unlock()
}

func (c *Cache) evictLocked(now time.Time) {
	for key, current := range c.entries {
		if now.After(current.expires) {
			delete(c.entries, key)
		}
	}
	for len(c.entries) >= c.opts.MaxEntries {
		var oldestKey string
		var oldest time.Time
		for key, current := range c.entries {
			if oldestKey == "" || current.lastUsed.Before(oldest) {
				oldestKey, oldest = key, current.lastUsed
			}
		}
		if oldestKey == "" {
			return
		}
		delete(c.entries, oldestKey)
		if c.opts.Metrics != nil {
			c.opts.Metrics.ObserveRuntimeCacheEviction()
		}
	}
}

func (c *Cache) observe(kind string, hit bool) {
	if c.opts.Metrics != nil {
		c.opts.Metrics.ObserveRuntimeCache(kind, hit, c.Len())
	}
}

// InvalidateAgent drops the agent row, all of its versions and model
// resolutions. The prefix separator makes agent 1 distinct from agent 10.
func (c *Cache) InvalidateAgent(id int64) {
	if c == nil {
		return
	}
	c.drop("agent",
		[]string{fmt.Sprintf("agent:%d", id)},
		[]string{fmt.Sprintf("version:%d:", id), fmt.Sprintf("model:%d:", id)},
	)
}

// InvalidateMCP drops one server and its tool definitions.
func (c *Cache) InvalidateMCP(id uint64) {
	if c == nil {
		return
	}
	c.drop("mcp",
		[]string{fmt.Sprintf("mcp:%d", id)},
		[]string{fmt.Sprintf("mcp:%d:", id)},
	)
}

// InvalidateModel drops every model resolution. Model changes are rare and
// cached endpoints may be shared by many agents, so a broad invalidation keeps
// the reverse index simple.
func (c *Cache) InvalidateModel() {
	if c == nil {
		return
	}
	c.drop("model", nil, []string{"model:"})
}

func (c *Cache) drop(scope string, exact, prefixes []string) {
	c.mu.Lock()
	c.gen.Add(1)
	for key := range c.entries {
		remove := false
		for _, candidate := range exact {
			if key == candidate {
				remove = true
				break
			}
		}
		if !remove {
			for _, prefix := range prefixes {
				if strings.HasPrefix(key, prefix) {
					remove = true
					break
				}
			}
		}
		if remove {
			delete(c.entries, key)
		}
	}
	c.mu.Unlock()
	if c.opts.Metrics != nil {
		c.opts.Metrics.ObserveRuntimeCacheInvalidation(scope)
	}
}
