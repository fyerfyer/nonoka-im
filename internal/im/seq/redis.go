// Package seq generates per-topic sequence numbers and globally unique IDs.
package seq

import (
	"context"
	"errors"
	"fmt"

	"github.com/bwmarrin/snowflake"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/redis/go-redis/v9"
)

// Generator allocates topic-scoped sequence numbers from a durable allocator
// (Mongo in production). It deliberately does NOT cache ranges across messages:
// after a Kafka partition rebalance, an old worker's cached range can be below
// a range already used by the new owner, which would invert topic_seq.
//
// RangeFloor supplies the durable lower bound for the Redis-only fallback used
// by tests and small embedders. Production uses RangeAllocator.
type RangeFloor func(ctx context.Context, topic string) (uint64, error)

// RangeAllocator is a durable, process-safe range allocator (Mongo in
// production). It must never return the same range twice, even if Redis or a
// local process cache is lost.
type RangeAllocator interface {
	AllocateRange(ctx context.Context, topic string, size int, floor uint64) (first, last uint64, err error)
}

const allocateRangeScript = `
local created = 0
if redis.call('exists', KEYS[1]) == 0 then created = 1 end
local endv = redis.call('incrby', KEYS[1], ARGV[1])
return {created, endv}
`

const resetRangeScript = `
local current = tonumber(redis.call('get', KEYS[1]) or '0')
local floor = tonumber(ARGV[1])
if current < floor then
  redis.call('set', KEYS[1], floor)
end
return redis.call('incrby', KEYS[1], ARGV[2])
`

type Generator struct {
	redis     redis.UniversalClient
	log       *log.Helper
	floor     RangeFloor
	allocator RangeAllocator
}

func New(redis redis.UniversalClient, logger log.Logger) *Generator {
	return &Generator{redis: redis, log: log.NewHelper(logger)}
}

// SetFloor installs the durable fallback used when a Redis sequence key is
// missing. Production wires this to MongoDB; tests may leave it nil.
func (g *Generator) SetFloor(floor RangeFloor) {
	g.floor = floor
}

// SetAllocator switches range allocation from Redis to a durable allocator.
// Production uses MongoDB so a lost Redis key cannot race a live local cache.
func (g *Generator) SetAllocator(allocator RangeAllocator) {
	g.allocator = allocator
}

// Durable reports whether this generator uses the Mongo allocator. The Redis
// fallback still needs the coarse topic_seqs backup for recovery.
func (g *Generator) Durable() bool { return g != nil && g.allocator != nil }

func (g *Generator) NextSeq(ctx context.Context, topic string) (uint64, error) {
	seqs, err := g.NextSeqBatch(ctx, topic, 1)
	if err != nil {
		return 0, err
	}
	return seqs[0], nil
}

// NextSeqBatch allocates one contiguous block. In production the durable
// allocator is the only source of truth; there is no process-local range cache
// that a rebalance could invalidate.
func (g *Generator) NextSeqBatch(ctx context.Context, topic string, count int) ([]uint64, error) {
	if count <= 0 {
		return nil, nil
	}
	if g.allocator != nil {
		first, last, err := g.allocator.AllocateRange(ctx, topic, count, 0)
		if err != nil {
			return nil, fmt.Errorf("allocate durable seq range for topic %s: %w", topic, err)
		}
		if last < first || first == 0 || last-first+1 != uint64(count) {
			return nil, fmt.Errorf("durable seq allocator returned invalid range [%d,%d] for topic %s size %d", first, last, topic, count)
		}
		return makeSeqBlock(first, last), nil
	}
	if g.redis == nil {
		return nil, errors.New("seq generator: no durable allocator or redis configured")
	}
	key := fmt.Sprintf("im:seq:%s", topic)
	var end int64
	if g.floor != nil {
		floor, ferr := g.floor(ctx, topic)
		if ferr != nil {
			return nil, fmt.Errorf("load durable seq floor for topic %s: %w", topic, ferr)
		}
		value, rerr := g.redis.Eval(ctx, resetRangeScript, []string{key}, floor, count).Int64()
		if rerr != nil {
			return nil, fmt.Errorf("allocating seq range for topic %s: %w", topic, rerr)
		}
		end = value
	} else {
		result, rerr := g.redis.Eval(ctx, allocateRangeScript, []string{key}, count).Slice()
		if rerr != nil {
			return nil, fmt.Errorf("redis allocate seq range for topic %s: %w", topic, rerr)
		}
		end, _ = result[1].(int64)
	}
	if end < int64(count) {
		return nil, fmt.Errorf("redis seq allocator returned invalid end %d for topic %s size %d", end, topic, count)
	}
	first := uint64(end) - uint64(count) + 1
	return makeSeqBlock(first, uint64(end)), nil
}

func makeSeqBlock(first, last uint64) []uint64 {
	out := make([]uint64, 0, last-first+1)
	for seq := first; seq <= last; seq++ {
		out = append(out, seq)
	}
	return out
}

// ErrNodeLeaseUnavailable is returned by IDs.NextID after the local lease
// validity window has elapsed. Callers must stop consuming/generating IDs and
// let the message be retried by a process that owns a live node ID.
var ErrNodeLeaseUnavailable = errors.New("snowflake node lease is no longer valid")

// IDs wraps bwmarrin/snowflake.
type IDs struct {
	node  *snowflake.Node
	lease *NodeLease
}

// NewIDs creates a Snowflake ID generator. An optional lease guards every ID:
// once its local validity window elapses, NextID returns an error instead of
// risking a collision with a process that acquired the same node ID.
func NewIDs(nodeID int64, lease ...*NodeLease) *IDs {
	normalized := nodeID % 1024
	if normalized < 0 {
		normalized += 1024
	}
	node, err := snowflake.NewNode(normalized)
	if err != nil {
		node, _ = snowflake.NewNode(0)
	}
	var guard *NodeLease
	if len(lease) > 0 {
		guard = lease[0]
	}
	return &IDs{node: node, lease: guard}
}

// NextID generates one ID. With a lease it fails as soon as the local validity
// deadline passes; without a lease (single-process fixed node ID) it is always
// valid.
func (s *IDs) NextID() (int64, error) {
	if s == nil || s.node == nil {
		return 0, errors.New("snowflake id generator is not initialized")
	}
	if s.lease == nil {
		return s.node.Generate().Int64(), nil
	}
	// Hold the lease generation fence across the validity check and Generate.
	// Release/markLost take the same lock before invalidating the lease or
	// deleting the Redis key, so an ID is never produced after the key became
	// available to another process.
	s.lease.genMu.Lock()
	defer s.lease.genMu.Unlock()
	if !s.lease.Valid() {
		return 0, fmt.Errorf("%w: node %d", ErrNodeLeaseUnavailable, s.lease.ID)
	}
	return s.node.Generate().Int64(), nil
}
