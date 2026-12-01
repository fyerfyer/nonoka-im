package realtime

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	runEventTTL       = 15 * time.Minute
	runEventMaxPerRun = 500
	runEventKeyPrefix = "agent:run:"
)

// appendRunEventScript assigns the sequence and appends the event in one
// round-trip. The event body is marshaled with Seq 0; the script replaces the
// first occurrence (the seq field, which is serialized before any free-form
// text) with the INCR result, then bounds and expires both keys.
var appendRunEventScript = redis.NewScript(`
local seq = redis.call('INCR', KEYS[1])
local body = string.gsub(ARGV[1], '"seq":0', '"seq":' .. tostring(seq), 1)
redis.call('RPUSH', KEYS[2], body)
redis.call('LTRIM', KEYS[2], -tonumber(ARGV[2]), -1)
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[3]))
return seq
`)

// RedisRunEventStore assigns sequence numbers with INCR and keeps a bounded
// per-run replay buffer. Delta events are never persisted to PostgreSQL.
type RedisRunEventStore struct {
	client redis.UniversalClient
}

func NewRedisRunEventStore(client redis.UniversalClient) *RedisRunEventStore {
	if client == nil {
		return nil
	}
	return &RedisRunEventStore{client: client}
}

// seqKey and listKey share the "{<runID>}" hash tag so the append script can
// touch both keys atomically on Redis Cluster. Without the tag the two keys
// hash to different slots and EVAL fails with CROSSSLOT.
func (s *RedisRunEventStore) seqKey(runID uint64) string {
	return fmt.Sprintf("%s{%d}:seq", runEventKeyPrefix, runID)
}

func (s *RedisRunEventStore) listKey(runID uint64) string {
	return fmt.Sprintf("%s{%d}:events", runEventKeyPrefix, runID)
}

func (s *RedisRunEventStore) Append(ctx context.Context, event RunEvent) (RunEvent, error) {
	if s == nil || s.client == nil {
		return event, fmt.Errorf("redis run event store unavailable")
	}
	// Seq is assigned inside the script. Keep the marshaled body in a stable
	// shape so the script can substitute the first "seq" field.
	event.Seq = 0
	if event.TimestampMs == 0 {
		event.TimestampMs = time.Now().UnixMilli()
	}
	body, err := json.Marshal(event)
	if err != nil {
		return event, err
	}
	seq, err := appendRunEventScript.Run(ctx, s.client,
		[]string{s.seqKey(event.RunID), s.listKey(event.RunID)},
		body, runEventMaxPerRun, int64(runEventTTL/time.Second),
	).Int64()
	if err != nil {
		return event, err
	}
	event.Seq = uint64(seq)
	return event, nil
}

func (s *RedisRunEventStore) Since(ctx context.Context, runID, afterSeq uint64) ([]RunEvent, error) {
	if s == nil || s.client == nil {
		return nil, nil
	}
	values, err := s.client.LRange(ctx, s.listKey(runID), 0, -1).Result()
	if err != nil {
		return nil, err
	}
	out := make([]RunEvent, 0, len(values))
	for _, value := range values {
		var event RunEvent
		if err := json.Unmarshal([]byte(value), &event); err != nil {
			continue
		}
		if event.Seq > afterSeq {
			out = append(out, event)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out, nil
}

// MemoryRunEventStore is a bounded in-process store for unit tests and
// single-process fallbacks.
type MemoryRunEventStore struct {
	mu     sync.Mutex
	seq    map[uint64]uint64
	events map[uint64][]RunEvent
}

func NewMemoryRunEventStore() *MemoryRunEventStore {
	return &MemoryRunEventStore{seq: map[uint64]uint64{}, events: map[uint64][]RunEvent{}}
}

func (s *MemoryRunEventStore) Append(_ context.Context, event RunEvent) (RunEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq[event.RunID]++
	event.Seq = s.seq[event.RunID]
	if event.TimestampMs == 0 {
		event.TimestampMs = time.Now().UnixMilli()
	}
	events := append(s.events[event.RunID], event)
	if len(events) > runEventMaxPerRun {
		events = events[len(events)-runEventMaxPerRun:]
	}
	s.events[event.RunID] = events
	return event, nil
}

func (s *MemoryRunEventStore) Since(_ context.Context, runID, afterSeq uint64) ([]RunEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	events := s.events[runID]
	out := make([]RunEvent, 0, len(events))
	for _, event := range events {
		if event.Seq > afterSeq {
			out = append(out, event)
		}
	}
	return out, nil
}
