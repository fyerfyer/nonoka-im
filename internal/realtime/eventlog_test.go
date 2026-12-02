package realtime

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newRedisRunEventStoreForTest(t *testing.T) (*RedisRunEventStore, redis.UniversalClient, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedisRunEventStore(client), client, mr
}

// hashTag returns the substring between the first '{' and the following '}',
// which is the only part Redis Cluster hashes when computing a key's slot.
func hashTag(key string) string {
	open := strings.IndexByte(key, '{')
	if open < 0 {
		return ""
	}
	closeIdx := strings.IndexByte(key[open+1:], '}')
	if closeIdx < 0 {
		return ""
	}
	return key[open+1 : open+1+closeIdx]
}

func TestRedisRunEventStoreKeysShareRunHashTag(t *testing.T) {
	store := &RedisRunEventStore{}

	for _, runID := range []uint64{0, 7, 42, 1<<64 - 1} {
		seqKey := store.seqKey(runID)
		listKey := store.listKey(runID)
		wantTag := fmt.Sprintf("{%d}", runID)
		wantBody := fmt.Sprintf("%d", runID)

		if !strings.Contains(seqKey, wantTag) {
			t.Fatalf("seqKey(%d) = %q, want it to contain %q", runID, seqKey, wantTag)
		}
		if !strings.Contains(listKey, wantTag) {
			t.Fatalf("listKey(%d) = %q, want it to contain %q", runID, listKey, wantTag)
		}
		seqTag, listTag := hashTag(seqKey), hashTag(listKey)
		if seqTag != wantBody {
			t.Fatalf("seqKey(%d) hash tag = %q, want body %q", runID, seqTag, wantBody)
		}
		if listTag != wantBody {
			t.Fatalf("listKey(%d) hash tag = %q, want body %q", runID, listTag, wantBody)
		}
		if seqTag != listTag {
			t.Fatalf("run %d keys hash to different tags: %q vs %q", runID, seqTag, listTag)
		}
	}
}

func TestRedisRunEventStoreReplaysUnderHashTaggedKeys(t *testing.T) {
	store, client, mr := newRedisRunEventStoreForTest(t)
	ctx := context.Background()

	const runID = 11
	if _, err := store.Append(ctx, RunEvent{RunID: runID, Type: RunStarted}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Append(ctx, RunEvent{RunID: runID, Type: RunDelta, Delta: "hello"}); err != nil {
		t.Fatal(err)
	}

	seqKey := fmt.Sprintf("agent:run:{%d}:seq", runID)
	listKey := fmt.Sprintf("agent:run:{%d}:events", runID)
	if got, err := client.Get(ctx, seqKey).Result(); err != nil || got != "2" {
		t.Fatalf("seq key %q = %q (err %v), want \"2\"", seqKey, got, err)
	}
	if got := client.LLen(ctx, listKey).Val(); got != 2 {
		t.Fatalf("list key %q length = %d, want 2", listKey, got)
	}
	// Writes must not fall back to the legacy untagged keys.
	legacy := []string{
		fmt.Sprintf("agent:run:%d:seq", runID),
		fmt.Sprintf("agent:run:%d:events", runID),
	}
	if got := client.Exists(ctx, legacy...).Val(); got != 0 {
		t.Fatalf("legacy keys exist: %v", mr.Keys())
	}
	if ttl := mr.TTL(seqKey); ttl != runEventTTL {
		t.Fatalf("seq key TTL = %s, want %s", ttl, runEventTTL)
	}
	if ttl := mr.TTL(listKey); ttl != runEventTTL {
		t.Fatalf("list key TTL = %s, want %s", ttl, runEventTTL)
	}

	all, err := store.Since(ctx, runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 || all[0].Seq != 1 || all[1].Seq != 2 {
		t.Fatalf("full replay = %+v", all)
	}
	tail, err := store.Since(ctx, runID, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(tail) != 1 || tail[0].Seq != 2 || tail[0].Delta != "hello" {
		t.Fatalf("tail replay = %+v", tail)
	}
}

func TestRedisRunEventStoreAppendAssignsSequenceInOneScript(t *testing.T) {
	store, _, _ := newRedisRunEventStoreForTest(t)
	ctx := context.Background()

	first, err := store.Append(ctx, RunEvent{RunID: 7, Seq: 99, Type: RunStarted})
	if err != nil {
		t.Fatal(err)
	}
	if first.Seq != 1 {
		t.Fatalf("first seq = %d, want 1", first.Seq)
	}
	// A delta containing the literal JSON fragment must not corrupt the
	// substituted sequence field.
	second, err := store.Append(ctx, RunEvent{
		RunID: 7, Type: RunDelta, Delta: `say "seq":0`,
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.Seq != 2 {
		t.Fatalf("second seq = %d, want 2", second.Seq)
	}
	if second.Delta != `say "seq":0` {
		t.Fatalf("delta corrupted: %q", second.Delta)
	}

	events, err := store.Since(ctx, 7, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("replay has %d events, want 2", len(events))
	}
	if events[0].Seq != 1 || events[0].Type != RunStarted {
		t.Fatalf("event 0 = %+v", events[0])
	}
	if events[1].Seq != 2 || events[1].Type != RunDelta || events[1].Delta != `say "seq":0` {
		t.Fatalf("event 1 = %+v", events[1])
	}
}

func TestRedisRunEventStoreBoundsReplayBuffer(t *testing.T) {
	store, _, _ := newRedisRunEventStoreForTest(t)
	ctx := context.Background()

	for i := 0; i < runEventMaxPerRun+25; i++ {
		event, err := store.Append(ctx, RunEvent{RunID: 8, Type: RunDelta, Delta: "x"})
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if event.Seq != uint64(i+1) {
			t.Fatalf("append %d seq = %d", i, event.Seq)
		}
	}
	events, err := store.Since(ctx, 8, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != runEventMaxPerRun {
		t.Fatalf("replay has %d events, want %d", len(events), runEventMaxPerRun)
	}
	if events[0].Seq != 26 {
		t.Fatalf("oldest retained seq = %d, want 26", events[0].Seq)
	}
	if events[len(events)-1].Seq != runEventMaxPerRun+25 {
		t.Fatalf("newest seq = %d, want %d", events[len(events)-1].Seq, runEventMaxPerRun+25)
	}
}
