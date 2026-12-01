package realtime

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newRedisRunEventStoreForTest(t *testing.T) (*RedisRunEventStore, redis.UniversalClient) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewRedisRunEventStore(client), client
}

func TestRedisRunEventStoreAppendAssignsSequenceInOneScript(t *testing.T) {
	store, _ := newRedisRunEventStoreForTest(t)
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
	store, _ := newRedisRunEventStoreForTest(t)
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
