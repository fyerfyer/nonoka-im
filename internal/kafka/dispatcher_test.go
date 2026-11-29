package kafka

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"
)

func TestKeyedDispatcherPreservesPerKeyOrder(t *testing.T) {
	const perKey = 40
	keys := []string{"a", "b", "c", "d"}
	var mu sync.Mutex
	seen := make(map[string][]int)
	done := make(chan kafka.Message, len(keys)*perKey)

	d := newKeyedDispatcher(8, 1024, func(_ context.Context, msg kafka.Message) bool {
		mu.Lock()
		seen[string(msg.Key)] = append(seen[string(msg.Key)], int(msg.Offset))
		mu.Unlock()
		time.Sleep(time.Millisecond)
		return true
	}, func(msg kafka.Message, ok bool) {
		if ok {
			done <- msg
		}
	}, log.DefaultLogger)
	d.start(context.Background())

	for i := 0; i < perKey; i++ {
		for _, key := range keys {
			if !d.dispatch(context.Background(), kafka.Message{Topic: "t", Key: []byte(key), Offset: int64(i)}) {
				t.Fatalf("dispatch failed for %s/%d", key, i)
			}
		}
	}

	timeout := time.After(10 * time.Second)
	for i := 0; i < len(keys)*perKey; i++ {
		select {
		case <-done:
		case <-timeout:
			t.Fatalf("timed out after %d completions", i)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	for _, key := range keys {
		got := seen[key]
		if len(got) != perKey {
			t.Fatalf("key %s: got %d messages, want %d", key, len(got), perKey)
		}
		for i, offset := range got {
			if offset != i {
				t.Fatalf("key %s out of order at %d: got offset %d", key, i, offset)
			}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d.stopAndDrain(ctx)
}

func TestKeyedDispatcherDrainsQueuedMessages(t *testing.T) {
	const total = 50
	var processed int
	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Add(total)
	d := newKeyedDispatcher(4, 128, func(_ context.Context, _ kafka.Message) bool {
		mu.Lock()
		processed++
		mu.Unlock()
		wg.Done()
		return true
	}, nil, log.DefaultLogger)
	d.start(context.Background())

	for i := 0; i < total; i++ {
		key := "k" + string(rune('a'+i%5))
		if !d.dispatch(context.Background(), kafka.Message{Topic: "t", Key: []byte(key), Offset: int64(i)}) {
			t.Fatalf("dispatch %d failed", i)
		}
	}
	wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d.stopAndDrain(ctx)
	mu.Lock()
	defer mu.Unlock()
	if processed != total {
		t.Fatalf("processed=%d want %d", processed, total)
	}
}

type fakeCommitter struct {
	mu      sync.Mutex
	batches [][]kafka.Message
	fail    int
}

func (f *fakeCommitter) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail > 0 {
		f.fail--
		return context.DeadlineExceeded
	}
	cp := append([]kafka.Message(nil), msgs...)
	f.batches = append(f.batches, cp)
	return nil
}

func TestCommitTrackerLowWatermark(t *testing.T) {
	fake := &fakeCommitter{}
	tracker := newCommitTracker(fake, 100, 20*time.Millisecond, log.DefaultLogger)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tracker.start(ctx)

	tracker.trackFetched(kafka.Message{Partition: 0, Offset: 0})
	tracker.trackFetched(kafka.Message{Partition: 0, Offset: 1})
	tracker.trackFetched(kafka.Message{Partition: 0, Offset: 2})

	// Finish out of order: offset 2 must not advance the watermark past 1.
	tracker.complete(kafka.Message{Partition: 0, Offset: 2}, true)
	time.Sleep(50 * time.Millisecond)
	fake.mu.Lock()
	for _, batch := range fake.batches {
		for _, m := range batch {
			if m.Offset > 0 {
				t.Fatalf("committed offset %d before the low watermark advanced", m.Offset)
			}
		}
	}
	fake.mu.Unlock()

	tracker.complete(kafka.Message{Partition: 0, Offset: 0}, true)
	tracker.complete(kafka.Message{Partition: 0, Offset: 1}, true)
	time.Sleep(100 * time.Millisecond)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	var offsets []int64
	for _, batch := range fake.batches {
		for _, m := range batch {
			offsets = append(offsets, m.Offset)
		}
	}
	if len(offsets) == 0 {
		t.Fatal("no offsets committed")
	}
	// Committing a higher contiguous offset implicitly commits lower ones, so
	// the final batch may contain only offset 2. It must never exceed 2.
	for _, off := range offsets {
		if off > 2 {
			t.Fatalf("committed offset %d beyond low watermark", off)
		}
	}
	max := offsets[0]
	for _, off := range offsets {
		if off > max {
			max = off
		}
	}
	if max != 2 {
		t.Fatalf("highest committed offset=%d want 2 (all=%v)", max, offsets)
	}
	tracker.stop()
}

func TestKeyedDispatcherRecoversHandlerPanic(t *testing.T) {
	done := make(chan kafka.Message, 4)
	d := newKeyedDispatcher(2, 32, func(_ context.Context, msg kafka.Message) bool {
		if string(msg.Key) == "panic" {
			panic("boom")
		}
		return true
	}, func(msg kafka.Message, ok bool) {
		done <- msg
	}, log.DefaultLogger)
	d.start(context.Background())
	if !d.dispatch(context.Background(), kafka.Message{Topic: "t", Key: []byte("panic"), Offset: 0}) {
		t.Fatal("dispatch panic message failed")
	}
	if !d.dispatch(context.Background(), kafka.Message{Topic: "t", Key: []byte("ok"), Offset: 0}) {
		t.Fatal("dispatch ok message failed")
	}
	timeout := time.After(5 * time.Second)
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-timeout:
			t.Fatal("dispatcher did not complete both messages")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d.stopAndDrain(ctx)
}

func TestKeyedDispatcherBatchesPerKeyInOrder(t *testing.T) {
	var mu sync.Mutex
	batches := make(map[string][][]int)
	var doneCount int

	d := newKeyedDispatcherWithBatch(2, 128, 3, nil,
		func(_ context.Context, msgs []kafka.Message) bool {
			mu.Lock()
			defer mu.Unlock()
			key := string(msgs[0].Key)
			offsets := make([]int, len(msgs))
			for i, msg := range msgs {
				if string(msg.Key) != key {
					t.Errorf("batch mixed keys: %q and %q", key, string(msg.Key))
				}
				offsets[i] = int(msg.Offset)
			}
			batches[key] = append(batches[key], offsets)
			return true
		},
		func(_ kafka.Message, ok bool) {
			if !ok {
				t.Error("batch was reported as failed")
			}
			mu.Lock()
			doneCount++
			mu.Unlock()
		}, log.DefaultLogger)

	d.start(context.Background())
	for i := 0; i < 7; i++ {
		if !d.dispatch(context.Background(), kafka.Message{Topic: "t", Key: []byte("a"), Offset: int64(i)}) {
			t.Fatal("dispatch a failed")
		}
	}
	for i := 0; i < 2; i++ {
		if !d.dispatch(context.Background(), kafka.Message{Topic: "t", Key: []byte("b"), Offset: int64(i)}) {
			t.Fatal("dispatch b failed")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	d.stopAndDrain(ctx)

	mu.Lock()
	defer mu.Unlock()
	if doneCount != 9 {
		t.Fatalf("onDone count = %d, want 9", doneCount)
	}
	for key, want := range map[string]int{"a": 7, "b": 2} {
		got := batches[key]
		next := 0
		for _, batch := range got {
			if len(batch) == 0 || len(batch) > 3 {
				t.Fatalf("key %s batch size = %d, want 1..3", key, len(batch))
			}
			for _, offset := range batch {
				if offset != next {
					t.Fatalf("key %s offsets not ordered: got %v at position %d", key, batch, next)
				}
				next++
			}
		}
		if next != want {
			t.Fatalf("key %s processed %d messages, want %d (batches %v)", key, next, want, got)
		}
	}
}
