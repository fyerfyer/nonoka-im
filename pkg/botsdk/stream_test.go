package botsdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type chunkRecord struct {
	Seq   uint64 `json:"seq"`
	Delta string `json:"delta"`
}

type streamRecord struct {
	mu sync.Mutex

	chunks    []chunkRecord
	events    []string
	finalized string
	finalizes int
	aborted   bool

	chunkC       chan struct{}
	failChunks   atomic.Int32
	failFinal    atomic.Int32
	deleteCalled atomic.Int32
}

func newStreamServer(t *testing.T, rec *streamRecord) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/bot/streams":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"stream_id":"bst_test","client_msg_id":"stream-1"}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/chunks"):
			var chunk chunkRecord
			if err := json.NewDecoder(r.Body).Decode(&chunk); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if rec.failChunks.Load() > 0 {
				rec.failChunks.Add(-1)
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"code":"DELIVERY_UNAVAILABLE"}`))
				return
			}
			rec.mu.Lock()
			rec.chunks = append(rec.chunks, chunk)
			rec.events = append(rec.events, fmt.Sprintf("chunk:%d:%s", chunk.Seq, chunk.Delta))
			rec.mu.Unlock()
			select {
			case rec.chunkC <- struct{}{}:
			default:
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = fmt.Fprintf(w, `{"stream_id":"bst_test","seq":%d}`, chunk.Seq)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/finalize"):
			var body struct {
				Content string `json:"content"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if rec.failFinal.Load() > 0 {
				rec.failFinal.Add(-1)
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"code":"DELIVERY_UNAVAILABLE"}`))
				return
			}
			rec.mu.Lock()
			rec.finalizes++
			rec.finalized = body.Content
			rec.events = append(rec.events, "finalize:"+body.Content)
			rec.mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"client_msg_id":"stream-1","accepted_at":"2026-11-26T00:00:00Z"}`))
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/bot/streams/"):
			rec.deleteCalled.Add(1)
			rec.mu.Lock()
			rec.aborted = true
			rec.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func newTestStream(t *testing.T, opts ...StreamOption) (*Stream, *streamRecord) {
	t.Helper()
	rec := &streamRecord{chunkC: make(chan struct{}, 64)}
	server := newStreamServer(t, rec)
	client, err := New(Config{BaseURL: server.URL, Token: "nb_test"})
	if err != nil {
		t.Fatal(err)
	}
	options := append([]StreamOption{WithClientMsgID("stream-1")}, opts...)
	stream, err := client.NewStream(context.Background(), "grp_test", options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream, rec
}

func (r *streamRecord) chunkSnapshot() []chunkRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]chunkRecord(nil), r.chunks...)
}

func (r *streamRecord) eventSnapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

func waitForChunks(t *testing.T, rec *streamRecord, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-rec.chunkC:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for chunk %d", i+1)
		}
	}
}

func waitStreamLoopDone(t *testing.T, stream *Stream) {
	t.Helper()
	select {
	case <-stream.loopDone:
	case <-time.After(time.Second):
		t.Fatal("stream flush loop did not stop")
	}
}

func TestStreamFlushesAtByteThreshold(t *testing.T) {
	stream, rec := newTestStream(t, WithBatchSize(8), WithFlushInterval(time.Hour))
	ctx := context.Background()

	if err := stream.Write(ctx, "abc"); err != nil {
		t.Fatal(err)
	}
	if chunks := rec.chunkSnapshot(); len(chunks) != 0 {
		t.Fatalf("expected no chunk below threshold, got %+v", chunks)
	}

	if err := stream.Write(ctx, "defgh"); err != nil {
		t.Fatal(err)
	}
	chunks := rec.chunkSnapshot()
	if len(chunks) != 1 {
		t.Fatalf("expected one chunk, got %+v", chunks)
	}
	if chunks[0].Seq != 1 || chunks[0].Delta != "abcdefgh" {
		t.Fatalf("unexpected chunk: %+v", chunks[0])
	}
}

func TestStreamFlushesLowRateDeltaOnTimer(t *testing.T) {
	stream, rec := newTestStream(t, WithBatchSize(4096), WithFlushInterval(15*time.Millisecond))
	if err := stream.Write(context.Background(), "hello"); err != nil {
		t.Fatal(err)
	}
	waitForChunks(t, rec, 1)

	chunks := rec.chunkSnapshot()
	if len(chunks) != 1 || chunks[0].Seq != 1 || chunks[0].Delta != "hello" {
		t.Fatalf("unexpected timer flush: %+v", chunks)
	}

	// A drained stream must not keep re-posting or keep the timer armed.
	time.Sleep(80 * time.Millisecond)
	if chunks := rec.chunkSnapshot(); len(chunks) != 1 {
		t.Fatalf("expected only one chunk after drain, got %+v", chunks)
	}
}

func TestStreamWriteBatchFlushAndFinalize(t *testing.T) {
	stream, rec := newTestStream(t, WithBatchSize(10), WithFlushInterval(time.Hour))
	ctx := context.Background()

	if err := stream.WriteBatch(ctx, "ab", "cd", ""); err != nil {
		t.Fatal(err)
	}
	if err := stream.WriteBatch(ctx, "ef"); err != nil {
		t.Fatal(err)
	}
	if chunks := rec.chunkSnapshot(); len(chunks) != 0 {
		t.Fatalf("expected no chunk before flush, got %+v", chunks)
	}
	if err := stream.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	if err := stream.WriteBatch(ctx, "gh", "ijkl"); err != nil {
		t.Fatal(err)
	}
	result, err := stream.Finalize(ctx, "abcdefghijkl")
	if err != nil {
		t.Fatal(err)
	}
	if result.ClientMsgID != "stream-1" {
		t.Fatalf("unexpected client message id: %+v", result)
	}
	waitStreamLoopDone(t, stream)

	events := rec.eventSnapshot()
	want := []string{"chunk:1:abcdef", "chunk:2:ghijkl", "finalize:abcdefghijkl"}
	if strings.Join(events, "|") != strings.Join(want, "|") {
		t.Fatalf("unexpected request order: got %v want %v", events, want)
	}
}

func TestStreamFinalizeFlushesPendingFirst(t *testing.T) {
	stream, rec := newTestStream(t, WithBatchSize(4096), WithFlushInterval(time.Hour))
	if err := stream.Write(context.Background(), "pending"); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Finalize(context.Background(), "pending final"); err != nil {
		t.Fatal(err)
	}
	waitStreamLoopDone(t, stream)

	events := rec.eventSnapshot()
	want := []string{"chunk:1:pending", "finalize:pending final"}
	if strings.Join(events, "|") != strings.Join(want, "|") {
		t.Fatalf("finalize must flush pending first: got %v want %v", events, want)
	}
}

func TestStreamAbortStopsTimerAndRejectsWrites(t *testing.T) {
	stream, rec := newTestStream(t, WithBatchSize(4096), WithFlushInterval(200*time.Millisecond))
	ctx := context.Background()

	if err := stream.Write(ctx, "discard me"); err != nil {
		t.Fatal(err)
	}
	if err := stream.Abort(ctx); err != nil {
		t.Fatal(err)
	}
	waitStreamLoopDone(t, stream)
	if rec.deleteCalled.Load() != 1 {
		t.Fatalf("expected one DELETE, got %d", rec.deleteCalled.Load())
	}

	time.Sleep(250 * time.Millisecond)
	if chunks := rec.chunkSnapshot(); len(chunks) != 0 {
		t.Fatalf("aborted stream must not flush, got %+v", chunks)
	}
	if err := stream.Write(ctx, "late"); !errors.Is(err, ErrStreamClosed) {
		t.Fatalf("write after abort = %v, want ErrStreamClosed", err)
	}
	if err := stream.Abort(ctx); err != nil {
		t.Fatalf("second abort: %v", err)
	}
	if rec.deleteCalled.Load() != 1 {
		t.Fatalf("second abort repeated DELETE: %d", rec.deleteCalled.Load())
	}
}

func TestStreamCloseStopsLoopWithoutAbort(t *testing.T) {
	stream, rec := newTestStream(t, WithBatchSize(4096), WithFlushInterval(time.Hour))
	if err := stream.Write(context.Background(), "pending"); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	waitStreamLoopDone(t, stream)
	if rec.aborted {
		t.Fatal("Close must not call the abort endpoint")
	}
	if err := stream.Write(context.Background(), "late"); !errors.Is(err, ErrStreamClosed) {
		t.Fatalf("write after close = %v, want ErrStreamClosed", err)
	}
}

func TestStreamRetriesFailedChunkWithSameSequence(t *testing.T) {
	stream, rec := newTestStream(t,
		WithBatchSize(1), WithFlushInterval(time.Hour), WithMaxRetries(-1))
	ctx := context.Background()

	rec.failChunks.Store(1)
	if err := stream.Write(ctx, "hello"); err == nil {
		t.Fatal("expected the chunk request to fail")
	}
	if chunks := rec.chunkSnapshot(); len(chunks) != 0 {
		t.Fatalf("failed chunk must not be recorded, got %+v", chunks)
	}
	if err := stream.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := stream.Write(ctx, " world"); err != nil {
		t.Fatal(err)
	}

	chunks := rec.chunkSnapshot()
	if len(chunks) != 2 {
		t.Fatalf("expected two accepted chunks, got %+v", chunks)
	}
	if chunks[0].Seq != 1 || chunks[0].Delta != "hello" {
		t.Fatalf("retry changed seq or payload: %+v", chunks[0])
	}
	if chunks[1].Seq != 2 || chunks[1].Delta != " world" {
		t.Fatalf("sequence did not advance after retry: %+v", chunks[1])
	}
}

func TestStreamWriteBackpressure(t *testing.T) {
	stream, rec := newTestStream(t,
		WithBatchSize(1024), WithMaxPendingBytes(8), WithFlushInterval(time.Hour))
	ctx := context.Background()

	if err := stream.Write(ctx, "12345678"); err != nil {
		t.Fatal(err)
	}
	if err := stream.Write(ctx, "x"); !errors.Is(err, ErrStreamBackpressure) {
		t.Fatalf("write over the limit = %v, want ErrStreamBackpressure", err)
	}
	if err := stream.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	chunks := rec.chunkSnapshot()
	if len(chunks) != 1 || chunks[0].Delta != "12345678" {
		t.Fatalf("rejected delta must not be buffered: %+v", chunks)
	}
}

func TestStreamConfigDefaults(t *testing.T) {
	cfg := (StreamConfig{}).normalized()
	if cfg.FlushInterval != 50*time.Millisecond {
		t.Fatalf("FlushInterval = %v, want 50ms", cfg.FlushInterval)
	}
	if cfg.BatchSize != 256 {
		t.Fatalf("BatchSize = %d, want 256", cfg.BatchSize)
	}
	if cfg.MaxPendingBytes != 64<<10 {
		t.Fatalf("MaxPendingBytes = %d, want 64 KiB", cfg.MaxPendingBytes)
	}
	if cfg.MaxRetries != 2 {
		t.Fatalf("MaxRetries = %d, want 2", cfg.MaxRetries)
	}
	if got := (StreamConfig{MaxRetries: -1}).normalized().MaxRetries; got != 0 {
		t.Fatalf("negative MaxRetries = %d, want 0", got)
	}
}

func TestStreamFinalizeCanBeRetried(t *testing.T) {
	stream, rec := newTestStream(t, WithBatchSize(4096), WithFlushInterval(time.Hour), WithMaxRetries(-1))
	ctx := context.Background()

	if err := stream.Write(ctx, "delta"); err != nil {
		t.Fatal(err)
	}
	rec.failFinal.Store(1)
	if _, err := stream.Finalize(ctx, "full"); err == nil {
		t.Fatal("expected the first finalize to fail")
	}
	if err := stream.Write(ctx, "more"); !errors.Is(err, ErrStreamClosed) {
		t.Fatalf("write during finalizing = %v, want ErrStreamClosed", err)
	}
	if err := stream.Flush(ctx); !errors.Is(err, ErrStreamClosed) {
		t.Fatalf("flush during finalizing = %v, want ErrStreamClosed", err)
	}

	result, err := stream.Finalize(ctx, "full")
	if err != nil {
		t.Fatal(err)
	}
	if result.ClientMsgID != "stream-1" {
		t.Fatalf("unexpected result: %+v", result)
	}
	waitStreamLoopDone(t, stream)

	events := rec.eventSnapshot()
	want := []string{"chunk:1:delta", "finalize:full"}
	if strings.Join(events, "|") != strings.Join(want, "|") {
		t.Fatalf("unexpected request order: got %v want %v", events, want)
	}
}

func TestStreamConcurrentWrites(t *testing.T) {
	stream, rec := newTestStream(t, WithBatchSize(64), WithFlushInterval(5*time.Millisecond))
	const writers, perWriter = 8, 50

	var wg sync.WaitGroup
	errs := make(chan error, writers*perWriter)
	for writer := 0; writer < writers; writer++ {
		wg.Add(1)
		go func(writer int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				if err := stream.Write(context.Background(), fmt.Sprintf("%02d-%02d|", writer, i)); err != nil {
					errs <- err
					return
				}
			}
		}(writer)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := stream.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Finalize(context.Background(), "done"); err != nil {
		t.Fatal(err)
	}
	waitStreamLoopDone(t, stream)

	chunks := rec.chunkSnapshot()
	var joined strings.Builder
	for i, chunk := range chunks {
		if chunk.Seq != uint64(i+1) {
			t.Fatalf("chunk %d has seq %d, want %d", i, chunk.Seq, i+1)
		}
		joined.WriteString(chunk.Delta)
	}
	text := joined.String()
	for writer := 0; writer < writers; writer++ {
		for i := 0; i < perWriter; i++ {
			token := fmt.Sprintf("%02d-%02d|", writer, i)
			if got := strings.Count(text, token); got != 1 {
				t.Fatalf("token %q appears %d times", token, got)
			}
		}
	}
}
