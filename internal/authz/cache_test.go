package authz

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	testStoreID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	testModelID = "01ARZ3NDEKTSV4RRFFQ69G5FAW"
)

func newTestOpenFGA(t *testing.T, opts CacheOptions, check func(context.Context, string, string, string) (bool, error)) *OpenFGA {
	t.Helper()
	a, err := NewOpenFGAWithOptions("http://openfga.invalid", testStoreID, testModelID, opts)
	if err != nil {
		t.Fatalf("NewOpenFGAWithOptions: %v", err)
	}
	a.checkTupleFn = check
	return a
}

func TestCacheOptionsDefaultsAndDenyClamp(t *testing.T) {
	a, err := NewOpenFGAWithOptions("http://openfga.invalid", testStoreID, testModelID, CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := CacheOptions{
		PositiveTTL: DefaultPositiveCacheTTL,
		DenyTTL:     DefaultDenyCacheTTL,
		MaxEntries:  DefaultCacheMaxEntries,
	}
	if a.cacheOpts != want {
		t.Fatalf("cacheOpts=%+v, want %+v", a.cacheOpts, want)
	}

	a, err = NewOpenFGAWithOptions("http://openfga.invalid", testStoreID, testModelID, CacheOptions{
		PositiveTTL: 100 * time.Millisecond,
		DenyTTL:     time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if a.cacheOpts.DenyTTL != 100*time.Millisecond {
		t.Fatalf("DenyTTL=%v, want clamped to PositiveTTL", a.cacheOpts.DenyTTL)
	}
}

func TestCachePositiveTTLExpiry(t *testing.T) {
	var calls atomic.Int64
	a := newTestOpenFGA(t, CacheOptions{PositiveTTL: 100 * time.Millisecond}, func(context.Context, string, string, string) (bool, error) {
		calls.Add(1)
		return true, nil
	})
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := a.CanReadFile(ctx, 7, "42"); err != nil {
			t.Fatalf("check %d: %v", i, err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("remote checks=%d, want 1 (second check must hit cache)", got)
	}
	stats := a.CacheStats()
	if stats.Hits != 1 || stats.Misses != 1 || stats.Entries != 1 {
		t.Fatalf("stats=%+v, want hits=1 misses=1 entries=1", stats)
	}

	time.Sleep(150 * time.Millisecond)
	if stats := a.CacheStats(); stats.Entries != 0 {
		t.Fatalf("Entries=%d after TTL expiry, want 0", stats.Entries)
	}
	if err := a.CanReadFile(ctx, 7, "42"); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("remote checks=%d after TTL expiry, want 2", got)
	}
}

func TestCacheDenyTTL(t *testing.T) {
	var calls atomic.Int64
	a := newTestOpenFGA(t, CacheOptions{
		PositiveTTL: time.Hour,
		DenyTTL:     30 * time.Millisecond,
	}, func(context.Context, string, string, string) (bool, error) {
		calls.Add(1)
		return false, nil
	})
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := a.CanReadFile(ctx, 7, "42"); !errors.Is(err, ErrDenied) {
			t.Fatalf("check %d: err=%v, want ErrDenied", i, err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("remote checks=%d, want 1 (second denied check must hit cache)", got)
	}
	if stats := a.CacheStats(); stats.DenyHits != 1 {
		t.Fatalf("DenyHits=%d, want 1", stats.DenyHits)
	}

	time.Sleep(80 * time.Millisecond)
	if err := a.CanReadFile(ctx, 7, "42"); !errors.Is(err, ErrDenied) {
		t.Fatalf("err=%v, want ErrDenied", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("remote checks=%d after deny TTL, want 2", got)
	}
}

func TestCacheMaxEntriesEviction(t *testing.T) {
	var mu sync.Mutex
	calls := make(map[string]int)
	a := newTestOpenFGA(t, CacheOptions{
		PositiveTTL: time.Hour,
		DenyTTL:     time.Hour,
		MaxEntries:  2,
	}, func(_ context.Context, subject, _, _ string) (bool, error) {
		mu.Lock()
		calls[subject]++
		mu.Unlock()
		return true, nil
	})
	ctx := context.Background()
	for uid := int64(1); uid <= 3; uid++ {
		if err := a.CanReadFile(ctx, uid, "f"); err != nil {
			t.Fatal(err)
		}
	}
	stats := a.CacheStats()
	if stats.Entries != 2 {
		t.Fatalf("Entries=%d, want bounded to 2", stats.Entries)
	}
	if stats.Evictions != 1 {
		t.Fatalf("Evictions=%d, want 1", stats.Evictions)
	}

	// The first inserted key is the oldest and must have been evicted.
	if err := a.CanReadFile(ctx, 1, "f"); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	got := calls["user:1"]
	mu.Unlock()
	if got != 2 {
		t.Fatalf("user 1 remote checks=%d, want 2 (evicted entry must be rechecked)", got)
	}

	// Continued churn must never grow past the bound.
	for uid := int64(10); uid < 110; uid++ {
		if err := a.CanReadFile(ctx, uid, "f"); err != nil {
			t.Fatal(err)
		}
	}
	if stats := a.CacheStats(); stats.Entries > 2 {
		t.Fatalf("Entries=%d after churn, want <= 2", stats.Entries)
	}
}

func TestCacheGenerationPreventsStaleFill(t *testing.T) {
	var calls atomic.Int64
	entered := make(chan struct{})
	release := make(chan struct{})
	a := newTestOpenFGA(t, CacheOptions{PositiveTTL: time.Hour}, func(context.Context, string, string, string) (bool, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return true, nil
	})

	done := make(chan error, 1)
	go func() {
		done <- a.CanReadFile(context.Background(), 1, "f")
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("remote check did not start")
	}
	// Invalidate while the check is in flight. The result must not be stored.
	a.clearCache()
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if stats := a.CacheStats(); stats.Entries != 0 {
		t.Fatalf("Entries=%d after invalidation, want 0 (stale fill must be dropped)", stats.Entries)
	}

	if err := a.CanReadFile(context.Background(), 1, "f"); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("remote checks=%d, want 2 (invalidated result must be refetched)", got)
	}
}

func TestCacheDisabledBypassesCache(t *testing.T) {
	var calls atomic.Int64
	a := newTestOpenFGA(t, CacheOptions{Disabled: true}, func(context.Context, string, string, string) (bool, error) {
		calls.Add(1)
		return true, nil
	})
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := a.CanReadFile(ctx, 7, "42"); err != nil {
			t.Fatal(err)
		}
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("remote checks=%d, want 2 with cache disabled", got)
	}
	if stats := a.CacheStats(); stats.Entries != 0 || stats.Hits != 0 {
		t.Fatalf("stats=%+v, want empty cache stats", stats)
	}
}

func TestCheckSingleflightCollapsesConcurrentMisses(t *testing.T) {
	var calls atomic.Int64
	entered := make(chan struct{})
	release := make(chan struct{})
	a := newTestOpenFGA(t, CacheOptions{PositiveTTL: time.Hour}, func(context.Context, string, string, string) (bool, error) {
		calls.Add(1)
		close(entered)
		<-release
		return true, nil
	})

	const goroutines = 20
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			if err := a.CanReadFile(context.Background(), 1, "f"); err != nil {
				t.Errorf("concurrent check: %v", err)
			}
		}()
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("remote check did not start")
	}
	// Give the other callers time to join the in-flight singleflight call.
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("remote checks=%d, want 1 collapsed check", got)
	}
}

type fakeInvalidationBus struct {
	mu         sync.Mutex
	published  []string
	publishErr error
	handler    func(string)
	subscribed chan struct{}
}

func newFakeInvalidationBus() *fakeInvalidationBus {
	return &fakeInvalidationBus{subscribed: make(chan struct{})}
}

func (b *fakeInvalidationBus) Publish(_ context.Context, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.published = append(b.published, key)
	return b.publishErr
}

func (b *fakeInvalidationBus) Subscribe(ctx context.Context, handler func(string)) error {
	b.mu.Lock()
	b.handler = handler
	b.mu.Unlock()
	close(b.subscribed)
	<-ctx.Done()
	return ctx.Err()
}

func (b *fakeInvalidationBus) deliver(key string) {
	b.mu.Lock()
	handler := b.handler
	b.mu.Unlock()
	if handler != nil {
		handler(key)
	}
}

func (b *fakeInvalidationBus) setPublishErr(err error) {
	b.mu.Lock()
	b.publishErr = err
	b.mu.Unlock()
}

func (b *fakeInvalidationBus) publishedKeys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.published...)
}

func TestInvalidationBusClearsLocalCache(t *testing.T) {
	var calls atomic.Int64
	a := newTestOpenFGA(t, CacheOptions{PositiveTTL: time.Hour, DenyTTL: time.Hour}, func(context.Context, string, string, string) (bool, error) {
		calls.Add(1)
		return true, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bus := newFakeInvalidationBus()
	a.AttachInvalidationBus(ctx, bus)
	select {
	case <-bus.subscribed:
	case <-time.After(time.Second):
		t.Fatal("invalidation subscription did not start")
	}

	if err := a.CanReadFile(ctx, 1, "f"); err != nil {
		t.Fatal(err)
	}
	if err := a.CanReadFile(ctx, 2, "f"); err != nil {
		t.Fatal(err)
	}
	if stats := a.CacheStats(); stats.Entries != 2 {
		t.Fatalf("Entries=%d, want 2", stats.Entries)
	}

	// A key-specific invalidation drops only that tuple.
	bus.deliver(cacheKey(user(1), "can_read", "file:f"))
	if stats := a.CacheStats(); stats.Entries != 1 {
		t.Fatalf("Entries=%d after key invalidation, want 1", stats.Entries)
	}
	// A broadcast invalidation drops everything.
	bus.deliver("")
	if stats := a.CacheStats(); stats.Entries != 0 {
		t.Fatalf("Entries=%d after broadcast invalidation, want 0", stats.Entries)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("remote checks=%d, invalidation itself must not check OpenFGA", got)
	}

	if err := a.CanReadFile(ctx, 1, "f"); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("remote checks=%d, want 3 after invalidation", got)
	}
}

func TestWritePublishesInvalidationBestEffort(t *testing.T) {
	var writes atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writes.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
	}))
	defer server.Close()

	a, err := NewOpenFGAWithOptions(server.URL, testStoreID, testModelID, CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	bus := newFakeInvalidationBus()
	a.SetInvalidationBus(bus)
	ctx := context.Background()
	if err := a.SetFileOwner(ctx, "file-1", 42); err != nil {
		t.Fatalf("SetFileOwner: %v", err)
	}
	if got := writes.Load(); got != 1 {
		t.Fatalf("writes=%d, want 1", got)
	}
	keys := bus.publishedKeys()
	if len(keys) != 1 || keys[0] != "" {
		t.Fatalf("published=%q, want one broadcast key", keys)
	}

	// A failed publish must not fail the already-committed write.
	bus.setPublishErr(errors.New("redis unavailable"))
	if err := a.SetFileOwner(ctx, "file-2", 42); err != nil {
		t.Fatalf("write must succeed when publish fails: %v", err)
	}
	if got := writes.Load(); got != 2 {
		t.Fatalf("writes=%d, want 2", got)
	}
	if got := len(bus.publishedKeys()); got != 2 {
		t.Fatalf("publish attempts=%d, want 2", got)
	}
}

func TestWriteFailureDoesNotPublish(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"validation_error","message":"boom"}`))
	}))
	defer server.Close()

	a, err := NewOpenFGAWithOptions(server.URL, testStoreID, testModelID, CacheOptions{})
	if err != nil {
		t.Fatal(err)
	}
	bus := newFakeInvalidationBus()
	a.SetInvalidationBus(bus)
	if err := a.SetFileOwner(context.Background(), "file-1", 42); err == nil {
		t.Fatal("expected write failure")
	}
	if got := bus.publishedKeys(); len(got) != 0 {
		t.Fatalf("published=%q after failed write, want none", got)
	}
}
