package authz

import (
	"context"
	"time"
)

// invalidationPublishTimeout bounds best-effort publishing so a slow or dead
// broker never stalls an authorization write.
const invalidationPublishTimeout = 2 * time.Second

// InvalidationBus distributes cache invalidations across replicas. Publish is
// best effort: a failed publish must never fail the authorization write that
// triggered it. Subscribe blocks until ctx is canceled and calls handler for
// every message received from another process; implementations should
// reconnect on transient failures. An empty key or "*" means "invalidate
// everything".
type InvalidationBus interface {
	Publish(ctx context.Context, key string) error
	Subscribe(ctx context.Context, handler func(key string)) error
}

// SetInvalidationBus sets the publisher used after successful authorization
// writes. It does not start a subscription; use AttachInvalidationBus when the
// process should also consume remote invalidations.
func (a *OpenFGA) SetInvalidationBus(bus InvalidationBus) {
	if a == nil {
		return
	}
	a.busMu.Lock()
	a.bus = bus
	a.busMu.Unlock()
}

// AttachInvalidationBus sets the publisher and starts the subscription loop.
// The loop stops when ctx is canceled, so pass the process lifecycle context.
// It returns immediately; call it once at startup.
func (a *OpenFGA) AttachInvalidationBus(ctx context.Context, bus InvalidationBus) {
	if a == nil || bus == nil {
		return
	}
	a.SetInvalidationBus(bus)
	go func() {
		_ = bus.Subscribe(ctx, a.Invalidate)
	}()
}

// invalidateAfterWrite clears the local cache and broadcasts the invalidation.
// The broadcast is detached from the request deadline/cancellation and its
// error is intentionally ignored: the write has already succeeded.
func (a *OpenFGA) invalidateAfterWrite(ctx context.Context) {
	a.clearCache()
	a.publishInvalidation(ctx, "")
}

func (a *OpenFGA) publishInvalidation(ctx context.Context, key string) {
	if a == nil {
		return
	}
	a.busMu.RLock()
	bus := a.bus
	a.busMu.RUnlock()
	if bus == nil {
		return
	}
	publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), invalidationPublishTimeout)
	defer cancel()
	_ = bus.Publish(publishCtx, key)
}
