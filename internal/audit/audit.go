// Package audit records append-only, redacted events for sensitive platform
// and agent operations. It is a shared usecase package: transports and
// application services depend on it, while the PostgreSQL adapter implements
// its Store port.
package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/go-kratos/kratos/v2/log"
)

// RequestMeta is the HTTP correlation metadata attached by the transport layer.
type RequestMeta struct {
	RequestID string
	TraceID   string
	IP        string
	UserAgent string
}

type metaKey struct{}

func WithRequestMeta(ctx context.Context, meta RequestMeta) context.Context {
	return context.WithValue(ctx, metaKey{}, meta)
}

func RequestMetaFromContext(ctx context.Context) RequestMeta {
	meta, _ := ctx.Value(metaKey{}).(RequestMeta)
	return meta
}

// Event is one immutable audit record. Before/After must contain only
// allowlisted, redacted fields; prompts, message bodies and credentials are
// never recorded.
type Event struct {
	ID           uint64
	ActorUserID  int64
	Action       string
	ResourceType string
	ResourceID   string
	Before       map[string]any
	After        map[string]any
	RequestID    string
	TraceID      string
	IP           string
	UserAgent    string
	Outcome      string
	ErrorCode    string
	CreatedAt    time.Time
}

// Store is the persistence port.
type Store interface {
	RecordAuditEvent(ctx context.Context, event Event) error
	ListAuditEvents(ctx context.Context, filter Filter, limit, offset int) ([]Event, int64, error)
	GetAuditEvent(ctx context.Context, id uint64) (*Event, error)
}

const (
	// OutboxMaxAttempts bounds automatic relay retries. Rows that reach the
	// limit remain in audit_outbox for operators (and count as failed in
	// AuditOutboxStats) instead of being silently dropped.
	OutboxMaxAttempts = 20
	// OutboxLease is the short claim lease used by the relay. A crashed relay
	// may reclaim the row once the lease expires.
	OutboxLease = 30 * time.Second
)

// OutboxStore is the durable fallback for audit events whose synchronous
// insert failed. It is a separate port so existing Store implementations keep
// working unchanged; Service detects it with a type assertion.
type OutboxStore interface {
	EnqueueAuditOutbox(ctx context.Context, event Event) error
	ClaimAuditOutbox(ctx context.Context, limit int) ([]AuditOutboxItem, error)
	CompleteAuditOutbox(ctx context.Context, id int64) error
	FailAuditOutbox(ctx context.Context, id int64, err error, retryAt time.Time) error
	AuditOutboxStats(ctx context.Context) (pending, failed int64, oldestAge time.Duration, err error)
}

// AuditOutboxItem is one claimed audit outbox row. Event is the decoded
// payload that the relay appends to audit_events.
type AuditOutboxItem struct {
	ID            int64
	Event         Event
	Attempts      int
	NextAttemptAt time.Time
	LockedUntil   *time.Time
	LastError     string
	CreatedAt     time.Time
}

type Filter struct {
	ActorUserID  int64
	Action       string
	ResourceType string
	ResourceID   string
	From         *time.Time
	To           *time.Time
}

// Service enriches events with request metadata and writes them.
type Service struct {
	Store Store
	// Outbox is optional. When nil, NewService uses Store if it implements
	// OutboxStore.
	Outbox OutboxStore
	// Log is used by best-effort callers. A default logger is used when nil.
	Log *log.Helper
}

func NewService(store Store) *Service {
	svc := &Service{Store: store}
	if outbox, ok := store.(OutboxStore); ok {
		svc.Outbox = outbox
	}
	return svc
}

func (s *Service) Record(ctx context.Context, event Event) error {
	if s == nil || s.Store == nil {
		return nil
	}
	return s.recordWithRetry(ctx, s.prepare(ctx, event))
}

// RecordOrEnqueue writes the event synchronously and, when that fails, stores
// it in the durable outbox for the relay. It returns an error only when both
// paths fail; a successful enqueue is enough for the caller to proceed.
func (s *Service) RecordOrEnqueue(ctx context.Context, event Event) error {
	if s == nil || s.Store == nil {
		return nil
	}
	event = s.prepare(ctx, event)
	recordErr := s.recordWithRetry(ctx, event)
	if recordErr == nil {
		return nil
	}
	outbox := s.outboxStore()
	if outbox == nil {
		return recordErr
	}
	// The business mutation already committed. Do not lose the fallback just
	// because the request context hit its deadline during the synchronous
	// attempt.
	enqueueCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if enqueueErr := outbox.EnqueueAuditOutbox(enqueueCtx, event); enqueueErr != nil {
		return fmt.Errorf("record audit event: %w; enqueue audit outbox: %w", recordErr, enqueueErr)
	}
	return nil
}

// RecordBestEffort tries the synchronous path and then the outbox. Failures are
// logged and never returned: audit must not turn an already-committed business
// action into an error.
func (s *Service) RecordBestEffort(ctx context.Context, event Event) {
	if err := s.RecordOrEnqueue(ctx, event); err != nil && s != nil {
		s.log().Warnf("audit event failed: action=%s resource=%s/%s: %v",
			event.Action, event.ResourceType, event.ResourceID, err)
	}
}

func (s *Service) outboxStore() OutboxStore {
	if s == nil {
		return nil
	}
	if s.Outbox != nil {
		return s.Outbox
	}
	if outbox, ok := s.Store.(OutboxStore); ok {
		return outbox
	}
	return nil
}

func (s *Service) log() *log.Helper {
	if s != nil && s.Log != nil {
		return s.Log
	}
	return log.NewHelper(log.DefaultLogger)
}

func (s *Service) prepare(ctx context.Context, event Event) Event {
	meta := RequestMetaFromContext(ctx)
	if event.RequestID == "" {
		event.RequestID = meta.RequestID
	}
	if event.TraceID == "" {
		event.TraceID = meta.TraceID
	}
	if event.IP == "" {
		event.IP = meta.IP
	}
	if event.UserAgent == "" {
		event.UserAgent = meta.UserAgent
	}
	if event.Outcome == "" {
		event.Outcome = "success"
	}
	event.IP = truncate(event.IP, 64)
	event.UserAgent = truncate(event.UserAgent, 512)
	event.RequestID = truncate(event.RequestID, 128)
	event.TraceID = truncate(event.TraceID, 64)
	event.ResourceID = truncate(event.ResourceID, 160)
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now()
	}
	// PostgreSQL timestamptz has microsecond precision. Truncating here keeps
	// the event identity stable between the direct insert and a later outbox
	// replay, which is what makes the relay idempotent.
	event.CreatedAt = event.CreatedAt.Truncate(time.Microsecond)
	return event
}

func (s *Service) recordWithRetry(ctx context.Context, event Event) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		err = s.Store.RecordAuditEvent(ctx, event)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt+1) * 50 * time.Millisecond):
		}
	}
	return err
}

func truncate(v string, max int) string {
	if len(v) <= max {
		return v
	}
	v = v[:max]
	for !utf8.ValidString(v) && len(v) > 0 {
		v = v[:len(v)-1]
	}
	return v
}

func (s *Service) List(ctx context.Context, filter Filter, limit, offset int) ([]Event, int64, error) {
	if s == nil || s.Store == nil {
		return nil, 0, nil
	}
	return s.Store.ListAuditEvents(ctx, filter, limit, offset)
}

func (s *Service) Get(ctx context.Context, id uint64) (*Event, error) {
	if s == nil || s.Store == nil {
		return nil, nil
	}
	return s.Store.GetAuditEvent(ctx, id)
}

// RecordFailure records a failed sensitive attempt. The error code is stable
// and never contains the raw error text.
func (s *Service) RecordFailure(ctx context.Context, actor int64, action, resourceType, resourceID, code string, details map[string]any) error {
	return s.Record(ctx, Event{
		ActorUserID: actor, Action: action, ResourceType: resourceType, ResourceID: resourceID,
		After: details, Outcome: "failure", ErrorCode: code,
	})
}

// MarshalDetails is a small helper for adapters that store JSONB.
func MarshalDetails(v map[string]any) ([]byte, error) {
	if len(v) == 0 {
		return nil, nil
	}
	return json.Marshal(v)
}
