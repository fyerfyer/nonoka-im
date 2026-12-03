package biz

import (
	"context"
	"errors"
	"time"
)

// IdempotencyRecord is the persisted state of one Idempotency-Key.
type IdempotencyRecord struct {
	Status       string // in_progress | completed
	Fingerprint  string
	ResponseCode int
	ResponseBody []byte
	LockedUntil  time.Time
}

// IdempotencyStore persists keys scoped to (userID, key). Repositories live in
// the data layer; the HTTP middleware in internal/httpapi owns the protocol.
type IdempotencyStore interface {
	// Begin inserts or takes over a key. acquired=false means another request
	// owns the key or a completed response is available in the record.
	Begin(ctx context.Context, userID int64, key, fingerprint string, lockUntil time.Time) (record IdempotencyRecord, acquired bool, err error)
	// Complete stores the response of the winning request.
	Complete(ctx context.Context, userID int64, key, fingerprint string, code int, body []byte) error
	// Refresh extends the in-progress lock while a long handler is running.
	Refresh(ctx context.Context, userID int64, key, fingerprint string, lockUntil time.Time) error
}

// ErrIdempotencyMismatch is returned when a key is reused with a different
// request fingerprint.
var ErrIdempotencyMismatch = errors.New("idempotency key reused with a different request")
