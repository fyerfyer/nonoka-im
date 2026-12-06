// Package transient defines the shared marker for retryable infrastructure
// failures. It has no dependency on storage drivers or application packages so
// pure domain packages can mark and recognize temporary outages without
// importing adapters.
package transient

import (
	"context"
	"errors"
	"fmt"
	"net"
)

// ErrTransient marks a failure that may succeed if the same operation is
// retried after the dependency recovers.
var ErrTransient = errors.New("transient infrastructure error")

// Mark wraps err with ErrTransient. It preserves the original error for logs
// and returns nil for nil.
func Mark(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrTransient) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrTransient, err)
}

// Is reports whether err is a retryable infrastructure failure that can be
// recognized without driver-specific inspection: the shared sentinel, context
// expiry, or a network timeout. Mongo/Postgres driver errors are handled by
// the classify subpackage so this package stays dependency-free.
func Is(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrTransient) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && (netErr.Timeout() || netErr.Temporary())
}
