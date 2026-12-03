package messaging

import (
	"errors"
	"fmt"
)

// ErrTransient marks a messaging transport failure that may succeed if the
// same request is retried. Adapters wrap network errors and retryable HTTP
// statuses (429/5xx) with Transient; permanent client errors are returned
// unwrapped so callers never retry them.
var ErrTransient = errors.New("messaging transient failure")

// Transient wraps err as a retryable messaging transport failure.
func Transient(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrTransient, err)
}

// IsTransient reports whether err is a retryable messaging transport failure.
func IsTransient(err error) bool {
	return errors.Is(err, ErrTransient)
}
