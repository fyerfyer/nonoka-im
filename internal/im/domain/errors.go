package domain

import "errors"

var (
	// ErrIdempotencyConflict reports that a client_msg_id was reused for a
	// different logical message. Retrying cannot resolve it: the caller must
	// mint a new client_msg_id or reconcile with the canonical message.
	ErrIdempotencyConflict = errors.New("client_msg_id conflicts with an existing message")
)
