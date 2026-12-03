package app

import "time"

// outboxPublishAge returns the delay from outbox row creation to a successful
// Kafka publish. A zero or future created_at is rejected instead of recording a
// meaningless sample; some tests and legacy rows do not populate the field.
func outboxPublishAge(createdAt, now time.Time) (time.Duration, bool) {
	if createdAt.IsZero() || createdAt.After(now) {
		return 0, false
	}
	return now.Sub(createdAt), true
}
