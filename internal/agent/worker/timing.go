package worker

import (
	"time"

	"github.com/fyerfyer/nonoka-im/internal/messaging"
)

// triggerEventAge returns how long a trigger event has waited between its IM
// message timestamp and run creation. A missing timestamp or a future
// timestamp (clock skew) is rejected instead of producing a negative or
// meaningless sample.
func triggerEventAge(ev messaging.MessageEvent, now time.Time) (time.Duration, bool) {
	if ev.Timestamp <= 0 {
		return 0, false
	}
	at := ev.Time()
	if at.After(now) {
		return 0, false
	}
	return now.Sub(at), true
}
