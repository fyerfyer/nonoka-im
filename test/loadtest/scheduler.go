package main

import (
	"context"
	"time"
)

// sendScheduler paces one load-test client. The default smooth mode uses
// absolute deadlines and a per-user phase so that, in aggregate, senders are
// evenly spread across an interval instead of all firing on the same ticker
// boundary. When the caller falls behind by a full interval it skips missed
// ticks rather than bursting to catch up.
//
// With smooth=false the scheduler uses the legacy time.Ticker behaviour (first
// send after one full interval, no phase, no skipping) so old and new runs can
// be compared directly.
type sendScheduler struct {
	interval time.Duration
	smooth   bool
	end      time.Time

	// next is the next absolute send deadline in smooth mode, or the ticker's
	// nominal deadline in burst mode (used only for lag reporting).
	next   time.Time
	ticker *time.Ticker

	// expected is the number of sends this scheduler should produce in the
	// measured window.
	expected int64

	// skipped counts missed ticks dropped while behind. lags holds the
	// scheduled-deadline to actual-send delay for sends that did happen (ms).
	skipped int64
	lags    []float64
}

// newSendScheduler builds a scheduler for one client.
//
// phase = interval * globalIndex / totalUsers
//
// globalIndex must be the token's original index in the full token pool, not
// the local shard position, so multi-process shards interleave phases.
func newSendScheduler(start time.Time, window, interval time.Duration, globalIndex, totalUsers int, smooth bool) *sendScheduler {
	if interval <= 0 {
		interval = time.Millisecond
	}
	if totalUsers < 1 {
		totalUsers = 1
	}
	if globalIndex < 0 {
		globalIndex = 0
	}
	if globalIndex >= totalUsers {
		globalIndex %= totalUsers
	}

	s := &sendScheduler{
		interval: interval,
		smooth:   smooth,
		end:      start.Add(window),
	}
	phase := time.Duration(int64(interval) * int64(globalIndex) / int64(totalUsers))

	if smooth {
		s.next = start.Add(phase)
		s.expected = expectedSmoothSends(window, interval, phase)
		return s
	}

	// Legacy ticker behaviour: independent of global index and phase.
	s.ticker = time.NewTicker(interval)
	s.next = start.Add(interval)
	s.expected = int64(window / interval)
	return s
}

// expectedSmoothSends counts ticks at phase, phase+interval, ... that fall
// strictly before the end of the window.
func expectedSmoothSends(window, interval, phase time.Duration) int64 {
	if window <= 0 || interval <= 0 || phase >= window {
		return 0
	}
	remaining := window - phase
	return int64((remaining + interval - 1) / interval)
}

// Wait blocks until the next scheduled send. It returns false when the context
// is done. In smooth mode, missed ticks are skipped; the caller sends exactly
// once for each true return.
func (s *sendScheduler) Wait(ctx context.Context) bool {
	if !s.smooth {
		select {
		case <-ctx.Done():
			return false
		case <-s.ticker.C:
		}
		// Do not send a tick whose nominal deadline is at or after the end of
		// the measured window; expectedSends uses the same strict boundary.
		now := time.Now()
		if !s.next.Before(s.end) || !now.Before(s.end) {
			return false
		}
		s.recordLag(now.Sub(s.next))
		s.next = s.next.Add(s.interval)
		return true
	}

	for {
		if !s.next.Before(s.end) {
			return false
		}
		delay := time.Until(s.next)
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return false
			case <-timer.C:
			}
		} else {
			select {
			case <-ctx.Done():
				return false
			default:
			}
		}

		now := time.Now()
		if !now.Before(s.end) {
			return false
		}
		deadline := s.next
		lag := now.Sub(deadline)
		if lag < 0 {
			lag = 0
		}
		if lag >= s.interval {
			// The loop missed at least one full tick. Drop the ticks we
			// cannot send on time and wait for the first future deadline.
			missed := int64(lag / s.interval)
			s.skipped += missed
			s.next = deadline.Add(time.Duration(missed) * s.interval)
			if !s.next.After(now) {
				s.next = s.next.Add(s.interval)
				s.skipped++
			}
			continue
		}

		s.recordLag(lag)
		s.next = deadline.Add(s.interval)
		return true
	}
}

func (s *sendScheduler) recordLag(lag time.Duration) {
	if lag < 0 {
		lag = 0
	}
	s.lags = append(s.lags, float64(lag)/float64(time.Millisecond))
}

// Close stops the legacy ticker. It is safe to call for smooth schedulers.
func (s *sendScheduler) Close() {
	if s.ticker != nil {
		s.ticker.Stop()
	}
}

// schedulerReport is the aggregate scheduling outcome for one process.
type schedulerReport struct {
	Expected int64
	Skipped  int64
	Lags     []float64
}

func collectSchedulerStats(schedulers []*sendScheduler) schedulerReport {
	var out schedulerReport
	for _, s := range schedulers {
		if s == nil {
			continue
		}
		out.Expected += s.expected
		out.Skipped += s.skipped
		out.Lags = append(out.Lags, s.lags...)
	}
	return out
}

// sendInterval converts the per-user message rate into a Go duration. The
// caller must validate that msgRate is positive.
func sendInterval(msgRate float64) time.Duration {
	interval := time.Duration(float64(time.Second) / msgRate)
	if interval <= 0 {
		interval = time.Millisecond
	}
	return interval
}
