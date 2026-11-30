package main

import (
	"context"
	"testing"
	"time"
)

func TestSmoothSchedulerPhaseAndExpected(t *testing.T) {
	start := time.Unix(0, 0)
	interval := 10 * time.Second
	window := 15 * time.Second

	mid := newSendScheduler(start, window, interval, 5, 10, true)
	defer mid.Close()
	if got, want := mid.next.Sub(start), 5*time.Second; got != want {
		t.Fatalf("phase = %v, want %v", got, want)
	}
	if mid.expected != 1 {
		t.Fatalf("expected sends = %d, want 1", mid.expected)
	}

	first := newSendScheduler(start, window, interval, 0, 10, true)
	defer first.Close()
	if got := first.next.Sub(start); got != 0 {
		t.Fatalf("first phase = %v, want 0", got)
	}
	if first.expected != 2 {
		t.Fatalf("expected sends = %d, want 2", first.expected)
	}
}

func TestBurstSchedulerMatchesLegacyTickerTiming(t *testing.T) {
	start := time.Unix(0, 0)
	interval := 10 * time.Second
	s := newSendScheduler(start, 15*time.Second, interval, 7, 10, false)
	defer s.Close()
	if got, want := s.next.Sub(start), interval; got != want {
		t.Fatalf("first burst tick = %v, want %v", got, want)
	}
	if s.expected != 1 {
		t.Fatalf("expected sends = %d, want 1", s.expected)
	}
}

func TestSmoothSchedulerStopsAtWindowEnd(t *testing.T) {
	interval := 50 * time.Millisecond
	start := time.Now()
	s := newSendScheduler(start, 2*interval, interval, 0, 1, true)
	defer s.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 4*interval)
	defer cancel()
	sends := 0
	for s.Wait(ctx) {
		sends++
	}
	if sends != 2 {
		t.Fatalf("sends = %d, want 2 (tick at the window end must be dropped)", sends)
	}
}

func TestSmoothSchedulerSkipsMissedTicks(t *testing.T) {
	interval := 20 * time.Millisecond
	start := time.Now().Add(-3 * interval)
	s := newSendScheduler(start, time.Second, interval, 0, 1, true)
	defer s.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Millisecond)
	defer cancel()
	if s.Wait(ctx) {
		t.Fatal("Wait returned a send although the next deadline is in the future")
	}
	if s.skipped < 3 {
		t.Fatalf("skipped = %d, want >= 3", s.skipped)
	}
}
