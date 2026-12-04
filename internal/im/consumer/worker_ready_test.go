package consumer

import (
	"context"
	"io"
	"testing"

	"github.com/go-kratos/kratos/v2/log"
)

func TestWorkerNotReadyWhileStopping(t *testing.T) {
	w := NewWorker(nil, nil, nil, nil, log.NewStdLogger(io.Discard))
	w.started.Store(true)

	w.stopping.Store(true)
	if w.Ready() {
		t.Fatal("worker reported ready while stopping")
	}
}

func TestWorkerStopSetsStoppingAndClearsReadiness(t *testing.T) {
	w := NewWorker(nil, nil, nil, nil, log.NewStdLogger(io.Discard))
	w.started.Store(true)
	if err := w.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if !w.stopping.Load() {
		t.Fatal("Stop did not set stopping")
	}
	if w.Ready() {
		t.Fatal("worker reported ready after Stop")
	}
}
