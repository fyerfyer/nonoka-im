package worker

import (
	"context"
	"testing"
)

func TestWorkerNotReadyWhileStopping(t *testing.T) {
	w := &Worker{}
	w.stopping.Store(true)
	if w.Ready() {
		t.Fatal("worker reported ready while stopping")
	}
}

func TestWorkerStopSetsStopping(t *testing.T) {
	w := &Worker{}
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
