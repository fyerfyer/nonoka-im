package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/segmentio/kafka-go"

	agentdomain "github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/transient"
)

func TestIsTransientHandlerError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "deadline", err: context.DeadlineExceeded, want: true},
		{name: "canceled", err: context.Canceled, want: true},
		{name: "net timeout", err: &net.DNSError{IsTimeout: true}, want: true},
		{name: "shared sentinel", err: fmt.Errorf("persist: %w", transient.ErrTransient), want: true},
		{name: "agent domain sentinel", err: fmt.Errorf("persist: %w", agentdomain.ErrTransient), want: true},
		{name: "poison", err: errors.New("invalid message payload"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isTransientHandlerError(tt.err); got != tt.want {
				t.Fatalf("isTransientHandlerError(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestHandleBatchFallsBackPerMessage(t *testing.T) {
	var batchCalls, messageCalls int
	c := &Consumer{
		handler: func(context.Context, []byte, []byte, map[string]string) error {
			messageCalls++
			return nil
		},
		batchHandler: func(context.Context, []kafka.Message) error {
			batchCalls++
			return errors.New("batch path failed")
		},
		handlerTimeout: time.Second,
		log:            log.NewHelper(log.DefaultLogger),
	}
	msgs := []kafka.Message{
		{Key: []byte("grp_1"), Value: []byte("a")},
		{Key: []byte("grp_1"), Value: []byte("b")},
	}
	if !c.handleBatch(context.Background(), msgs) {
		t.Fatal("handleBatch should return true after a successful per-message fallback")
	}
	if batchCalls != 1 || messageCalls != 2 {
		t.Fatalf("batchCalls=%d messageCalls=%d, want 1 and 2", batchCalls, messageCalls)
	}
}

func TestHandleBatchUsesBatchHandlerWhenItSucceeds(t *testing.T) {
	var batchCalls, messageCalls int
	c := &Consumer{
		handler: func(context.Context, []byte, []byte, map[string]string) error {
			messageCalls++
			return nil
		},
		batchHandler: func(context.Context, []kafka.Message) error {
			batchCalls++
			return nil
		},
		handlerTimeout: time.Second,
		log:            log.NewHelper(log.DefaultLogger),
	}
	msgs := []kafka.Message{
		{Key: []byte("grp_1"), Value: []byte("a")},
		{Key: []byte("grp_1"), Value: []byte("b")},
	}
	if !c.handleBatch(context.Background(), msgs) {
		t.Fatal("handleBatch failed")
	}
	if batchCalls != 1 || messageCalls != 0 {
		t.Fatalf("batchCalls=%d messageCalls=%d, want 1 and 0", batchCalls, messageCalls)
	}
}
