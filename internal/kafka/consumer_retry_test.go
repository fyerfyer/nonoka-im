package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/segmentio/kafka-go"

	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/fyerfyer/nonoka-im/internal/transient"
)

type captureDLQWriter struct {
	mu   sync.Mutex
	msgs []kafka.Message
}

func (w *captureDLQWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.msgs = append(w.msgs, msgs...)
	return nil
}

func (w *captureDLQWriter) Close() error { return nil }

func (w *captureDLQWriter) messages() []kafka.Message {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]kafka.Message, len(w.msgs))
	copy(out, w.msgs)
	return out
}

func newRetryTestConsumer(handler MessageHandler, writer dlqMessageWriter, m *metrics.Metrics) *Consumer {
	return &Consumer{
		dlqWriter:           writer,
		metrics:             m,
		handler:             handler,
		log:                 log.NewHelper(log.DefaultLogger),
		stopCh:              make(chan struct{}),
		topic:               "im-messages",
		handlerTimeout:      time.Second,
		retryBackoff:        time.Millisecond,
		transientBackoff:    time.Millisecond,
		transientMaxRetries: unlimitedTransientRetries,
	}
}

func TestTransientRetriesAreUnlimitedByDefault(t *testing.T) {
	const failures = 21 // above the old default budget of 20

	m := metrics.NewMetrics()
	var calls int
	consumer := newRetryTestConsumer(func(context.Context, []byte, []byte, map[string]string) error {
		calls++
		if calls <= failures {
			return context.DeadlineExceeded
		}
		return nil
	}, &captureDLQWriter{}, m)

	msg := kafka.Message{Topic: "im-messages", Partition: 0, Offset: 7, Key: []byte("p2p_1_2"), Value: []byte("payload")}
	if !consumer.handleMessage(context.Background(), msg) {
		t.Fatal("handleMessage = false, want true after the dependency recovered")
	}
	if calls != failures+1 {
		t.Fatalf("handler calls = %d, want %d", calls, failures+1)
	}
	if got := len(consumer.dlqWriter.(*captureDLQWriter).messages()); got != 0 {
		t.Fatalf("DLQ messages = %d, want 0", got)
	}
	if got := testutil.ToFloat64(m.KafkaTransientRetry); got != failures {
		t.Fatalf("transient retry metric = %v, want %d", got, failures)
	}
}

func TestExplicitTransientBudgetMovesMessageToDLQWithClass(t *testing.T) {
	m := metrics.NewMetrics()
	var calls int
	consumer := newRetryTestConsumer(func(context.Context, []byte, []byte, map[string]string) error {
		calls++
		return context.DeadlineExceeded
	}, &captureDLQWriter{}, m)
	consumer.transientMaxRetries = 2

	msg := kafka.Message{Topic: "im-messages", Partition: 3, Offset: 42, Key: []byte("grp_1"), Value: []byte("payload")}
	if !consumer.handleMessage(context.Background(), msg) {
		t.Fatal("handleMessage = false, want true after DLQ write")
	}
	if calls != 3 {
		t.Fatalf("handler calls = %d, want 3", calls)
	}
	msgs := consumer.dlqWriter.(*captureDLQWriter).messages()
	if len(msgs) != 1 {
		t.Fatalf("DLQ messages = %d, want 1", len(msgs))
	}
	headers := headersToMap(msgs[0].Headers)
	if headers[DLQClassHeader] != DLQClassTransient {
		t.Fatalf("dlq class = %q, want %q", headers[DLQClassHeader], DLQClassTransient)
	}
	if headers[DLQSourceTopicHeader] != "im-messages" ||
		headers[DLQSourcePartitionHeader] != "3" ||
		headers[DLQSourceOffsetHeader] != "42" {
		t.Fatalf("unexpected source headers: %+v", headers)
	}
	if headers[RetryCountHeader] != "0" {
		t.Fatalf("retry count = %q, want 0", headers[RetryCountHeader])
	}
	if headers[DLQTimeHeader] == "" || headers[DLQReasonHeader] == "" {
		t.Fatalf("missing dlq time/reason headers: %+v", headers)
	}
	if got := testutil.ToFloat64(m.KafkaDLQTotal.WithLabelValues(DLQClassTransient)); got != 1 {
		t.Fatalf("transient DLQ metric = %v, want 1", got)
	}
}

func TestPoisonFailureIsClassifiedSeparately(t *testing.T) {
	m := metrics.NewMetrics()
	var calls int
	consumer := newRetryTestConsumer(func(context.Context, []byte, []byte, map[string]string) error {
		calls++
		return errors.New("invalid payload")
	}, &captureDLQWriter{}, m)
	consumer.maxRetries = 1

	msg := kafka.Message{Topic: "im-messages", Partition: 1, Offset: 9, Key: []byte("grp_2"), Value: []byte("bad")}
	if !consumer.handleMessage(context.Background(), msg) {
		t.Fatal("handleMessage = false, want true after DLQ write")
	}
	if calls != 2 {
		t.Fatalf("handler calls = %d, want 2", calls)
	}
	msgs := consumer.dlqWriter.(*captureDLQWriter).messages()
	if len(msgs) != 1 {
		t.Fatalf("DLQ messages = %d, want 1", len(msgs))
	}
	if got := headersToMap(msgs[0].Headers)[DLQClassHeader]; got != DLQClassPoison {
		t.Fatalf("dlq class = %q, want %q", got, DLQClassPoison)
	}
	if got := testutil.ToFloat64(m.KafkaDLQTotal.WithLabelValues(DLQClassPoison)); got != 1 {
		t.Fatalf("poison DLQ metric = %v, want 1", got)
	}
}

func TestTransientFailureDoesNotConsumePoisonBudget(t *testing.T) {
	var calls int
	consumer := newRetryTestConsumer(func(context.Context, []byte, []byte, map[string]string) error {
		calls++
		if calls <= 2 {
			// A replica-set stepdown is marked transient by the storage adapter
			// and must be retried as infrastructure, not treated as evidence
			// that the payload itself is poison.
			return fmt.Errorf("mongo stepdown: %w", transient.ErrTransient)
		}
		return errors.New("invalid payload")
	}, &captureDLQWriter{}, nil)
	// No retries for poison: if the transient failures had consumed the poison
	// budget the message would already be in the DLQ, and the final poison
	// failure would be recorded as transient.
	consumer.maxRetries = 0

	msg := kafka.Message{Topic: "im-messages", Partition: 2, Offset: 11, Key: []byte("grp_3"), Value: []byte("bad")}
	if !consumer.handleMessage(context.Background(), msg) {
		t.Fatal("handleMessage = false, want true after DLQ write")
	}
	if calls != 3 {
		t.Fatalf("handler calls = %d, want 3", calls)
	}
	msgs := consumer.dlqWriter.(*captureDLQWriter).messages()
	if len(msgs) != 1 {
		t.Fatalf("DLQ messages = %d, want 1", len(msgs))
	}
	headers := headersToMap(msgs[0].Headers)
	if headers[DLQClassHeader] != DLQClassPoison {
		t.Fatalf("dlq class = %q, want %q", headers[DLQClassHeader], DLQClassPoison)
	}
	if headers[RetryCountHeader] != "0" {
		t.Fatalf("retry count = %q, want 0 (poison budget untouched)", headers[RetryCountHeader])
	}
}

func TestHandleMessageDoesNotCommitAfterShutdown(t *testing.T) {
	started := make(chan struct{})
	consumer := newRetryTestConsumer(func(ctx context.Context, _, _ []byte, _ map[string]string) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}, &captureDLQWriter{}, nil)
	consumer.maxRetries = 3

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan bool, 1)
	go func() {
		result <- consumer.handleMessage(ctx, kafka.Message{Topic: "im-messages", Key: []byte("grp"), Value: []byte("v")})
	}()
	<-started
	cancel()

	select {
	case ok := <-result:
		if ok {
			t.Fatal("handleMessage = true after shutdown, want false (no commit)")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handleMessage did not return after context cancellation")
	}
	if got := len(consumer.dlqWriter.(*captureDLQWriter).messages()); got != 0 {
		t.Fatalf("DLQ messages = %d, want 0 during shutdown", got)
	}
}

func TestStopCancelsHandlerContext(t *testing.T) {
	started := make(chan struct{})
	consumer := &Consumer{
		handler: func(ctx context.Context, _, _ []byte, _ map[string]string) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		},
		log:                 log.NewHelper(log.DefaultLogger),
		stopCh:              make(chan struct{}),
		handlerTimeout:      time.Minute, // cancellation, not timeout, must win
		retryBackoff:        time.Millisecond,
		transientBackoff:    time.Millisecond,
		transientMaxRetries: unlimitedTransientRetries,
	}
	handlerCtx, cancel := context.WithCancel(context.Background())
	consumer.handlerCancel = cancel

	result := make(chan bool, 1)
	go func() {
		result <- consumer.handleMessage(handlerCtx, kafka.Message{Topic: "im-messages", Key: []byte("grp"), Value: []byte("v")})
	}()
	<-started
	if err := consumer.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	select {
	case ok := <-result:
		if ok {
			t.Fatal("handleMessage = true after Stop, want false (no commit)")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not cancel the handler context promptly")
	}
}

func headersToMap(headers []kafka.Header) map[string]string {
	out := make(map[string]string, len(headers))
	for _, h := range headers {
		out[h.Key] = string(h.Value)
	}
	return out
}
