package integration

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/gateway"
	kafkax "github.com/fyerfyer/nonoka-im/internal/kafka"

	"github.com/segmentio/kafka-go"
)

// TestKafkaGroupLagFromBroker proves that GroupLag is broker-side committed
// lag rather than Reader.Stats(). It covers produced-but-uncommitted messages,
// a partially committed low watermark, and messages produced after the
// consumer stopped.
func TestKafkaGroupLagFromBroker(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode: requires kafka")
	}
	if err := waitForKafka(testKafkaBroker); err != nil {
		t.Fatalf("kafka not ready: %v", err)
	}

	suffix := time.Now().UnixNano()
	topic := fmt.Sprintf("kafka-lag-source-%d", suffix)
	if err := cleanupAndCreateTopic(testKafkaBroker, topic, 1); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	t.Cleanup(func() {
		conn, err := kafka.Dial("tcp", testKafkaBroker)
		if err != nil {
			return
		}
		_ = conn.DeleteTopics(topic)
		_ = conn.Close()
	})
	if err := waitForTopicReady(testKafkaBroker, topic); err != nil {
		t.Fatalf("topic not ready: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	producer := gateway.NewKafkaProducer(gateway.KafkaConfig{
		Brokers: []string{testKafkaBroker},
		Topic:   topic,
	}, testLogger)
	defer producer.Close()

	const produced = 6
	produce := func(from, count int) {
		t.Helper()
		produceCtx, produceCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer produceCancel()
		for i := 0; i < count; i++ {
			produceMessageWithRetry(produceCtx, t, producer, &v1.UpstreamMessage{
				SenderId:    1,
				Topic:       "p2p_1_2",
				MsgType:     int32(v1.MsgType_MSG_TYPE_TEXT),
				Content:     []byte(fmt.Sprintf("lag-%d", from+i)),
				ClientMsgId: fmt.Sprintf("lag-%d-%d", suffix, from+i),
				Timestamp:   time.Now().UnixMilli(),
			})
		}
	}
	produce(0, produced)

	groupID := fmt.Sprintf("kafka-lag-group-%d", suffix)
	var processed atomic.Int64
	release := make(chan struct{})
	consumer := kafkax.NewConsumer(kafkax.ConsumerConfig{
		Brokers:             []string{testKafkaBroker},
		Topic:               topic,
		GroupID:             groupID,
		StartOffset:         kafka.FirstOffset,
		WorkerCount:         1,
		HandlerTimeout:      30 * time.Second,
		RetryBackoff:        20 * time.Millisecond,
		CommitBatchSize:     1,
		CommitFlushInterval: 20 * time.Millisecond,
	}, func(handlerCtx context.Context, _ []byte, _ []byte, _ map[string]string) error {
		n := processed.Add(1)
		if n > 3 {
			select {
			case <-release:
			case <-handlerCtx.Done():
				return handlerCtx.Err()
			}
		}
		return nil
	}, testLogger)

	assertLag := func(want int64, message string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		var last kafkax.GroupLag
		var lastErr error
		for time.Now().Before(deadline) {
			lookupCtx, lookupCancel := context.WithTimeout(context.Background(), 5*time.Second)
			last, lastErr = consumer.GroupLag(lookupCtx)
			lookupCancel()
			if lastErr == nil && last.Total == want {
				// The integration topic may have more partitions than the
				// requested one depending on broker metadata timing. The
				// invariant is the committed group total, and the per-partition
				// sum must agree with it.
				var partitionTotal int64
				for _, partition := range last.Partitions {
					partitionTotal += partition.Lag
				}
				if partitionTotal != want {
					t.Fatalf("%s: partitions=%+v sum=%d, want total %d", message, last.Partitions, partitionTotal, want)
				}
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("%s: lag = %+v err=%v, want total %d", message, last, lastErr, want)
	}

	// Produced but never committed: the group has no committed offset, so lag
	// must be measured from the partition's first offset.
	assertLag(produced, "produced but uncommitted")

	go func() { _ = consumer.Start(ctx) }()

	// Only the first three messages complete; the fourth blocks. The commit
	// low watermark is therefore three, and the remaining three stay lag.
	deadline := time.Now().Add(15 * time.Second)
	for processed.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := processed.Load(); got < 3 {
		t.Fatalf("processed = %d, want at least 3 before checking the low watermark", got)
	}
	assertLag(produced-3, "partially committed low watermark")

	close(release)
	deadline = time.Now().Add(15 * time.Second)
	for processed.Load() < produced && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := processed.Load(); got != produced {
		t.Fatalf("processed = %d, want %d", got, produced)
	}
	assertLag(0, "fully committed")

	cancel()
	if err := consumer.Stop(); err != nil {
		t.Fatalf("stop consumer: %v", err)
	}

	// Messages produced while the consumer is stopped increase broker lag by
	// exactly the produced count.
	const afterStop = 2
	produce(produced, afterStop)
	assertLag(afterStop, "produced after consumer stopped")
}
