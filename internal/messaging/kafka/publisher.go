// Package kafka adapts the shared Kafka publisher to the messaging event
// contract.
package kafka

import (
	"context"

	"github.com/fyerfyer/nonoka-im/internal/kafka"
	"github.com/fyerfyer/nonoka-im/internal/messaging"

	segmentio "github.com/segmentio/kafka-go"
)

const Topic = "agent-events"

// eventWriter is the subset of the shared Kafka publisher used here. It is an
// interface so the ordering key can be tested without a broker.
type eventWriter interface {
	Publish(ctx context.Context, key, value []byte, headers ...segmentio.Header) error
	Close() error
}

type Publisher struct {
	publisher eventWriter
}

func NewPublisher(brokers []string, topic string) *Publisher {
	if topic == "" {
		topic = Topic
	}
	return &Publisher{publisher: kafka.NewPublisher(brokers, topic)}
}

func (p *Publisher) Publish(ctx context.Context, e messaging.MessageEvent) error {
	b, err := e.Marshal()
	if err != nil {
		return err
	}
	headers := []segmentio.Header{{Key: "content-type", Value: []byte("application/json")}}
	if traceparent := kafka.TraceParent(ctx); traceparent != "" {
		headers = append(headers, segmentio.Header{Key: kafka.TraceParentHeader, Value: []byte(traceparent)})
	}
	// Key by topic so every trigger for one conversation lands on the same
	// partition and stays ordered. Keying by event ID would spread a hot topic
	// across partitions, trading ordering for throughput; the tradeoff is that
	// one very active topic pins a partition consumer. Correct per-conversation
	// order (and the claim fence in agent_runs) is the safety property we keep.
	return p.publisher.Publish(ctx, eventKey(e), b, headers...)
}

func eventKey(e messaging.MessageEvent) []byte {
	if e.Topic != "" {
		return []byte(e.Topic)
	}
	return []byte(e.EventID)
}

func (p *Publisher) Close() error { return p.publisher.Close() }

var _ messaging.EventPublisher = (*Publisher)(nil)
