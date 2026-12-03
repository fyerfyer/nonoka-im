package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/messaging"
	kafkamessaging "github.com/fyerfyer/nonoka-im/internal/messaging/kafka"
)

// TestAgentEventsKeyedByTopicKeepConversationOrder publishes interleaved
// triggers for two conversations and verifies that each conversation's events
// arrive in publish order. Keying by event ID (the old behavior) could split a
// hot topic across partitions and reorder same-conversation triggers.
func TestAgentEventsKeyedByTopicKeepConversationOrder(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode: requires kafka")
	}
	if err := waitForKafka(testKafkaBroker); err != nil {
		t.Fatalf("kafka not ready: %v", err)
	}
	topic := fmt.Sprintf("agent-events-order-%d", time.Now().UnixNano())
	if err := cleanupAndCreateTopic(testKafkaBroker, topic, 4); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if err := waitForTopicReady(testKafkaBroker, topic); err != nil {
		t.Fatalf("topic not ready: %v", err)
	}

	pub := kafkamessaging.NewPublisher([]string{testKafkaBroker}, topic)
	defer pub.Close()
	ctx := context.Background()
	conversations := []string{"p2p_1_2", "grp_ordering"}
	const perConversation = 10
	for i := 0; i < perConversation; i++ {
		for _, conversation := range conversations {
			ev := messaging.MessageEvent{
				SchemaVersion: messaging.SchemaVersion,
				EventID:       fmt.Sprintf("%s-evt-%02d", conversation, i),
				MsgID:         int64(i + 1),
				TopicSeq:      uint64(i + 1),
				Topic:         conversation,
				SenderID:      1,
				Timestamp:     time.Now().Unix(),
				MsgType:       messaging.MessageTypeText,
				Content:       fmt.Sprintf("message %d", i),
			}
			if err := pub.Publish(ctx, ev); err != nil {
				t.Fatalf("publish %s: %v", ev.EventID, err)
			}
		}
	}

	reader := createKafkaReader(testKafkaBroker, topic, "agent-order-test")
	defer reader.Close()
	next := map[string]int{}
	for i := 0; i < perConversation*len(conversations); i++ {
		msg := consumeKafkaMessage(t, reader, 10*time.Second)
		if got := string(msg.Key); got == "" {
			t.Fatal("agent event must carry a non-empty ordering key")
		}
		var ev messaging.MessageEvent
		if err := json.Unmarshal(msg.Value, &ev); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}
		want := fmt.Sprintf("%s-evt-%02d", ev.Topic, next[ev.Topic])
		if ev.EventID != want {
			t.Fatalf("conversation %s out of order: got %s, want %s", ev.Topic, ev.EventID, want)
		}
		next[ev.Topic]++
	}
	for conversation, count := range next {
		if count != perConversation {
			t.Fatalf("conversation %s consumed %d events, want %d", conversation, count, perConversation)
		}
	}
}
