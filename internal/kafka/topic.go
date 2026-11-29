package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/segmentio/kafka-go"
)

// TopicSpec describes the broker-side topic shape the deployment expects.
type TopicSpec struct {
	Topic             string
	Partitions        int
	ReplicationFactor int
	Configs           map[string]string
}

// EnsureTopic creates the topic when it is missing and validates the partition
// and replication shape when it exists. It is safe to call from multiple
// workers; TopicAlreadyExists is treated as success.
func EnsureTopic(ctx context.Context, brokers []string, spec TopicSpec) error {
	return ensureTopic(ctx, brokers, spec, true)
}

// EnsureTopicBestEffort creates a missing topic but does not reject an
// existing topic whose shape differs. It is used for DLQs, which may
// legitimately be created with a different partition count.
func EnsureTopicBestEffort(ctx context.Context, brokers []string, spec TopicSpec) error {
	return ensureTopic(ctx, brokers, spec, false)
}

func ensureTopic(ctx context.Context, brokers []string, spec TopicSpec, validate bool) error {
	if len(brokers) == 0 || spec.Topic == "" {
		return fmt.Errorf("brokers and topic are required")
	}
	if spec.Partitions <= 0 {
		spec.Partitions = 1
	}
	if spec.ReplicationFactor <= 0 {
		spec.ReplicationFactor = 1
	}
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}
	addr := kafka.TCP(brokers[0])

	res, err := client.Metadata(ctx, &kafka.MetadataRequest{Addr: addr, Topics: []string{spec.Topic}})
	if err != nil {
		return fmt.Errorf("read topic metadata: %w", err)
	}
	for _, t := range res.Topics {
		if t.Name != spec.Topic {
			continue
		}
		if t.Error == nil {
			if !validate {
				return nil
			}
			if len(t.Partitions) == 0 {
				return fmt.Errorf("topic %s metadata returned zero partitions", spec.Topic)
			}
			replication := len(t.Partitions[0].Replicas)
			return validateTopicShape(spec, len(t.Partitions), replication)
		}
		if !errors.Is(t.Error, kafka.UnknownTopicOrPartition) {
			return fmt.Errorf("topic %s metadata: %w", spec.Topic, t.Error)
		}
	}

	entries := make([]kafka.ConfigEntry, 0, len(spec.Configs))
	for k, v := range spec.Configs {
		entries = append(entries, kafka.ConfigEntry{ConfigName: k, ConfigValue: v})
	}
	created, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{
		Addr: addr,
		Topics: []kafka.TopicConfig{{
			Topic:             spec.Topic,
			NumPartitions:     spec.Partitions,
			ReplicationFactor: spec.ReplicationFactor,
			ConfigEntries:     entries,
		}},
	})
	if err != nil {
		return fmt.Errorf("create topic %s: %w", spec.Topic, err)
	}
	if createErr := created.Errors[spec.Topic]; createErr != nil && !errors.Is(createErr, kafka.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", spec.Topic, createErr)
	}
	return nil
}

func validateTopicShape(spec TopicSpec, partitions, replication int) error {
	if partitions != spec.Partitions {
		return fmt.Errorf("topic %s has %d partitions, want %d", spec.Topic, partitions, spec.Partitions)
	}
	if spec.ReplicationFactor > 0 && replication > 0 && replication < spec.ReplicationFactor {
		return fmt.Errorf("topic %s has replication factor %d, want at least %d", spec.Topic, replication, spec.ReplicationFactor)
	}
	return nil
}

// TopicPartitionCount returns the broker-side partition count for a topic.
// It is a diagnostic used at startup so the configured `kafka.partitions` value
// cannot silently diverge from an auto-created topic with one partition.
func TopicPartitionCount(ctx context.Context, brokers []string, topic string) (int, error) {
	if len(brokers) == 0 || topic == "" {
		return 0, fmt.Errorf("brokers and topic are required")
	}
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}
	res, err := client.Metadata(ctx, &kafka.MetadataRequest{
		Addr:   kafka.TCP(brokers[0]),
		Topics: []string{topic},
	})
	if err != nil {
		return 0, fmt.Errorf("read topic metadata: %w", err)
	}
	for _, t := range res.Topics {
		if t.Name != topic {
			continue
		}
		if t.Error != nil {
			return 0, fmt.Errorf("topic %s: %w", topic, t.Error)
		}
		return len(t.Partitions), nil
	}
	return 0, fmt.Errorf("topic %s not found", topic)
}

// IsUnknownTopic reports whether err means the broker has not auto-created the
// topic yet. Startup validation should warn rather than fail in that case.
func IsUnknownTopic(err error) bool {
	return errors.Is(err, kafka.UnknownTopicOrPartition)
}
