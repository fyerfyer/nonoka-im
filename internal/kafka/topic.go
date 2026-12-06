package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"time"

	"github.com/segmentio/kafka-go"
)

// TopicSpec describes the broker-side topic shape the deployment expects.
type TopicSpec struct {
	Topic             string
	Partitions        int
	ReplicationFactor int
	Configs           map[string]string
}

// topicEnsureMode selects what to do when the topic already exists.
type topicEnsureMode int

const (
	// ensureExact requires the existing topic to match TopicSpec exactly.
	ensureExact topicEnsureMode = iota
	// ensureBestEffort only creates a missing topic; an existing topic with a
	// different shape is accepted as-is.
	ensureBestEffort
	// ensureAtLeast grows an existing topic to TopicSpec.Partitions but never
	// shrinks it.
	ensureAtLeast
)

// EnsureTopic creates the topic when it is missing and validates the partition
// and replication shape when it exists. It is safe to call from multiple
// workers: if another worker creates the topic between the metadata check and
// CreateTopics, the existing topic is re-read and validated instead of being
// accepted blindly.
func EnsureTopic(ctx context.Context, brokers []string, spec TopicSpec) error {
	return ensureTopic(ctx, brokers, spec, ensureExact)
}

// EnsureTopicBestEffort creates a missing topic but does not reject an
// existing topic whose shape differs. It is used for DLQs, which may
// legitimately be created with a different partition count.
func EnsureTopicBestEffort(ctx context.Context, brokers []string, spec TopicSpec) error {
	return ensureTopic(ctx, brokers, spec, ensureBestEffort)
}

// EnsureTopicAtLeast creates the topic when it is missing and grows an
// existing topic to at least spec.Partitions using CreatePartitions. It never
// shrinks a topic and treats an already-larger topic as success.
//
// Replication factor changes require a partition reassignment, so this
// function never attempts one. An existing topic with a lower replication
// factor than requested is reported as an error after any partition growth
// has been applied; callers may log it as a deployment warning.
func EnsureTopicAtLeast(ctx context.Context, brokers []string, spec TopicSpec) error {
	return ensureTopic(ctx, brokers, spec, ensureAtLeast)
}

const (
	// A topic created by a concurrent replica can take a few metadata
	// propagation cycles before this broker sees it. Retry the lookup instead
	// of turning a normal multi-replica startup race into a fatal error.
	topicCreateRetryAttempts = 8
	topicCreateRetryBase     = 200 * time.Millisecond
	topicCreateRetryMax      = 2 * time.Second
)

func ensureTopic(ctx context.Context, brokers []string, spec TopicSpec, mode topicEnsureMode) error {
	if len(brokers) == 0 || spec.Topic == "" {
		return fmt.Errorf("brokers and topic are required")
	}
	spec = normalizeTopicSpec(spec)
	client, addr := newTopicClient(brokers)

	for attempt := 0; attempt < topicCreateRetryAttempts; attempt++ {
		meta, exists, err := lookupTopic(ctx, client, addr, spec.Topic)
		if err != nil {
			return err
		}
		if exists {
			return applyExistingTopic(ctx, client, addr, spec, meta, mode)
		}
		created, err := createTopic(ctx, client, addr, spec)
		if err != nil {
			return err
		}
		if created {
			return nil
		}
		// Another replica owns the create. Wait for its metadata to
		// propagate, then re-read so the mode-specific shape policy still
		// applies to the winner's topic.
		if attempt == topicCreateRetryAttempts-1 {
			break
		}
		delay := topicCreateRetryBase << min(attempt, 4)
		if delay > topicCreateRetryMax {
			delay = topicCreateRetryMax
		}
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fmt.Errorf("topic %s is still missing after concurrent create", spec.Topic)
}

// applyExistingTopic enforces the policy for a topic that already exists.
func applyExistingTopic(ctx context.Context, client *kafka.Client, addr net.Addr, spec TopicSpec, meta topicMetadata, mode topicEnsureMode) error {
	if mode == ensureBestEffort {
		return nil
	}
	if meta.Partitions <= 0 {
		return fmt.Errorf("topic %s metadata returned zero partitions", spec.Topic)
	}
	if mode == ensureExact {
		return validateTopicShape(spec, meta.Partitions, meta.ReplicationFactor)
	}
	if meta.Partitions < spec.Partitions {
		if err := growTopic(ctx, client, addr, spec.Topic, spec.Partitions); err != nil {
			// Another worker may have grown the topic concurrently, making
			// our CreatePartitions count invalid. Re-read before failing so
			// an already-large topic is still treated as success.
			current, exists, lookupErr := lookupTopic(ctx, client, addr, spec.Topic)
			if lookupErr != nil || !exists || current.Partitions < spec.Partitions {
				return err
			}
			meta = current
		} else {
			meta.Partitions = spec.Partitions
		}
	}
	return validateTopicAtLeast(spec, meta.Partitions, meta.ReplicationFactor)
}

// normalizeTopicSpec fills in the defaults used by all ensure paths.
func normalizeTopicSpec(spec TopicSpec) TopicSpec {
	if spec.Partitions <= 0 {
		spec.Partitions = 1
	}
	if spec.ReplicationFactor <= 0 {
		spec.ReplicationFactor = 1
	}
	return spec
}

func newTopicClient(brokers []string) (*kafka.Client, net.Addr) {
	return &kafka.Client{Addr: kafka.TCP(brokers...)}, kafka.TCP(brokers[0])
}

// topicMetadata is the broker-side shape of an existing topic.
type topicMetadata struct {
	Partitions        int
	ReplicationFactor int
}

// lookupTopic returns the topic shape and whether the topic exists. kafka-go
// represents a missing topic as a metadata entry with UnknownTopicOrPartition;
// a response with no matching entry is also treated as missing.
func lookupTopic(ctx context.Context, client *kafka.Client, addr net.Addr, topic string) (topicMetadata, bool, error) {
	res, err := client.Metadata(ctx, &kafka.MetadataRequest{Addr: addr, Topics: []string{topic}})
	if err != nil {
		return topicMetadata{}, false, fmt.Errorf("read topic metadata: %w", err)
	}
	for _, t := range res.Topics {
		if t.Name != topic {
			continue
		}
		if t.Error != nil {
			if errors.Is(t.Error, kafka.UnknownTopicOrPartition) {
				return topicMetadata{}, false, nil
			}
			return topicMetadata{}, false, fmt.Errorf("topic %s metadata: %w", topic, t.Error)
		}
		meta := topicMetadata{Partitions: len(t.Partitions)}
		if len(t.Partitions) > 0 {
			meta.ReplicationFactor = len(t.Partitions[0].Replicas)
		}
		return meta, true, nil
	}
	return topicMetadata{}, false, nil
}

// createTopic creates a missing topic. It returns false without an error when
// another worker won the creation race (TopicAlreadyExists), so the caller can
// re-read the topic and apply its shape policy.
func createTopic(ctx context.Context, client *kafka.Client, addr net.Addr, spec TopicSpec) (bool, error) {
	created, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{
		Addr: addr,
		Topics: []kafka.TopicConfig{{
			Topic:             spec.Topic,
			NumPartitions:     spec.Partitions,
			ReplicationFactor: spec.ReplicationFactor,
			ConfigEntries:     topicConfigEntries(spec.Configs),
		}},
	})
	if err != nil {
		return false, fmt.Errorf("create topic %s: %w", spec.Topic, err)
	}
	createErr := created.Errors[spec.Topic]
	if createErr == nil {
		return true, nil
	}
	if errors.Is(createErr, kafka.TopicAlreadyExists) {
		return false, nil
	}
	return false, fmt.Errorf("create topic %s: %w", spec.Topic, createErr)
}

// growTopic increases an existing topic's partition count. Kafka has no
// shrink operation, so callers must only invoke it with a larger count.
func growTopic(ctx context.Context, client *kafka.Client, addr net.Addr, topic string, partitions int) error {
	if partitions <= 0 {
		return fmt.Errorf("grow topic %s: invalid partition count %d", topic, partitions)
	}
	res, err := client.CreatePartitions(ctx, &kafka.CreatePartitionsRequest{
		Addr: addr,
		Topics: []kafka.TopicPartitionsConfig{{
			Name:  topic,
			Count: int32(partitions),
		}},
	})
	if err != nil {
		return fmt.Errorf("grow topic %s to %d partitions: %w", topic, partitions, err)
	}
	if growErr := res.Errors[topic]; growErr != nil {
		return fmt.Errorf("grow topic %s to %d partitions: %w", topic, partitions, growErr)
	}
	return nil
}

func topicConfigEntries(configs map[string]string) []kafka.ConfigEntry {
	if len(configs) == 0 {
		return nil
	}
	keys := make([]string, 0, len(configs))
	for k := range configs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	entries := make([]kafka.ConfigEntry, 0, len(keys))
	for _, k := range keys {
		entries = append(entries, kafka.ConfigEntry{ConfigName: k, ConfigValue: configs[k]})
	}
	return entries
}

func validateTopicShape(spec TopicSpec, partitions, replication int) error {
	if partitions != spec.Partitions {
		return fmt.Errorf("topic %s has %d partitions, want %d", spec.Topic, partitions, spec.Partitions)
	}
	return validateReplicationFactor(spec, replication)
}

func validateTopicAtLeast(spec TopicSpec, partitions, replication int) error {
	if partitions < spec.Partitions {
		return fmt.Errorf("topic %s has %d partitions, want at least %d", spec.Topic, partitions, spec.Partitions)
	}
	return validateReplicationFactor(spec, replication)
}

func validateReplicationFactor(spec TopicSpec, replication int) error {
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
	client, addr := newTopicClient(brokers)
	meta, exists, err := lookupTopic(ctx, client, addr, topic)
	if err != nil {
		return 0, err
	}
	if !exists {
		return 0, fmt.Errorf("topic %s not found", topic)
	}
	if meta.Partitions <= 0 {
		return 0, fmt.Errorf("topic %s metadata returned zero partitions", topic)
	}
	return meta.Partitions, nil
}

// IsUnknownTopic reports whether err means the broker has not auto-created the
// topic yet. Startup validation should warn rather than fail in that case.
func IsUnknownTopic(err error) bool {
	return errors.Is(err, kafka.UnknownTopicOrPartition)
}
