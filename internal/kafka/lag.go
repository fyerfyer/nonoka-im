package kafka

import (
	"context"
	"fmt"
	"net"
	"sort"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

// groupLagTimeout bounds every broker round-trip used to compute lag. The
// progress reporter runs on a 10s cadence, so a slow broker must not leave
// lookups overlapping; a failed lookup is retried on the next tick.
const groupLagTimeout = 5 * time.Second

// PartitionLag is the committed consumer-group lag for one partition.
type PartitionLag struct {
	Partition       int
	Lag             int64
	CommittedOffset int64
	FirstOffset     int64
	LastOffset      int64
}

// GroupLag is the broker-side lag of one consumer group.
type GroupLag struct {
	Total      int64
	Partitions []PartitionLag
}

// GroupLag computes committed consumer-group lag from Kafka metadata,
// offset fetches and partition log-end offsets. It never uses Reader.Stats():
// kafka-go resets reader statistics and its Lag field is not an offset
// accounting source.
//
// Lag is log-end offset (next offset to be produced) minus the group's
// committed offset. A group without a committed offset is measured from the
// partition's first offset, and every partition lag is clamped at zero.
func (c *Consumer) GroupLag(ctx context.Context) (GroupLag, error) {
	if c == nil || len(c.brokers) == 0 || c.topic == "" || c.groupID == "" {
		return GroupLag{}, fmt.Errorf("kafka group lag: brokers, topic and group id are required")
	}

	ctx, cancel := context.WithTimeout(ctx, groupLagTimeout)
	defer cancel()

	client := &kafka.Client{Addr: kafka.TCP(c.brokers...), Timeout: groupLagTimeout}
	meta, err := client.Metadata(ctx, &kafka.MetadataRequest{
		Topics: []string{c.topic},
	})
	if err != nil {
		return GroupLag{}, fmt.Errorf("read topic metadata: %w", err)
	}

	topicMeta, ok := findTopicMetadata(meta.Topics, c.topic)
	if !ok {
		return GroupLag{}, fmt.Errorf("topic %s not found in metadata", c.topic)
	}
	if topicMeta.Error != nil {
		return GroupLag{}, fmt.Errorf("topic %s metadata: %w", c.topic, topicMeta.Error)
	}
	if len(topicMeta.Partitions) == 0 {
		return GroupLag{}, fmt.Errorf("topic %s metadata returned zero partitions", c.topic)
	}

	partitions := make([]int, 0, len(topicMeta.Partitions))
	leaders := make(map[int]string, len(topicMeta.Partitions))
	for _, partition := range topicMeta.Partitions {
		if partition.Error != nil {
			return GroupLag{}, fmt.Errorf("partition %d metadata: %w", partition.ID, partition.Error)
		}
		partitions = append(partitions, partition.ID)
		host := partition.Leader.Host
		port := partition.Leader.Port
		if host == "" || port == 0 {
			leaders[partition.ID] = c.brokers[0]
			continue
		}
		leaders[partition.ID] = net.JoinHostPort(host, strconv.Itoa(port))
	}
	sort.Ints(partitions)

	coordinator, err := client.FindCoordinator(ctx, &kafka.FindCoordinatorRequest{
		Key:     c.groupID,
		KeyType: kafka.CoordinatorKeyTypeConsumer,
	})
	if err != nil {
		return GroupLag{}, fmt.Errorf("find group coordinator: %w", err)
	}
	if coordinator.Error != nil {
		return GroupLag{}, fmt.Errorf("find group coordinator: %w", coordinator.Error)
	}
	if coordinator.Coordinator == nil || coordinator.Coordinator.Host == "" || coordinator.Coordinator.Port == 0 {
		return GroupLag{}, fmt.Errorf("find group coordinator: empty coordinator address")
	}
	coordinatorAddr := kafka.TCP(net.JoinHostPort(coordinator.Coordinator.Host, strconv.Itoa(coordinator.Coordinator.Port)))

	offsets, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		Addr:    coordinatorAddr,
		GroupID: c.groupID,
		Topics:  map[string][]int{c.topic: partitions},
	})
	if err != nil {
		return GroupLag{}, fmt.Errorf("fetch committed offsets: %w", err)
	}
	if offsets.Error != nil {
		return GroupLag{}, fmt.Errorf("fetch committed offsets: %w", offsets.Error)
	}
	committed := make(map[int]int64, len(partitions))
	for _, partition := range offsets.Topics[c.topic] {
		if partition.Error != nil {
			return GroupLag{}, fmt.Errorf("committed offset for partition %d: %w", partition.Partition, partition.Error)
		}
		committed[partition.Partition] = partition.CommittedOffset
	}

	// ListOffsets must be sent to each partition leader. Kafka accepts only one
	// offset request per partition in a call, so fetch first and last offsets in
	// separate calls; each response then has exactly one entry per partition.
	firstOffsets := make(map[int]int64, len(partitions))
	lastOffsets := make(map[int]int64, len(partitions))
	fetches := []struct {
		request func(int) kafka.OffsetRequest
		target  map[int]int64
		value   func(kafka.PartitionOffsets) int64
	}{
		{request: kafka.FirstOffsetOf, target: firstOffsets, value: func(p kafka.PartitionOffsets) int64 { return p.FirstOffset }},
		{request: kafka.LastOffsetOf, target: lastOffsets, value: func(p kafka.PartitionOffsets) int64 { return p.LastOffset }},
	}
	for _, fetch := range fetches {
		leaderRequests := make(map[string][]kafka.OffsetRequest, len(leaders))
		for _, partition := range partitions {
			addr := leaders[partition]
			leaderRequests[addr] = append(leaderRequests[addr], fetch.request(partition))
		}
		for addr, requests := range leaderRequests {
			resp, err := client.ListOffsets(ctx, &kafka.ListOffsetsRequest{
				Addr:   kafka.TCP(addr),
				Topics: map[string][]kafka.OffsetRequest{c.topic: requests},
			})
			if err != nil {
				return GroupLag{}, fmt.Errorf("list offsets from %s: %w", addr, err)
			}
			for _, partition := range resp.Topics[c.topic] {
				if partition.Error != nil {
					return GroupLag{}, fmt.Errorf("list offsets for partition %d: %w", partition.Partition, partition.Error)
				}
				fetch.target[partition.Partition] = fetch.value(partition)
			}
		}
	}

	result := GroupLag{Partitions: make([]PartitionLag, 0, len(partitions))}
	for _, partition := range partitions {
		first, ok := firstOffsets[partition]
		if !ok {
			return result, fmt.Errorf("missing first offset for partition %d", partition)
		}
		last, ok := lastOffsets[partition]
		if !ok {
			return result, fmt.Errorf("missing last offset for partition %d", partition)
		}
		lag := computePartitionLag(committed[partition], first, last)
		result.Partitions = append(result.Partitions, PartitionLag{
			Partition:       partition,
			Lag:             lag,
			CommittedOffset: committed[partition],
			FirstOffset:     first,
			LastOffset:      last,
		})
		result.Total += lag
	}
	return result, nil
}

func findTopicMetadata(topics []kafka.Topic, name string) (kafka.Topic, bool) {
	for _, topic := range topics {
		if topic.Name == name {
			return topic, true
		}
	}
	return kafka.Topic{}, false
}

// computePartitionLag returns log-end minus committed offset. Kafka reports a
// missing commit as -1; a commit behind the first available offset (retention)
// is measured from the first offset. Lag is never negative.
func computePartitionLag(committed, first, last int64) int64 {
	if committed < 0 || committed < first {
		committed = first
	}
	if last < committed {
		return 0
	}
	return last - committed
}
