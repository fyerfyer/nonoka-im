package kafka

import (
	"context"
	"testing"
)

func TestNormalizeTopicSpec(t *testing.T) {
	spec := normalizeTopicSpec(TopicSpec{Topic: "im-messages"})
	if spec.Partitions != 1 || spec.ReplicationFactor != 1 {
		t.Fatalf("defaults = %d/%d, want 1/1", spec.Partitions, spec.ReplicationFactor)
	}

	spec = normalizeTopicSpec(TopicSpec{Topic: "agent-events", Partitions: 64, ReplicationFactor: 3})
	if spec.Partitions != 64 || spec.ReplicationFactor != 3 {
		t.Fatalf("explicit shape = %d/%d, want 64/3", spec.Partitions, spec.ReplicationFactor)
	}
}

func TestValidateTopicShape(t *testing.T) {
	spec := TopicSpec{Topic: "im-messages", Partitions: 12, ReplicationFactor: 3}
	tests := []struct {
		name        string
		partitions  int
		replication int
		wantErr     bool
	}{
		{name: "exact", partitions: 12, replication: 3},
		{name: "more partitions", partitions: 24, replication: 3, wantErr: true},
		{name: "fewer partitions", partitions: 6, replication: 3, wantErr: true},
		{name: "higher replication", partitions: 12, replication: 5},
		{name: "lower replication", partitions: 12, replication: 2, wantErr: true},
		{name: "unknown replication", partitions: 12, replication: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateTopicShape(spec, tc.partitions, tc.replication)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateTopicShape() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestValidateTopicAtLeast(t *testing.T) {
	spec := TopicSpec{Topic: "agent-events", Partitions: 64, ReplicationFactor: 3}
	if err := validateTopicAtLeast(spec, 64, 3); err != nil {
		t.Fatalf("exact shape rejected: %v", err)
	}
	if err := validateTopicAtLeast(spec, 128, 3); err != nil {
		t.Fatalf("larger topic rejected: %v", err)
	}
	if err := validateTopicAtLeast(spec, 32, 3); err == nil {
		t.Fatal("smaller topic accepted")
	}
	if err := validateTopicAtLeast(spec, 128, 2); err == nil {
		t.Fatal("under-replicated topic accepted")
	}
}

func TestEnsureTopicRejectsInvalidArguments(t *testing.T) {
	ctx := context.Background()
	if err := EnsureTopic(ctx, nil, TopicSpec{Topic: "im-messages"}); err == nil {
		t.Fatal("EnsureTopic accepted empty brokers")
	}
	if err := EnsureTopic(ctx, []string{"127.0.0.1:1"}, TopicSpec{}); err == nil {
		t.Fatal("EnsureTopic accepted empty topic")
	}
	if err := EnsureTopicBestEffort(ctx, nil, TopicSpec{Topic: "im-messages"}); err == nil {
		t.Fatal("EnsureTopicBestEffort accepted empty brokers")
	}
	if err := EnsureTopicAtLeast(ctx, nil, TopicSpec{Topic: "agent-events"}); err == nil {
		t.Fatal("EnsureTopicAtLeast accepted empty brokers")
	}
	if err := EnsureTopicAtLeast(ctx, []string{"127.0.0.1:1"}, TopicSpec{}); err == nil {
		t.Fatal("EnsureTopicAtLeast accepted empty topic")
	}
	if _, err := TopicPartitionCount(ctx, nil, "im-messages"); err == nil {
		t.Fatal("TopicPartitionCount accepted empty brokers")
	}
}

func TestTopicConfigEntriesAreSorted(t *testing.T) {
	entries := topicConfigEntries(map[string]string{
		"min.insync.replicas": "2",
		"cleanup.policy":      "delete",
	})
	if len(entries) != 2 {
		t.Fatalf("entries = %d, want 2", len(entries))
	}
	if entries[0].ConfigName != "cleanup.policy" || entries[1].ConfigName != "min.insync.replicas" {
		t.Fatalf("entries not sorted: %+v", entries)
	}
	if entries := topicConfigEntries(nil); entries != nil {
		t.Fatalf("empty configs = %+v, want nil", entries)
	}
}

func TestGrowTopicRejectsInvalidPartitionCount(t *testing.T) {
	if err := growTopic(context.Background(), nil, nil, "im-messages", 0); err == nil {
		t.Fatal("growTopic accepted zero partitions")
	}
}
