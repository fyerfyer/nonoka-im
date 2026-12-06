package kafka

import "testing"

func TestComputePartitionLag(t *testing.T) {
	tests := []struct {
		name      string
		committed int64
		first     int64
		last      int64
		want      int64
	}{
		{name: "committed offset", committed: 3, first: 0, last: 10, want: 7},
		{name: "no committed offset uses first", committed: -1, first: 4, last: 10, want: 6},
		{name: "commit behind retention uses first", committed: 1, first: 4, last: 10, want: 6},
		{name: "caught up", committed: 10, first: 0, last: 10, want: 0},
		{name: "clamped at zero", committed: 12, first: 0, last: 10, want: 0},
		{name: "empty partition", committed: 0, first: 0, last: 0, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := computePartitionLag(tt.committed, tt.first, tt.last); got != tt.want {
				t.Fatalf("computePartitionLag(%d, %d, %d) = %d, want %d",
					tt.committed, tt.first, tt.last, got, tt.want)
			}
		})
	}
}

func TestGroupLagRequiresGroupID(t *testing.T) {
	consumer := &Consumer{brokers: []string{"127.0.0.1:9092"}, topic: "im-messages"}
	if _, err := consumer.GroupLag(t.Context()); err == nil {
		t.Fatal("GroupLag succeeded without a consumer group")
	}
}
