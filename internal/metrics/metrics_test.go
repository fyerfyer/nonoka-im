package metrics

import "testing"

func TestAgentOutboxPublishAgeMetricRegistered(t *testing.T) {
	m := NewMetrics()
	m.ObserveAgentOutboxPublishAge(0.25)

	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, family := range families {
		if family.GetName() == "nonoka_agent_outbox_publish_age_seconds" {
			return
		}
	}
	t.Fatal("nonoka_agent_outbox_publish_age_seconds is not registered")
}

func TestObserveAgentOutboxPublishAgeNilMetrics(t *testing.T) {
	var m *Metrics
	m.ObserveAgentOutboxPublishAge(0.25)
}

func TestKafkaConsumerProgressNilSafe(t *testing.T) {
	var m *Metrics
	m.SetKafkaConsumerProgress(ConsumerProgress{Ready: true, CommitPending: 3})
	m.SetKafkaPartitionLag(0, 7)
	m.ResetKafkaPartitionLag()
	m.IncKafkaLagLookupError()
	m.IncKafkaFetchError()
	m.IncKafkaCommitFailure()
	m.IncKafkaDLQWriteFailure()
	m.SetKafkaLag(1)
}

func TestKafkaConsumerProgressMetricsRegistered(t *testing.T) {
	m := NewMetrics()
	m.SetKafkaConsumerProgress(ConsumerProgress{
		Ready:                    true,
		LastFetchAgeSeconds:      1,
		LastProcessedAgeSeconds:  2,
		LastCommitAgeSeconds:     3,
		LagLastSuccessAgeSeconds: 4,
		InflightMessages:         5,
		OldestInflightAgeSeconds: 6,
		CommitPending:            7,
	})
	m.SetKafkaPartitionLag(2, 42)
	m.IncKafkaLagLookupError()
	m.IncKafkaFetchError()
	m.IncKafkaCommitFailure()
	m.IncKafkaDLQWriteFailure()

	got := map[string]float64{}
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			if metric.GetGauge() != nil {
				got[family.GetName()] = metric.GetGauge().GetValue()
			}
			if metric.GetCounter() != nil {
				got[family.GetName()] = metric.GetCounter().GetValue()
			}
		}
	}
	want := map[string]float64{
		"nonoka_msgworker_consumer_ready":                     1,
		"nonoka_msgworker_last_fetch_age_seconds":             1,
		"nonoka_msgworker_last_processed_age_seconds":         2,
		"nonoka_msgworker_last_commit_age_seconds":            3,
		"nonoka_msgworker_kafka_lag_last_success_age_seconds": 4,
		"nonoka_msgworker_inflight_messages":                  5,
		"nonoka_msgworker_oldest_inflight_age_seconds":        6,
		"nonoka_msgworker_commit_pending":                     7,
		"nonoka_msgworker_kafka_partition_lag":                42,
		"nonoka_msgworker_kafka_lag_lookup_errors_total":      1,
		"nonoka_msgworker_kafka_fetch_errors_total":           1,
		"nonoka_msgworker_kafka_commit_failures_total":        1,
		"nonoka_msgworker_kafka_dlq_write_failures_total":     1,
	}
	for name, wantValue := range want {
		if gotValue, ok := got[name]; !ok || gotValue != wantValue {
			t.Fatalf("%s = %v (present=%v), want %v", name, gotValue, ok, wantValue)
		}
	}
}
