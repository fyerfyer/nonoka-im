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
