package metrics

import "testing"

func TestProviderCapacityMetricsNilSafe(t *testing.T) {
	var m *Metrics
	m.IncProviderInflight("p", "m")
	m.DecProviderInflight("p", "m")
	m.ObserveProviderAcquireWait("p", "m", 0.1)
	m.SetProviderCircuitOpen("p", "m", true)
	m.SetProviderCircuitOpen("p", "m", false)
}

func TestProviderCapacityMetricsRegistered(t *testing.T) {
	m := New()
	m.IncProviderInflight("p", "m")
	m.ObserveProviderAcquireWait("p", "m", 0.1)
	m.SetProviderCircuitOpen("p", "m", true)
	m.ObserveDispatchEventAge("interactive", 0.25)

	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	names := make(map[string]bool, len(families))
	for _, family := range families {
		names[family.GetName()] = true
	}
	for _, want := range []string{
		"nonoka_agent_provider_inflight",
		"nonoka_agent_provider_acquire_wait_seconds",
		"nonoka_agent_provider_circuit_open",
		"nonoka_agent_worker_dispatch_event_age_seconds",
	} {
		if !names[want] {
			t.Fatalf("metric %q not registered; got %v", want, names)
		}
	}
}

func TestDispatchEventAgeNilSafe(t *testing.T) {
	var m *Metrics
	m.ObserveDispatchEventAge("interactive", 0.25)
}
