package sdk

import (
	"encoding/json"
	"testing"
)

func TestAgentRunDecodesRunClass(t *testing.T) {
	var run AgentRun
	if err := json.Unmarshal([]byte(`{"id":1,"runClass":"batch","status":"completed"}`), &run); err != nil {
		t.Fatalf("decode run: %v", err)
	}
	if run.RunClass != "batch" {
		t.Fatalf("run class = %q, want batch", run.RunClass)
	}
}
