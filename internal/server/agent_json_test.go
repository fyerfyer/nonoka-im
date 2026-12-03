package server

import (
	"encoding/json"
	"testing"

	agentv1 "github.com/fyerfyer/nonoka-im/api/agent/v1"
)

func TestConvertNumericStringsKeepsAgentIDsAsNumbers(t *testing.T) {
	raw := map[string]any{
		"id":            "123",
		"agentId":       "7",
		"topicSeq":      "9",
		"eventId":       "123",
		"clientMsgId":   "456",
		"msgId":         "2128479206961582081",
		"replyMsgId":    "2128479206961582082",
		"triggerMsgId":  "2128479206961582083",
		"steps":         []any{map[string]any{"id": "55", "seq": "3"}},
		"nestedUnknown": map[string]any{"id": "88", "name": "x"},
		"draft":         nil,
		"before":        map[string]any{"id": "007"},
	}
	converted := convertNumericStrings(raw).(map[string]any)

	if _, ok := converted["id"].(json.Number); !ok {
		t.Fatalf("id was not converted: %#v", converted["id"])
	}
	if converted["eventId"] != "123" || converted["clientMsgId"] != "456" {
		t.Fatalf("string fields were converted: %#v", converted)
	}
	if converted["msgId"] != "2128479206961582081" ||
		converted["replyMsgId"] != "2128479206961582082" ||
		converted["triggerMsgId"] != "2128479206961582083" {
		t.Fatalf("snowflake message ids must stay strings: %#v", converted)
	}
	step := converted["steps"].([]any)[0].(map[string]any)
	if _, ok := step["id"].(json.Number); !ok {
		t.Fatalf("nested id was not converted: %#v", step)
	}
	if _, ok := converted["draft"]; ok {
		t.Fatalf("null message field was not removed: %#v", converted)
	}
	before := converted["before"].(map[string]any)
	if before["id"] != "007" {
		t.Fatalf("opaque audit snapshot was rewritten: %#v", before)
	}

	// The encoder must accept a real proto message and emit a numeric id.
	data, err := json.Marshal(agentv1.AgentRun{Id: 42, AgentId: 7, Status: "completed"})
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["id"] != float64(42) {
		t.Fatalf("unexpected standard JSON id: %#v", decoded["id"])
	}
}
