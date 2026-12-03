package sdk

import (
	"encoding/json"
	"testing"
	"time"
)

const largeID = "9007199254740993" // > 2^53, precision would be lost as float64

func TestAgentRunDecodesStringIDsCitationsAndFailureDetails(t *testing.T) {
	payload := `{
		"id":"` + largeID + `",
		"msgId":"` + largeID + `",
		"replyMsgId":"9007199254740995",
		"topicSeq":"9007199254740997",
		"status":"failed",
		"errorCode":"PROVIDER_ERROR",
		"errorClass":"retryable",
		"lastError":"provider timed out",
		"retryAfterAt":"2026-12-03T10:00:00Z",
		"modelKey":"deepseek/deepseek-chat",
		"estimatedCostUsd":0.0123,
		"createdAt":"2026-12-03T09:00:00Z",
		"citations":[{
			"msgId":"` + largeID + `",
			"topic":"grp_1",
			"topicSeq":"9007199254740997",
			"senderId":"9007199254740999",
			"snippet":"quoted source"
		}]
	}`
	var run AgentRun
	if err := json.Unmarshal([]byte(payload), &run); err != nil {
		t.Fatalf("decode run: %v", err)
	}
	if run.ID != 9007199254740993 || run.MsgID != 9007199254740993 {
		t.Fatalf("ids lost precision: id=%d msgId=%d", run.ID, run.MsgID)
	}
	if run.ReplyMsgID != 9007199254740995 || run.TopicSeq != 9007199254740997 {
		t.Fatalf("reply/topic seq = %d/%d", run.ReplyMsgID, run.TopicSeq)
	}
	if run.LastError != "provider timed out" || run.ModelKey != "deepseek/deepseek-chat" {
		t.Fatalf("failure/model = %q/%q", run.LastError, run.ModelKey)
	}
	if run.EstimatedCostUSD != 0.0123 {
		t.Fatalf("cost = %v", run.EstimatedCostUSD)
	}
	if run.RetryAfterAt == nil || !run.RetryAfterAt.Equal(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("retryAfterAt = %v", run.RetryAfterAt)
	}
	if len(run.Citations) != 1 {
		t.Fatalf("citations = %d, want 1", len(run.Citations))
	}
	citation := run.Citations[0]
	if citation.MsgID != 9007199254740993 || citation.TopicSeq != 9007199254740997 ||
		citation.SenderID != 9007199254740999 || citation.Topic != "grp_1" ||
		citation.Snippet != "quoted source" {
		t.Fatalf("citation = %+v", citation)
	}
}

func TestRunEventDecodesStringIDsCitationsAndFailureDetails(t *testing.T) {
	payload := `{
		"runId":"` + largeID + `",
		"seq":"9007199254740994",
		"type":"failed",
		"topic":"grp_1",
		"triggerMsgId":"` + largeID + `",
		"replyMsgId":"9007199254740995",
		"errorCode":"PROVIDER_ERROR",
		"errorClass":"retryable",
		"errorMessage":"provider unavailable",
		"retryAfterAt":"2026-12-03T10:00:00Z",
		"retryable":true,
		"citations":[{
			"msgId":"` + largeID + `",
			"topic":"grp_1",
			"topicSeq":"9007199254740997",
			"senderId":"9007199254740999",
			"snippet":"quoted source"
		}]
	}`
	var event RunEvent
	if err := json.Unmarshal([]byte(payload), &event); err != nil {
		t.Fatalf("decode event: %v", err)
	}
	if event.RunID != 9007199254740993 || event.Seq != 9007199254740994 {
		t.Fatalf("run/seq lost precision: %d/%d", event.RunID, event.Seq)
	}
	if event.TriggerMsgID != 9007199254740993 || event.ReplyMsgID != 9007199254740995 {
		t.Fatalf("trigger/reply = %d/%d", event.TriggerMsgID, event.ReplyMsgID)
	}
	if event.ErrorMessage != "provider unavailable" || event.RetryAfterAt != "2026-12-03T10:00:00Z" || !event.Retryable {
		t.Fatalf("failure details = %+v", event)
	}
	if len(event.Citations) != 1 || event.Citations[0].MsgID != 9007199254740993 {
		t.Fatalf("citations = %+v", event.Citations)
	}
}

func TestRunTypesAcceptNumericIDs(t *testing.T) {
	var run AgentRun
	if err := json.Unmarshal([]byte(`{"id":7,"msgId":8,"replyMsgId":9,"topicSeq":10,"citations":[{"msgId":11,"topic":"p2p_1_2","topicSeq":12,"senderId":13}]}`), &run); err != nil {
		t.Fatalf("decode numeric run: %v", err)
	}
	if run.ID != 7 || run.MsgID != 8 || run.ReplyMsgID != 9 || run.TopicSeq != 10 {
		t.Fatalf("numeric run = %+v", run)
	}
	if len(run.Citations) != 1 || run.Citations[0].MsgID != 11 || run.Citations[0].SenderID != 13 {
		t.Fatalf("numeric citation = %+v", run.Citations)
	}

	var event RunEvent
	if err := json.Unmarshal([]byte(`{"runId":7,"seq":8,"triggerMsgId":9,"replyMsgId":10,"citations":[{"msgId":11}]}`), &event); err != nil {
		t.Fatalf("decode numeric event: %v", err)
	}
	if event.RunID != 7 || event.Seq != 8 || event.TriggerMsgID != 9 || event.ReplyMsgID != 10 {
		t.Fatalf("numeric event = %+v", event)
	}
	if len(event.Citations) != 1 || event.Citations[0].MsgID != 11 {
		t.Fatalf("numeric event citation = %+v", event.Citations)
	}
}
