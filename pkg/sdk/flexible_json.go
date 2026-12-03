package sdk

import (
	"encoding/json"
	"strconv"
	"strings"
)

// flexInt64 decodes a JSON number or a protojson-style numeric string. The
// server may encode 64-bit IDs as strings so browser clients never lose
// precision; Go callers keep plain int64 fields through the custom UnmarshalJSON
// methods below.
type flexInt64 int64

func (n *flexInt64) UnmarshalJSON(data []byte) error {
	raw := strings.TrimSpace(string(data))
	if raw == "" || raw == "null" {
		*n = 0
		return nil
	}
	raw = strings.Trim(raw, `"`)
	if raw == "" {
		*n = 0
		return nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return err
	}
	*n = flexInt64(value)
	return nil
}

type flexUint64 uint64

func (n *flexUint64) UnmarshalJSON(data []byte) error {
	raw := strings.TrimSpace(string(data))
	if raw == "" || raw == "null" {
		*n = 0
		return nil
	}
	raw = strings.Trim(raw, `"`)
	if raw == "" {
		*n = 0
		return nil
	}
	value, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return err
	}
	*n = flexUint64(value)
	return nil
}

// UnmarshalJSON accepts both protojson 64-bit strings and plain JSON numbers
// for the message and run identifiers.
func (r *AgentRun) UnmarshalJSON(data []byte) error {
	type alias AgentRun
	aux := struct {
		*alias
		ID           *flexUint64 `json:"id"`
		AgentID      *flexInt64  `json:"agentId"`
		AgentVersion *flexInt64  `json:"agentVersion"`
		SessionID    *flexUint64 `json:"sessionId"`
		ActorUserID  *flexInt64  `json:"actorUserId"`
		MsgID        *flexInt64  `json:"msgId"`
		TopicSeq     *flexUint64 `json:"topicSeq"`
		ReplyMsgID   *flexInt64  `json:"replyMsgId"`
	}{alias: (*alias)(r)}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if aux.ID != nil {
		r.ID = uint64(*aux.ID)
	}
	if aux.AgentID != nil {
		r.AgentID = int64(*aux.AgentID)
	}
	if aux.AgentVersion != nil {
		r.AgentVersion = int64(*aux.AgentVersion)
	}
	if aux.SessionID != nil {
		r.SessionID = uint64(*aux.SessionID)
	}
	if aux.ActorUserID != nil {
		r.ActorUserID = int64(*aux.ActorUserID)
	}
	if aux.MsgID != nil {
		r.MsgID = int64(*aux.MsgID)
	}
	if aux.TopicSeq != nil {
		r.TopicSeq = uint64(*aux.TopicSeq)
	}
	if aux.ReplyMsgID != nil {
		r.ReplyMsgID = int64(*aux.ReplyMsgID)
	}
	return nil
}

// UnmarshalJSON accepts both protojson 64-bit strings and plain JSON numbers
// for run identifiers and sequence fields.
func (e *RunEvent) UnmarshalJSON(data []byte) error {
	type alias RunEvent
	aux := struct {
		*alias
		RunID        *flexUint64 `json:"runId"`
		Seq          *flexUint64 `json:"seq"`
		AgentID      *flexInt64  `json:"agentId"`
		BotUserID    *flexInt64  `json:"botUserId"`
		ActorUserID  *flexInt64  `json:"actorUserId"`
		TriggerMsgID *flexInt64  `json:"triggerMsgId"`
		ApprovalID   *flexUint64 `json:"approvalId"`
		ReplyMsgID   *flexInt64  `json:"replyMsgId"`
		TimestampMs  *flexInt64  `json:"timestampMs"`
	}{alias: (*alias)(e)}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if aux.RunID != nil {
		e.RunID = uint64(*aux.RunID)
	}
	if aux.Seq != nil {
		e.Seq = uint64(*aux.Seq)
	}
	if aux.AgentID != nil {
		e.AgentID = int64(*aux.AgentID)
	}
	if aux.BotUserID != nil {
		e.BotUserID = int64(*aux.BotUserID)
	}
	if aux.ActorUserID != nil {
		e.ActorUserID = int64(*aux.ActorUserID)
	}
	if aux.TriggerMsgID != nil {
		e.TriggerMsgID = int64(*aux.TriggerMsgID)
	}
	if aux.ApprovalID != nil {
		e.ApprovalID = uint64(*aux.ApprovalID)
	}
	if aux.ReplyMsgID != nil {
		e.ReplyMsgID = int64(*aux.ReplyMsgID)
	}
	if aux.TimestampMs != nil {
		e.TimestampMs = int64(*aux.TimestampMs)
	}
	return nil
}

// UnmarshalJSON accepts both protojson 64-bit strings and plain JSON numbers.
func (c *RunCitation) UnmarshalJSON(data []byte) error {
	type alias RunCitation
	aux := struct {
		*alias
		MsgID    *flexInt64  `json:"msgId"`
		TopicSeq *flexUint64 `json:"topicSeq"`
		SenderID *flexInt64  `json:"senderId"`
	}{alias: (*alias)(c)}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if aux.MsgID != nil {
		c.MsgID = int64(*aux.MsgID)
	}
	if aux.TopicSeq != nil {
		c.TopicSeq = uint64(*aux.TopicSeq)
	}
	if aux.SenderID != nil {
		c.SenderID = int64(*aux.SenderID)
	}
	return nil
}
