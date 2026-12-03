package sdk

type RealtimeEventType string

const (
	RealtimeConnected       RealtimeEventType = "connected"
	RealtimeAuthed          RealtimeEventType = "authed"
	RealtimeDisconnected    RealtimeEventType = "disconnected"
	RealtimeReconnecting    RealtimeEventType = "reconnecting"
	RealtimeMessage         RealtimeEventType = "message"
	RealtimeSendReceipt     RealtimeEventType = "send_receipt"
	RealtimeDeliveryReceipt RealtimeEventType = "delivery_receipt"
	RealtimeReadReceipt     RealtimeEventType = "read_receipt"
	RealtimeRecall          RealtimeEventType = "recall"
	RealtimeGap             RealtimeEventType = "gap"
	RealtimeAgentRunEvent   RealtimeEventType = "agent_run_event"
	RealtimeBotStream       RealtimeEventType = "bot_stream"
	RealtimeError           RealtimeEventType = "error"
)

// BotStreamEventType is the closed set of external-bot reply stream events.
type BotStreamEventType string

const (
	BotStreamStarted BotStreamEventType = "started"
	BotStreamDelta   BotStreamEventType = "delta"
	BotStreamFinal   BotStreamEventType = "final"
	BotStreamAborted BotStreamEventType = "aborted"
)

// BotStreamEvent is one transient external-bot reply update. Deltas are never
// persisted; the final IM message remains the source of truth.
type BotStreamEvent struct {
	StreamID    string             `json:"streamId"`
	Seq         uint64             `json:"seq"`
	Type        BotStreamEventType `json:"type"`
	Topic       string             `json:"topic"`
	BotID       int64              `json:"botId"`
	BotUserID   int64              `json:"botUserId"`
	Delta       string             `json:"delta,omitempty"`
	ClientMsgID string             `json:"clientMsgId,omitempty"`
	ReplyMsgID  int64              `json:"replyMsgId,omitempty"`
	TimestampMs int64              `json:"timestampMs"`
}

type SendReceipt struct {
	ClientMessageID string
	MessageID       int64
	Topic           string
	TopicSeq        uint64
	Timestamp       int64
}

type DeliveryReceipt struct {
	Topic     string
	TopicSeq  uint64
	MessageID int64
}

type ReadReceipt struct {
	Topic    string
	UpToSeq  uint64
	ReaderID int64
}

type RecallNotice struct {
	Topic      string
	TopicSeq   uint64
	MessageID  int64
	SenderID   int64
	RecalledAt int64
}

// RealtimeEvent is the typed event emitted by the WebSocket client. The
// payload fields relevant to Type are set.
type RealtimeEvent struct {
	Type            RealtimeEventType
	Message         *Message
	SendReceipt     *SendReceipt
	DeliveryReceipt *DeliveryReceipt
	ReadReceipt     *ReadReceipt
	Recall          *RecallNotice
	RunEvent        *RunEvent
	BotStream       *BotStreamEvent
	// Topic, ExpectedSeq and GotSeq are set on RealtimeGap. ExpectedSeq is the
	// first missing seq after the last contiguous push (last seen + 1).
	Topic       string
	ExpectedSeq uint64
	GotSeq      uint64
	Err         error
}
