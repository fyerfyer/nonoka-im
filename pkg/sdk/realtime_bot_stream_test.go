package sdk

import (
	"testing"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
)

func TestHandleBotStreamEvent(t *testing.T) {
	client := &RealtimeClient{subs: map[uint64]chan RealtimeEvent{}}
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(&v1.Packet{
		Cmd: v1.Command_CMD_BOT_STREAM_EVENT,
		Payload: &v1.Packet_BotStreamEvent{BotStreamEvent: &v1.BotStreamEvent{
			StreamId: "bst_1", Seq: 3, Type: v1.BotStreamEventType_BOT_STREAM_DELTA,
			Topic: "p2p_1_2", BotId: 9, BotUserId: 42, Delta: "hel",
			ClientMsgId: "bot-1", ReplyMsgId: 0, TimestampMs: 1700000000123,
		}},
	})

	select {
	case event := <-events:
		if event.Type != RealtimeBotStream {
			t.Fatalf("event type = %q, want %q", event.Type, RealtimeBotStream)
		}
		if event.BotStream == nil {
			t.Fatal("event has no bot stream payload")
		}
		stream := event.BotStream
		if stream.StreamID != "bst_1" || stream.Seq != 3 || stream.Type != BotStreamDelta {
			t.Fatalf("stream identity = %+v", stream)
		}
		if stream.Topic != "p2p_1_2" || stream.BotID != 9 || stream.BotUserID != 42 {
			t.Fatalf("stream route = %+v", stream)
		}
		if stream.Delta != "hel" || stream.ClientMsgID != "bot-1" || stream.TimestampMs != 1700000000123 {
			t.Fatalf("stream payload = %+v", stream)
		}
	default:
		t.Fatal("no bot stream event emitted")
	}
}
