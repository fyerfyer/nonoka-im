package sdk

import (
	"testing"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
)

// TestHandleAgentRunEventBatch verifies one batch frame emits one RealtimeEvent
// per run event, in wire order.
func TestHandleAgentRunEventBatch(t *testing.T) {
	client := &RealtimeClient{subs: map[uint64]chan RealtimeEvent{}}
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(&v1.Packet{
		Cmd: v1.Command_CMD_AGENT_RUN_EVENT_BATCH,
		Payload: &v1.Packet_AgentRunEventBatch{
			AgentRunEventBatch: &v1.AgentRunEventBatch{
				Events: []*v1.AgentRunEvent{
					{RunId: 7, Seq: 1, Type: v1.AgentRunEventType_AGENT_RUN_STARTED, Topic: "p2p_1_2"},
					{RunId: 7, Seq: 2, Type: v1.AgentRunEventType_AGENT_RUN_DELTA, Delta: "hello"},
					{RunId: 7, Seq: 3, Type: v1.AgentRunEventType_AGENT_RUN_COMPLETED, ReplyMsgId: 99},
				},
			},
		},
	})

	wantTypes := []RunEventType{RunEventStarted, RunEventDelta, RunEventCompleted}
	for i, want := range wantTypes {
		select {
		case event := <-events:
			if event.Type != RealtimeAgentRunEvent {
				t.Fatalf("event %d type = %q, want agent run event", i, event.Type)
			}
			if event.RunEvent == nil {
				t.Fatalf("event %d has no run event", i)
			}
			if event.RunEvent.RunID != 7 || event.RunEvent.Seq != uint64(i+1) || event.RunEvent.Type != want {
				t.Fatalf("event %d = %+v, want run 7 seq %d type %q", i, event.RunEvent, i+1, want)
			}
			if i == 1 && event.RunEvent.Delta != "hello" {
				t.Fatalf("delta = %q", event.RunEvent.Delta)
			}
			if i == 2 && event.RunEvent.ReplyMsgID != 99 {
				t.Fatalf("reply msg id = %d", event.RunEvent.ReplyMsgID)
			}
		default:
			t.Fatalf("missing event %d", i)
		}
	}
}

func TestHandleAgentRunEventBatchSkipsNilAndDecodesHeartbeat(t *testing.T) {
	client := &RealtimeClient{subs: map[uint64]chan RealtimeEvent{}}
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(&v1.Packet{
		Cmd: v1.Command_CMD_AGENT_RUN_EVENT_BATCH,
		Payload: &v1.Packet_AgentRunEventBatch{
			AgentRunEventBatch: &v1.AgentRunEventBatch{
				Events: []*v1.AgentRunEvent{
					nil,
					{RunId: 7, Seq: 0, Type: v1.AgentRunEventType_AGENT_RUN_HEARTBEAT, Status: "running"},
					{RunId: 7, Seq: 4, Type: v1.AgentRunEventType_AGENT_RUN_COMPLETED, ReplyMsgId: 99},
				},
			},
		},
	})

	first := <-events
	if first.RunEvent == nil || first.RunEvent.Type != RunEventHeartbeat || first.RunEvent.Seq != 0 {
		t.Fatalf("first batch event = %+v, want heartbeat seq 0", first.RunEvent)
	}
	second := <-events
	if second.RunEvent == nil || second.RunEvent.Type != RunEventCompleted || second.RunEvent.Seq != 4 {
		t.Fatalf("second batch event = %+v, want completed seq 4", second.RunEvent)
	}
	select {
	case extra := <-events:
		t.Fatalf("unexpected extra event: %+v", extra)
	default:
	}
}
