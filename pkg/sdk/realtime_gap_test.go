package sdk

import (
	"testing"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	rt "github.com/fyerfyer/nonoka-im/pkg/sdk/internal/realtime"
)

func newGapTestRealtime() *RealtimeClient {
	return &RealtimeClient{
		cfg:  Config{Realtime: RealtimeConfig{DisableAutoAck: true}},
		subs: map[uint64]chan RealtimeEvent{},
	}
}

func pushPacket(topic string, seq uint64) *v1.Packet {
	return &v1.Packet{
		Cmd: v1.Command_CMD_NOTIFY_BATCH,
		Payload: &v1.Packet_NotifyBatch{NotifyBatch: &v1.NotifyBatch{
			Topic:    topic,
			Messages: []*v1.MessagePush{{Topic: topic, TopicSeq: seq}},
		}},
	}
}

func drainRealtimeEvents(ch <-chan RealtimeEvent) []RealtimeEvent {
	var events []RealtimeEvent
	for {
		select {
		case event := <-ch:
			events = append(events, event)
		default:
			return events
		}
	}
}

func gapsFrom(events []RealtimeEvent) []RealtimeEvent {
	var gaps []RealtimeEvent
	for _, event := range events {
		if event.Type == RealtimeGap {
			gaps = append(gaps, event)
		}
	}
	return gaps
}

func TestRealtimeGapOnJump(t *testing.T) {
	client := newGapTestRealtime()
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(pushPacket("p2p_1_2", 1)) // seeds the tracker
	client.handlePacket(pushPacket("p2p_1_2", 2)) // contiguous
	client.handlePacket(pushPacket("p2p_1_2", 5)) // 3 and 4 are missing

	gaps := gapsFrom(drainRealtimeEvents(events))
	if len(gaps) != 1 {
		t.Fatalf("gap events = %d, want 1", len(gaps))
	}
	gap := gaps[0]
	if gap.Topic != "p2p_1_2" || gap.ExpectedSeq != 3 || gap.GotSeq != 5 {
		t.Fatalf("gap = {topic:%q expected:%d got:%d}, want {p2p_1_2 3 5}",
			gap.Topic, gap.ExpectedSeq, gap.GotSeq)
	}
}

func TestRealtimeNoGapForContiguousDuplicateOrOutOfOrder(t *testing.T) {
	client := newGapTestRealtime()
	events, cancel := client.Subscribe()
	defer cancel()

	for _, seq := range []uint64{5, 5, 3, 6} {
		client.handlePacket(pushPacket("grp_1_2", seq))
	}

	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
		t.Fatalf("gap events = %+v, want none (duplicate/out-of-order must not regress the tracker)", gaps)
	}
}

func TestRealtimeGapTracksTopicsIndependently(t *testing.T) {
	client := newGapTestRealtime()
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(pushPacket("p2p_1_2", 10))
	client.handlePacket(pushPacket("p2p_1_3", 100))
	client.handlePacket(pushPacket("p2p_1_2", 11))  // contiguous for topic 1
	client.handlePacket(pushPacket("p2p_1_3", 102)) // gap for topic 2

	gaps := gapsFrom(drainRealtimeEvents(events))
	if len(gaps) != 1 {
		t.Fatalf("gap events = %d, want 1", len(gaps))
	}
	if gaps[0].Topic != "p2p_1_3" || gaps[0].ExpectedSeq != 101 || gaps[0].GotSeq != 102 {
		t.Fatalf("gap = %+v, want topic p2p_1_3 expected 101 got 102", gaps[0])
	}
}

func TestRealtimeGapTrackerSurvivesReconnect(t *testing.T) {
	client := newGapTestRealtime()
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(pushPacket("p2p_1_2", 10))

	// Drive the public pump through a disconnect/connect cycle.
	rtEvents := make(chan rt.Event, 2)
	done := make(chan struct{})
	go func() {
		client.pump(rtEvents)
		close(done)
	}()
	rtEvents <- rt.Event{Type: rt.EventDisconnected}
	rtEvents <- rt.Event{Type: rt.EventConnected}
	close(rtEvents)
	<-done

	client.handlePacket(pushPacket("p2p_1_2", 12))

	gaps := gapsFrom(drainRealtimeEvents(events))
	if len(gaps) != 1 {
		t.Fatalf("gap events = %d, want 1 after reconnect", len(gaps))
	}
	if gaps[0].Topic != "p2p_1_2" || gaps[0].ExpectedSeq != 11 || gaps[0].GotSeq != 12 {
		t.Fatalf("gap = %+v, want topic p2p_1_2 expected 11 got 12", gaps[0])
	}
}

func TestRealtimeFirstPushSeedsTrackerWithoutGap(t *testing.T) {
	client := newGapTestRealtime()
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(pushPacket("p2p_1_2", 42))

	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
		t.Fatalf("first push emitted gap = %+v, want none", gaps)
	}
}

func TestRealtimeMarkSyncedAfterGap(t *testing.T) {
	client := newGapTestRealtime()
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(pushPacket("p2p_1_2", 2)) // last = 2
	client.handlePacket(pushPacket("p2p_1_2", 5)) // gap: 3..4 missing

	gaps := gapsFrom(drainRealtimeEvents(events))
	if len(gaps) != 1 || gaps[0].ExpectedSeq != 3 || gaps[0].GotSeq != 5 {
		t.Fatalf("gaps = %+v, want one gap expected 3 got 5", gaps)
	}

	client.MarkSynced("p2p_1_2", 4)
	client.handlePacket(pushPacket("p2p_1_2", 6))

	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
		t.Fatalf("gap after MarkSynced = %+v, want none", gaps)
	}
}

func TestRealtimeMarkSyncedAcknowledgesPulledRange(t *testing.T) {
	client := newGapTestRealtime()
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(pushPacket("p2p_1_2", 2))
	client.handlePacket(pushPacket("p2p_1_2", 5)) // tracker is now 5
	gapsFrom(drainRealtimeEvents(events))

	// The app pulled and applied through seq 10.
	client.MarkSynced("p2p_1_2", 10)
	if events := drainRealtimeEvents(events); len(events) != 0 {
		t.Fatalf("MarkSynced emitted %d events, want none", len(events))
	}

	client.handlePacket(pushPacket("p2p_1_2", 11))
	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
		t.Fatalf("gap after acknowledging pulled range = %+v, want none", gaps)
	}
}

func TestRealtimeMarkSyncedNeverRegresses(t *testing.T) {
	client := newGapTestRealtime()
	events, cancel := client.Subscribe()
	defer cancel()

	client.handlePacket(pushPacket("grp_1_2", 5))
	client.MarkSynced("grp_1_2", 2)
	client.handlePacket(pushPacket("grp_1_2", 6))

	if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
		t.Fatalf("gap after a lower MarkSynced = %+v, want none", gaps)
	}
}

func TestRealtimeMarkSyncedSeedsUnseenTopic(t *testing.T) {
	t.Run("next contiguous push has no gap", func(t *testing.T) {
		client := newGapTestRealtime()
		events, cancel := client.Subscribe()
		defer cancel()

		client.MarkSynced("p2p_1_2", 10)
		client.handlePacket(pushPacket("p2p_1_2", 11))

		if gaps := gapsFrom(drainRealtimeEvents(events)); len(gaps) != 0 {
			t.Fatalf("gap after seeding unseen topic = %+v, want none", gaps)
		}
	})

	t.Run("seed is used by gap detection", func(t *testing.T) {
		client := newGapTestRealtime()
		events, cancel := client.Subscribe()
		defer cancel()

		client.MarkSynced("p2p_1_2", 10)
		client.handlePacket(pushPacket("p2p_1_2", 12))

		gaps := gapsFrom(drainRealtimeEvents(events))
		if len(gaps) != 1 || gaps[0].ExpectedSeq != 11 || gaps[0].GotSeq != 12 {
			t.Fatalf("gaps = %+v, want one gap expected 11 got 12", gaps)
		}
	})
}
