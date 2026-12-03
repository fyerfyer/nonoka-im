package gateway

import (
	"context"
	"io"
	"strings"
	"testing"

	pb "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/go-kratos/kratos/v2/log"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func newRunEventPushTestService(t *testing.T) (*PushService, *Connection) {
	t.Helper()
	manager := NewManager(log.NewStdLogger(io.Discard))
	conn := NewConnection(nil, "run-event", 0, 0, nil)
	conn.SetAuthed(7, "device")
	manager.Add(conn)
	t.Cleanup(conn.Close)
	return NewPushService(manager, log.NewStdLogger(io.Discard)), conn
}

func TestPushRunEventsToUserMarshalsOneBatchOnStreamLane(t *testing.T) {
	service, conn := newRunEventPushTestService(t)

	reply, err := service.PushRunEventsToUser(context.Background(), &pb.PushRunEventsToUserRequest{
		UserId: 7,
		Events: []*pb.AgentRunEvent{
			{RunId: 9, Seq: 1, Type: pb.AgentRunEventType_AGENT_RUN_STARTED},
			{RunId: 9, Seq: 2, Type: pb.AgentRunEventType_AGENT_RUN_DELTA, Delta: "hello"},
			{RunId: 9, Seq: 3, Type: pb.AgentRunEventType_AGENT_RUN_COMPLETED},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reply.GetSuccess() || reply.GetDeliveredCount() != 1 {
		t.Fatalf("reply = %+v, want one delivered device", reply)
	}
	if got := len(conn.sendCh); got != 0 {
		t.Fatalf("batch leaked into the data lane: %d frames", got)
	}
	if got := len(conn.streamCh); got != 1 {
		t.Fatalf("stream lane has %d frames, want 1", got)
	}

	frame := <-conn.streamCh
	conn.queuedStreamBytes.Add(-int64(len(frame)))
	var packet pb.Packet
	if err := proto.Unmarshal(frame, &packet); err != nil {
		t.Fatal(err)
	}
	if packet.GetCmd() != pb.Command_CMD_AGENT_RUN_EVENT_BATCH {
		t.Fatalf("cmd = %v, want CMD_AGENT_RUN_EVENT_BATCH", packet.GetCmd())
	}
	batch := packet.GetAgentRunEventBatch()
	if batch == nil || len(batch.GetEvents()) != 3 {
		t.Fatalf("batch = %+v", batch)
	}
	for i, event := range batch.GetEvents() {
		if event.GetSeq() != uint64(i+1) {
			t.Fatalf("event %d seq = %d, want %d", i, event.GetSeq(), i+1)
		}
	}
	if batch.GetEvents()[1].GetDelta() != "hello" {
		t.Fatalf("delta = %q", batch.GetEvents()[1].GetDelta())
	}
}

func TestPushRunEventsToUserRejectsOversizedBatches(t *testing.T) {
	service, _ := newRunEventPushTestService(t)
	ctx := context.Background()

	tooMany := make([]*pb.AgentRunEvent, maxRunEventBatchEvents+1)
	for i := range tooMany {
		tooMany[i] = &pb.AgentRunEvent{RunId: 9, Seq: uint64(i + 1)}
	}
	if _, err := service.PushRunEventsToUser(ctx, &pb.PushRunEventsToUserRequest{UserId: 7, Events: tooMany}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("too many events error = %v, want InvalidArgument", err)
	}

	tooLarge := []*pb.AgentRunEvent{{
		RunId: 9, Seq: 1, Type: pb.AgentRunEventType_AGENT_RUN_DELTA,
		Delta: strings.Repeat("x", maxRunEventBatchBytes+1),
	}}
	if _, err := service.PushRunEventsToUser(ctx, &pb.PushRunEventsToUserRequest{UserId: 7, Events: tooLarge}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized event error = %v, want InvalidArgument", err)
	}
}
