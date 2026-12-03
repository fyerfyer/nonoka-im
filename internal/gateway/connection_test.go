package gateway

import (
	"errors"
	"sync"
	"testing"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
)

func newControlTestConnection(connID string) *Connection {
	c := NewConnection(nil, connID, 0, 0, nil)
	c.SetAuthed(1, "test")
	return c
}

func waitWrittenFrame(t *testing.T, frames <-chan string) string {
	t.Helper()
	select {
	case frame := <-frames:
		return frame
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a written frame")
		return ""
	}
}

// TestWriteLoopPrefersControlLane queues data before control while writeLoop is
// stopped. Once the loop starts, the nested select must drain control first
// even though the data lane has been waiting longer.
func TestWriteLoopPrefersControlLane(t *testing.T) {
	c := newControlTestConnection("priority")
	written := make(chan string, 8)
	c.writeFn = func(data []byte) error {
		written <- string(data)
		return nil
	}

	if err := c.SendRawBytes([]byte("data-1")); err != nil {
		t.Fatalf("queue data-1: %v", err)
	}
	if err := c.SendRawBytes([]byte("data-2")); err != nil {
		t.Fatalf("queue data-2: %v", err)
	}
	if err := c.SendRawBytesStream([]byte("stream-1")); err != nil {
		t.Fatalf("queue stream-1: %v", err)
	}
	if err := c.SendRawBytesControl([]byte("control-1")); err != nil {
		t.Fatalf("queue control-1: %v", err)
	}

	go c.writeLoop()
	defer c.Close()

	if got := waitWrittenFrame(t, written); got != "control-1" {
		t.Fatalf("first frame = %q, want control-1", got)
	}
	if got := waitWrittenFrame(t, written); got != "stream-1" {
		t.Fatalf("second frame = %q, want stream-1", got)
	}
	if got := waitWrittenFrame(t, written); got != "data-1" {
		t.Fatalf("third frame = %q, want data-1", got)
	}
	if got := waitWrittenFrame(t, written); got != "data-2" {
		t.Fatalf("fourth frame = %q, want data-2", got)
	}
}

// TestWriteLoopPrefersStreamLane verifies transient stream frames are written
// before queued durable notification frames even when data was enqueued first.
func TestWriteLoopPrefersStreamLane(t *testing.T) {
	c := newControlTestConnection("stream-priority")
	written := make(chan string, 8)
	c.writeFn = func(data []byte) error {
		written <- string(data)
		return nil
	}

	if err := c.SendRawBytes([]byte("data-1")); err != nil {
		t.Fatalf("queue data-1: %v", err)
	}
	if err := c.SendRawBytesStream([]byte("stream-1")); err != nil {
		t.Fatalf("queue stream-1: %v", err)
	}

	go c.writeLoop()
	defer c.Close()

	if got := waitWrittenFrame(t, written); got != "stream-1" {
		t.Fatalf("first frame = %q, want stream-1", got)
	}
	if got := waitWrittenFrame(t, written); got != "data-1" {
		t.Fatalf("second frame = %q, want data-1", got)
	}
}

// TestWriteLoopDataLaneFIFO verifies the data lane still preserves enqueue
// order when no control traffic is present.
func TestWriteLoopDataLaneFIFO(t *testing.T) {
	c := newControlTestConnection("fifo")
	written := make(chan string, 8)
	c.writeFn = func(data []byte) error {
		written <- string(data)
		return nil
	}

	for _, frame := range []string{"data-1", "data-2", "data-3"} {
		if err := c.SendRawBytes([]byte(frame)); err != nil {
			t.Fatalf("queue %s: %v", frame, err)
		}
	}

	go c.writeLoop()
	defer c.Close()

	for _, want := range []string{"data-1", "data-2", "data-3"} {
		if got := waitWrittenFrame(t, written); got != want {
			t.Fatalf("frame = %q, want %q", got, want)
		}
	}
}

// TestControlLaneFullDropsWithoutBlocking verifies control sends never park the
// caller (the read loop) when the writer is stalled.
func TestControlLaneFullDropsWithoutBlocking(t *testing.T) {
	c := newControlTestConnection("control-full")
	defer c.Close()

	for i := range defaultControlBufferSize {
		if err := c.SendRawBytesControl([]byte("control")); err != nil {
			t.Fatalf("fill control lane at %d: %v", i, err)
		}
	}

	done := make(chan error, 1)
	go func() { done <- c.SendRawBytesControl([]byte("overflow")) }()

	select {
	case err := <-done:
		if !errors.Is(err, ErrControlChannelFull) {
			t.Fatalf("overflow send error = %v, want ErrControlChannelFull", err)
		}
	case <-time.After(time.Second):
		t.Fatal("control send blocked on a full control lane")
	}

	// A full control lane must not affect the data lane.
	if err := c.SendRawBytes([]byte("data")); err != nil {
		t.Fatalf("data send after control overflow: %v", err)
	}
}

// TestSendRoutesCommandsByLane locks down the classification: control replies
// never land on the notification lane and notifications never land on control.
func TestSendRoutesCommandsByLane(t *testing.T) {
	c := newControlTestConnection("routing")
	defer c.Close()

	if err := c.Send(&v1.Packet{Cmd: v1.Command_CMD_PUBLISH}); err != nil {
		t.Fatalf("send publish ACK: %v", err)
	}
	if err := c.SendWithTimeout(&v1.Packet{Cmd: v1.Command_CMD_AUTH}, time.Second); err != nil {
		t.Fatalf("send auth reply: %v", err)
	}
	if got := len(c.controlCh); got != 2 {
		t.Fatalf("control lane has %d frames, want 2", got)
	}

	for _, cmd := range []v1.Command{
		v1.Command_CMD_NOTIFY_BATCH,
		v1.Command_CMD_PULL,
	} {
		if err := c.Send(&v1.Packet{Cmd: cmd}); err != nil {
			t.Fatalf("send %v: %v", cmd, err)
		}
	}
	for _, cmd := range []v1.Command{
		v1.Command_CMD_AGENT_RUN_EVENT_BATCH,
		v1.Command_CMD_BOT_STREAM_EVENT,
	} {
		if err := c.Send(&v1.Packet{Cmd: cmd}); err != nil {
			t.Fatalf("send %v: %v", cmd, err)
		}
	}
	if got := len(c.sendCh); got != 2 {
		t.Fatalf("data lane has %d frames, want 2", got)
	}
	if got := len(c.streamCh); got != 2 {
		t.Fatalf("stream lane has %d frames, want 2", got)
	}
	if got := len(c.controlCh); got != 2 {
		t.Fatalf("notification commands leaked into control lane: %d frames", got)
	}
}

func TestDataLaneByteLimit(t *testing.T) {
	c := newControlTestConnection("bytes")
	defer c.Close()

	frame := make([]byte, maxQueuedDataBytes/4)
	for i := 0; i < 4; i++ {
		if err := c.SendRawBytesUnsafe(frame); err != nil {
			t.Fatalf("enqueue frame %d: %v", i, err)
		}
	}
	if err := c.SendRawBytesUnsafe(frame); err != ErrSendChannelFull {
		t.Fatalf("oversized queue error = %v, want ErrSendChannelFull", err)
	}
	drained := <-c.sendCh
	c.queuedDataBytes.Add(-int64(len(drained)))
	if err := c.SendRawBytesUnsafe(frame); err != nil {
		t.Fatalf("enqueue after drain: %v", err)
	}
}

func TestIsControlCommand(t *testing.T) {
	control := []v1.Command{
		v1.Command_CMD_PUBLISH,
		v1.Command_CMD_AUTH,
		v1.Command_CMD_HEARTBEAT,
		v1.Command_CMD_SEND_RECEIPT,
		v1.Command_CMD_DELIVERY_RECEIPT,
		v1.Command_CMD_READ_RECEIPT,
		v1.Command_CMD_RECALL,
	}
	for _, cmd := range control {
		if !isControlCommand(cmd) {
			t.Errorf("%v should be a control command", cmd)
		}
	}

	data := []v1.Command{
		v1.Command_CMD_UNKNOWN,
		v1.Command_CMD_ACK,
		v1.Command_CMD_PULL,
		v1.Command_CMD_NOTIFY_BATCH,
	}
	for _, cmd := range data {
		if isControlCommand(cmd) {
			t.Errorf("%v should stay on the data lane", cmd)
		}
		if isStreamCommand(cmd) {
			t.Errorf("%v should stay on the data lane, not the stream lane", cmd)
		}
	}

	stream := []v1.Command{
		v1.Command_CMD_AGENT_RUN_EVENT_BATCH,
		v1.Command_CMD_BOT_STREAM_EVENT,
	}
	for _, cmd := range stream {
		if !isStreamCommand(cmd) {
			t.Errorf("%v should be a stream command", cmd)
		}
		if isControlCommand(cmd) {
			t.Errorf("%v must not use the control lane", cmd)
		}
	}
}

// TestStreamLaneFullDropsWithoutBlocking verifies a saturated stream lane drops
// transient frames immediately and never consumes data or control capacity.
func TestStreamLaneFullDropsWithoutBlocking(t *testing.T) {
	c := newControlTestConnection("stream-full")
	defer c.Close()

	for i := range defaultStreamBufferSize {
		if err := c.SendRawBytesStream([]byte("stream")); err != nil {
			t.Fatalf("fill stream lane at %d: %v", i, err)
		}
	}

	done := make(chan error, 1)
	go func() { done <- c.SendRawBytesStream([]byte("overflow")) }()

	select {
	case err := <-done:
		if !errors.Is(err, ErrStreamChannelFull) {
			t.Fatalf("overflow send error = %v, want ErrStreamChannelFull", err)
		}
	case <-time.After(time.Second):
		t.Fatal("stream send blocked on a full stream lane")
	}

	// A full stream lane must not affect durable data or control replies.
	if err := c.SendRawBytes([]byte("data")); err != nil {
		t.Fatalf("data send after stream overflow: %v", err)
	}
	if err := c.SendRawBytesControl([]byte("control")); err != nil {
		t.Fatalf("control send after stream overflow: %v", err)
	}
}

func TestStreamLaneByteLimit(t *testing.T) {
	c := newControlTestConnection("stream-bytes")
	defer c.Close()

	frame := make([]byte, maxQueuedStreamBytes/4)
	for i := 0; i < 4; i++ {
		if err := c.SendRawBytesStreamUnsafe(frame); err != nil {
			t.Fatalf("enqueue stream frame %d: %v", i, err)
		}
	}
	if err := c.SendRawBytesStreamUnsafe(frame); err != ErrStreamChannelFull {
		t.Fatalf("oversized stream queue error = %v, want ErrStreamChannelFull", err)
	}
	drained := <-c.streamCh
	c.queuedStreamBytes.Add(-int64(len(drained)))
	if err := c.SendRawBytesStreamUnsafe(frame); err != nil {
		t.Fatalf("enqueue after drain: %v", err)
	}
}

// TestWriteLoopExitsOnClose guards against a goroutine leak when the control
// lane is added to writeLoop's select set.
func TestWriteLoopExitsOnClose(t *testing.T) {
	c := newControlTestConnection("close")
	c.writeFn = func([]byte) error { return nil }

	done := make(chan struct{})
	go func() {
		c.writeLoop()
		close(done)
	}()

	c.Close()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("writeLoop did not exit after Close")
	}
}

// TestConnectionConcurrentControlAndData is exercised by -race: concurrent
// senders on both lanes must not corrupt state or deadlock the writer.
func TestConnectionConcurrentControlAndData(t *testing.T) {
	c := newControlTestConnection("concurrent")
	c.writeFn = func([]byte) error { return nil }

	done := make(chan struct{})
	go func() {
		c.writeLoop()
		close(done)
	}()

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 200 {
				_ = c.SendRawBytes([]byte("data"))
				_ = c.SendRawBytesControl([]byte("control"))
			}
		})
	}
	wg.Wait()

	c.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("writeLoop did not exit after concurrent sends")
	}
}

func TestConnectionTracksRecentGroupTopics(t *testing.T) {
	c := NewConnection(nil, "conn-recent-topics", 0, 0, nil)
	if c.KnowsTopic("grp_team") {
		t.Fatal("fresh connection must not know a group topic")
	}
	c.MarkTopic("p2p_1_2")
	if c.KnowsTopic("p2p_1_2") {
		t.Fatal("P2P topics must not enter the group ack tracker")
	}
	c.MarkTopic("grp_team")
	if !c.KnowsTopic("grp_team") {
		t.Fatal("received group topic was not recorded")
	}
	for i := 0; i < 300; i++ {
		c.MarkTopic("grp_" + string(rune(i%26+'a')) + string(rune(i/26+'a')))
	}
	if c.KnowsTopic("grp_team") {
		t.Fatal("group topic set should clear rather than grow without bound")
	}
}
