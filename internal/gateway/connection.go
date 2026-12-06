package gateway

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"
)

const (
	// defaultSendBufferSize bounds the number of queued frames per connection.
	// A slow client must not accumulate thousands of payloads; when the buffer
	// is full Send returns ErrSendChannelFull and durable messages remain
	// pullable.
	defaultSendBufferSize = 1024
	// maxQueuedDataBytes bounds the notification lane by bytes as well as
	// frames. A CMD_NOTIFY_BATCH frame can be much larger than a single
	// message, so a frame-count-only limit would allow a slow client to pin
	// several megabytes per connection.
	maxQueuedDataBytes = 2 << 20
	// defaultControlBufferSize bounds the low-latency lane used by ACKs,
	// auth/heartbeat replies and receipts. It is smaller than the notification
	// lane, but must absorb a client burst of rapid publishes while the client
	// is still writing (and therefore not reading ACKs). With 64 slots a
	// 100-message burst intermittently dropped ACKs.
	defaultControlBufferSize = 256
	// maxWebSocketFrameBytes caps a single inbound frame before protobuf
	// parsing. Application content is limited to 64 KiB, so 1 MiB leaves room
	// for envelopes without allowing a memory DoS.
	maxWebSocketFrameBytes = 1 << 20
	// defaultStreamBufferSize bounds the transient stream lane (agent run
	// events, bot stream events). Stream traffic is lossy by design: dropping
	// a delta is safe because the client can replay and the final answer still
	// arrives through the durable message pipeline.
	defaultStreamBufferSize = 256
	// maxQueuedStreamBytes bounds the stream lane by bytes as well as frames.
	// One agent batch frame is capped at 256 KiB, so 1 MiB absorbs a short
	// burst without pinning unbounded memory per slow connection.
	maxQueuedStreamBytes = 512 << 10
)

// sendLane selects which per-connection queue a frame is written to.
type sendLane uint8

const (
	sendLaneData sendLane = iota
	sendLaneControl
	sendLaneStream
)

const (
	// maxTrackedPushedTopics bounds the per-connection group high-water map.
	// A connection that joins more groups loses receipt dedup for the oldest
	// topics; delivery and pull remain unaffected.
	maxTrackedPushedTopics = 64
	// maxTrackedPushedSeqs bounds how many seq -> msg_id entries are retained
	// for one group topic. ACKs normally arrive immediately after a push, so a
	// few hundred entries cover reconnect/retry bursts without allowing a
	// single connection to pin tens of megabytes.
	maxTrackedPushedSeqs = 256
)

// pushedTopicState is the per-topic high-water mark used to validate client
// ACK/read-receipt sequences. msgIDs retains the canonical msg_id for recent
// seqs so delivery receipts never echo a client-supplied id.
type pushedTopicState struct {
	maxSeq uint64
	msgIDs map[uint64]int64
}

// ConnState represents the current state of a connection.
type ConnState int32

const (
	ConnStateConnected ConnState = iota // connected but not authenticated
	ConnStateAuthed                     // authenticated
	ConnStateClosed                     // closed
)

// Connection wraps a WebSocket connection.
// Each Connection corresponds to one device of a user.
type Connection struct {
	connID   string // unique connection ID
	userID   int64  // filled after authentication
	deviceID string // device identifier

	wsConn *websocket.Conn

	state atomic.Int32

	// sendCh carries bulk notification traffic (CMD_NOTIFY_BATCH and other
	// push frames) pre-marshaled to avoid repeated serialization.
	sendCh          chan []byte
	queuedDataBytes atomic.Int64
	budget          *queueBudget
	// controlCh carries low-rate control replies (publish ACKs, auth,
	// heartbeat, receipts, recall). writeLoop drains it before sendCh so a
	// saturated notification lane cannot head-of-line block control packets.
	controlCh chan []byte
	// streamCh carries transient stream traffic (agent run event batches,
	// bot stream events). It is drained after control but before the durable
	// notification lane so a large CMD_NOTIFY_BATCH backlog cannot delay live
	// token deltas. Full stream lanes drop frames instead of blocking.
	streamCh          chan []byte
	queuedStreamBytes atomic.Int64

	// writeFn is an unexported test seam. Production connections write
	// through wsConn; nil means use the real websocket.
	writeFn func(data []byte) error
	// writeControlFn is an unexported test seam for WriteControl (close
	// frames). Gorilla permits WriteControl concurrently with the write loop.
	writeControlFn func(messageType int, data []byte) error

	metrics *metrics.Metrics

	closeCh chan struct{}
	// sendMu serializes data/stream enqueue against finalizeClose's drain.
	// Without it a producer that reserved budget just before close can enqueue
	// after the drain, leaking the reservation forever.
	sendMu        sync.Mutex
	sendCond      *sync.Cond
	enqueueClosed bool
	// inflightSends counts timeout-bounded producers that reserved budget but
	// have not yet enqueued or rolled back. finalizeClose waits for them before
	// draining so a reserved frame cannot be enqueued after the drain.
	inflightSends int
	// closeFrameOnce ensures a shutdown path and a racing Close never emit
	// duplicate close control frames.
	closeFrameOnce sync.Once

	// lifecycleMu serializes auth/register against Close. Without it, a
	// connection that closes between SetAuthed and Manager.Add can be inserted
	// into the manager after cleanup and leak forever. It also guards the
	// auth timeout timer so a timeout cannot close a connection that just won
	// the race and authenticated.
	lifecycleMu sync.RWMutex
	authTimer   *time.Timer

	lastActive         atomic.Int64 // UnixNano for atomic access (#28)
	lastSessionRefresh atomic.Int64 // UnixNano; heartbeat session refresh coalescing

	// recentGroupTopics is a bounded set of group topics this socket actually
	// received a notify for. Group ACKs are otherwise unauthenticated at the
	// gateway; this prevents a connection from claiming a receipt for a topic
	// it never subscribed to. It is per-connection state and is discarded on
	// close.
	recentTopicsMu sync.RWMutex
	recentTopics   map[string]struct{}

	// pushedTopics tracks the highest topic_seq this socket has seen for each
	// group topic plus the canonical msg_id for recent seqs. ACKs and read
	// receipts above the high-water mark are implausible (the client cannot
	// have observed that message) and are rejected. Both maps are bounded;
	// clearing on overflow only loses receipt dedup, never delivery.
	pushedMu     sync.RWMutex
	pushedTopics map[string]*pushedTopicState

	onClose func(c *Connection)

	readTimeout  time.Duration
	writeTimeout time.Duration
}

// NewConnection creates a new connection wrapper. Metrics are optional so
// existing callers and tests can omit them.
func NewConnection(wsConn *websocket.Conn, connID string, readTimeout time.Duration, writeTimeout time.Duration, onClose func(c *Connection), m ...*metrics.Metrics) *Connection {
	c := &Connection{
		wsConn:       wsConn,
		connID:       connID,
		sendCh:       make(chan []byte, defaultSendBufferSize),
		controlCh:    make(chan []byte, defaultControlBufferSize),
		streamCh:     make(chan []byte, defaultStreamBufferSize),
		closeCh:      make(chan struct{}),
		onClose:      onClose,
		readTimeout:  readTimeout,
		writeTimeout: writeTimeout,
	}
	if len(m) > 0 {
		c.metrics = m[0]
	}
	c.sendCond = sync.NewCond(&c.sendMu)
	c.lastActive.Store(time.Now().UnixNano())
	c.state.Store(int32(ConnStateConnected))
	return c
}

// Start starts the read and write goroutines.
// SetQueueBudget attaches the process-wide queued-byte budget. It must be
// called before the connection starts serving.
func (c *Connection) SetQueueBudget(b *queueBudget) { c.budget = b }

func (c *Connection) Start(readHandler func(*v1.Packet)) {
	go c.readLoop(readHandler)
	go c.writeLoop()
}

// readLoop reads and parses Protobuf packets.
func (c *Connection) readLoop(handler func(*v1.Packet)) {
	defer c.Close()

	for {
		if c.readTimeout > 0 {
			c.wsConn.SetReadDeadline(time.Now().Add(c.readTimeout))
		}

		_, data, err := c.wsConn.ReadMessage()
		if err != nil {
			if websocket.IsCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				// Client-initiated graceful close — no-op
			} else if websocket.IsUnexpectedCloseError(err, websocket.CloseAbnormalClosure) {
				// Abnormal close — connection dropped unexpectedly
			} else {
				// Other read errors (timeout, broken pipe, etc.) — log if needed
			}
			// In all cases the WebSocket connection is no longer usable; exit.
			// The defer c.Close() will clean up resources.
			return
		}

		c.lastActive.Store(time.Now().UnixNano())

		var packet v1.Packet
		if err := proto.Unmarshal(data, &packet); err != nil {
			// Protocol parse error, keep reading to allow client retry
			continue
		}

		if handler != nil {
			handler(&packet)
		}
	}
}

// writeLoop sends pre-marshaled packets to the client.
// Lane priority is control > stream > data: when several lanes hold data, a
// publish ACK cannot sit behind stream deltas, and live token deltas cannot sit
// behind hundreds of queued CMD_NOTIFY_BATCH frames. The nested selects are
// deliberate; a single select over all channels would pick randomly.
// Note: we do NOT defer c.Close() here because readLoop already does it.
// Both loops exiting will trigger Close via readLoop's defer.
func (c *Connection) writeLoop() {
	for {
		if !c.drainPriorityLanes() {
			return
		}

		// Park until any lane or close is ready. If a higher-priority lane
		// became ready while parked, select may still wake on data; re-check
		// control and stream before writing it so priority does not depend on
		// select's random choice.
		select {
		case data := <-c.controlCh:
			if !c.writeFrame(data) {
				return
			}
		case data := <-c.streamCh:
			c.queuedStreamBytes.Add(-int64(len(data)))
			// Hold the process byte budget until the socket write completes:
			// a blocked client still pins this frame in memory.
			ok := c.writeFrame(data)
			c.budget.Release(int64(len(data)))
			if !ok {
				return
			}
		case data := <-c.sendCh:
			c.queuedDataBytes.Add(-int64(len(data)))
			if !c.drainPriorityLanes() {
				c.budget.Release(int64(len(data)))
				return
			}
			// Hold the process byte budget until the socket write completes so
			// slow clients cannot exceed the gateway-wide queue bound.
			ok := c.writeFrame(data)
			c.budget.Release(int64(len(data)))
			if !ok {
				return
			}
		case <-c.closeCh:
			return
		}
	}
}

// drainPriorityLanes writes at most one queued control and one queued stream
// frame. It returns false when the socket is no longer usable. Writing one
// frame per lane per iteration keeps durable data moving even if stream
// producers refill their lane continuously.
func (c *Connection) drainPriorityLanes() bool {
	select {
	case control := <-c.controlCh:
		if !c.writeFrame(control) {
			return false
		}
	default:
	}
	select {
	case stream := <-c.streamCh:
		c.queuedStreamBytes.Add(-int64(len(stream)))
		// The budget covers the in-flight write, not just the queue.
		ok := c.writeFrame(stream)
		c.budget.Release(int64(len(stream)))
		if !ok {
			return false
		}
	default:
	}
	return true
}

// writeFrame writes one binary frame. It returns false when the socket is no
// longer usable, which terminates writeLoop. writeFn is an unexported test
// seam; production connections always write through wsConn.
func (c *Connection) writeFrame(data []byte) bool {
	if c.writeFn != nil {
		return c.writeFn(data) == nil
	}
	if c.wsConn == nil {
		return false
	}
	if c.writeTimeout > 0 {
		_ = c.wsConn.SetWriteDeadline(time.Now().Add(c.writeTimeout))
	}
	if err := c.wsConn.WriteMessage(websocket.BinaryMessage, data); err != nil {
		// Trigger readLoop to exit by closing the underlying conn.
		c.wsConn.Close()
		return false
	}
	if c.writeTimeout > 0 {
		// Clear write deadline after a successful write.
		_ = c.wsConn.SetWriteDeadline(time.Time{})
	}
	return true
}

// Send marshals and sends a packet to the client asynchronously (non-blocking).
// The lane is selected by command: control replies (publish ACK, auth,
// heartbeat, receipts, recall) use controlCh, transient stream events use
// streamCh and notification traffic uses sendCh. Returns ErrSendChannelFull,
// ErrStreamChannelFull or ErrControlChannelFull when the corresponding buffer
// is full.
func (c *Connection) Send(packet *v1.Packet) error {
	data, err := proto.Marshal(packet)
	if err != nil {
		return err
	}
	if isControlCommand(packet.GetCmd()) {
		return c.SendRawBytesControl(data)
	}
	if isStreamCommand(packet.GetCmd()) {
		return c.SendRawBytesStream(data)
	}
	return c.SendRawBytes(data)
}

// SendRawBytes sends pre-marshaled data on the data (notification) lane
// asynchronously (non-blocking). The data is copied before sending to avoid
// modification by the caller. Returns ErrSendChannelFull if the send buffer is
// full.
func (c *Connection) SendRawBytes(data []byte) error {
	if c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}

	// Copy data to prevent caller from modifying it after send
	buf := make([]byte, len(data))
	copy(buf, data)

	return c.sendRawBytesInternal(buf)
}

// SendRawBytesUnsafe sends pre-marshaled data on the data (notification) lane
// without copying. The caller MUST ensure the data is not modified after this
// call.
func (c *Connection) SendRawBytesUnsafe(data []byte) error {
	if c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}
	return c.sendRawBytesInternal(data)
}

// SendRawBytesControl sends pre-marshaled data on the control lane. The data is
// copied before sending to avoid modification by the caller. Control sends
// never block: when the control buffer is full the frame is dropped and
// ErrControlChannelFull is returned.
func (c *Connection) SendRawBytesControl(data []byte) error {
	if c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}

	// Copy data to prevent caller from modifying it after send
	buf := make([]byte, len(data))
	copy(buf, data)

	return c.sendRawBytesControlInternal(buf)
}

// SendRawBytesControlUnsafe sends pre-marshaled data on the control lane
// without copying. The caller MUST ensure the data is not modified after this
// call. Use only for control frames (ACKs, receipts, recalls), never for
// notifications.
func (c *Connection) SendRawBytesControlUnsafe(data []byte) error {
	if c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}
	return c.sendRawBytesControlInternal(data)
}

// SendRawBytesStream sends pre-marshaled data on the stream lane. The data is
// copied before sending to avoid modification by the caller. Stream sends never
// block: when the stream buffer is full the frame is dropped and
// ErrStreamChannelFull is returned.
func (c *Connection) SendRawBytesStream(data []byte) error {
	if c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}

	buf := make([]byte, len(data))
	copy(buf, data)

	return c.sendRawBytesStreamInternal(buf)
}

// SendRawBytesStreamUnsafe sends pre-marshaled data on the stream lane without
// copying. The caller MUST ensure the data is not modified after this call.
func (c *Connection) SendRawBytesStreamUnsafe(data []byte) error {
	if c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}
	return c.sendRawBytesStreamInternal(data)
}

func (c *Connection) sendRawBytesStreamInternal(data []byte) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.enqueueClosed || c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}
	size := int64(len(data))
	if c.queuedStreamBytes.Add(size) > maxQueuedStreamBytes {
		c.queuedStreamBytes.Add(-size)
		c.metrics.IncGatewayStreamDropped()
		return ErrStreamChannelFull
	}
	if !c.budget.Reserve(size) {
		c.queuedStreamBytes.Add(-size)
		c.metrics.IncGatewayStreamDropped()
		return ErrStreamChannelFull
	}
	select {
	case c.streamCh <- data:
		return nil
	case <-c.closeCh:
		c.queuedStreamBytes.Add(-size)
		c.budget.Release(size)
		return ErrConnectionClosed
	default:
		c.queuedStreamBytes.Add(-size)
		c.budget.Release(size)
		c.metrics.IncGatewayStreamDropped()
		return ErrStreamChannelFull
	}
}

func (c *Connection) sendRawBytesInternal(data []byte) error {
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if c.enqueueClosed || c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}
	size := int64(len(data))
	if c.queuedDataBytes.Add(size) > maxQueuedDataBytes {
		c.queuedDataBytes.Add(-size)
		return ErrSendChannelFull
	}
	if !c.budget.Reserve(size) {
		c.queuedDataBytes.Add(-size)
		if c.metrics != nil {
			c.metrics.IncGatewayPushDropped()
		}
		return ErrSendChannelFull
	}
	select {
	case c.sendCh <- data:
		return nil
	case <-c.closeCh:
		c.queuedDataBytes.Add(-size)
		c.budget.Release(size)
		return ErrConnectionClosed
	default:
		c.queuedDataBytes.Add(-size)
		c.budget.Release(size)
		return ErrSendChannelFull
	}
}

// sendRawBytesControlInternal never blocks. A full control lane means the
// writer is stalled on the socket, so waiting here would block the read loop.
// Dropping is safe: clients retry auth/heartbeat and durable messages remain
// pullable.
func (c *Connection) sendRawBytesControlInternal(data []byte) error {
	select {
	case c.controlCh <- data:
		return nil
	case <-c.closeCh:
		return ErrConnectionClosed
	default:
		c.metrics.IncGatewayControlDropped()
		return ErrControlChannelFull
	}
}

// isControlCommand reports whether a server-to-client packet is a low-rate
// control reply that must not be head-of-line blocked by notification traffic.
// The list is a whitelist: new push/notification commands default to the data
// lane so they cannot accidentally fill the small control buffer.
func isControlCommand(cmd v1.Command) bool {
	switch cmd {
	case v1.Command_CMD_PUBLISH, // publish ACK/error (packet carries SendReply/Error)
		v1.Command_CMD_AUTH,         // auth success/error reply
		v1.Command_CMD_HEARTBEAT,    // heartbeat echo
		v1.Command_CMD_SEND_RECEIPT, // publish confirmed by msgworker
		v1.Command_CMD_DELIVERY_RECEIPT,
		v1.Command_CMD_READ_RECEIPT,
		v1.Command_CMD_RECALL: // recall ACK and recall notice
		return true
	default:
		// CMD_NOTIFY_BATCH, CMD_PULL replies and any future bulk push stay on
		// the data lane.
		return false
	}
}

// isStreamCommand reports whether a server-to-client packet is transient
// stream traffic that should use the lossy but low-latency stream lane. Stream
// frames may be dropped when the client is slow; clients recover through the
// run replay API and the final answer still arrives as a durable message.
func isStreamCommand(cmd v1.Command) bool {
	switch cmd {
	case v1.Command_CMD_AGENT_RUN_EVENT_BATCH,
		v1.Command_CMD_BOT_STREAM_EVENT:
		return true
	default:
		return false
	}
}

// SendWithTimeout sends a packet with a timeout on the data lane.
// Control packets are enqueued on the control lane without waiting: dropping
// them immediately is preferable to blocking a connection's read loop, and
// clients can retry auth/heartbeat while durable messages remain pullable.
func (c *Connection) SendWithTimeout(packet *v1.Packet, timeout time.Duration) error {
	data, err := proto.Marshal(packet)
	if err != nil {
		return err
	}
	if isControlCommand(packet.GetCmd()) {
		return c.SendRawBytesControl(data)
	}
	if isStreamCommand(packet.GetCmd()) {
		// Stream traffic must never wait for a slow client; dropping is
		// preferable to blocking a caller on a lossy lane.
		return c.SendRawBytesStream(data)
	}
	return c.SendRawBytesWithTimeout(data, timeout)
}

// SendRawBytesWithTimeout sends pre-marshaled data with a timeout.
// The data is copied before sending to avoid modification by the caller.
func (c *Connection) SendRawBytesWithTimeout(data []byte, timeout time.Duration) error {
	if c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}

	// Copy data to prevent caller from modifying it after send
	buf := make([]byte, len(data))
	copy(buf, data)

	return c.sendRawBytesWithTimeoutInternal(buf, timeout)
}

// SendRawBytesWithTimeoutUnsafe sends pre-marshaled data with a timeout without copying.
// The caller MUST ensure the data is not modified after this call.
func (c *Connection) SendRawBytesWithTimeoutUnsafe(data []byte, timeout time.Duration) error {
	if c.State() == ConnStateClosed {
		return ErrConnectionClosed
	}
	return c.sendRawBytesWithTimeoutInternal(data, timeout)
}

func (c *Connection) sendRawBytesWithTimeoutInternal(data []byte, timeout time.Duration) error {
	c.sendMu.Lock()
	if c.enqueueClosed || c.State() == ConnStateClosed {
		c.sendMu.Unlock()
		return ErrConnectionClosed
	}
	size := int64(len(data))
	if c.queuedDataBytes.Add(size) > maxQueuedDataBytes {
		c.queuedDataBytes.Add(-size)
		c.sendMu.Unlock()
		return ErrSendChannelFull
	}
	if !c.budget.Reserve(size) {
		c.queuedDataBytes.Add(-size)
		c.sendMu.Unlock()
		if c.metrics != nil {
			c.metrics.IncGatewayPushDropped()
		}
		return ErrSendChannelFull
	}
	// The blocking select below must not hold sendMu. Register the reservation
	// as in flight instead; finalizeClose closes closeCh and then waits for
	// in-flight producers before draining, so no reserved frame can land in a
	// channel after the drain.
	c.inflightSends++
	c.sendMu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case c.sendCh <- data:
		c.finishInflightSend()
		return nil
	case <-c.closeCh:
		c.queuedDataBytes.Add(-size)
		c.budget.Release(size)
		c.finishInflightSend()
		return ErrConnectionClosed
	case <-timer.C:
		c.queuedDataBytes.Add(-size)
		c.budget.Release(size)
		c.finishInflightSend()
		return ErrSendChannelFull
	}
}

func (c *Connection) finishInflightSend() {
	c.sendMu.Lock()
	c.inflightSends--
	c.sendCond.Broadcast()
	c.sendMu.Unlock()
}

// SendCloseFrame writes a WebSocket close control frame without touching the
// data/control queues. WriteControl is the only write method that gorilla
// allows to run concurrently with the write loop, so this is safe while
// writeLoop is still draining frames.
func (c *Connection) SendCloseFrame(code int, reason string) {
	if c == nil {
		return
	}
	c.closeFrameOnce.Do(func() {
		data := websocket.FormatCloseMessage(code, reason)
		if c.writeControlFn != nil {
			_ = c.writeControlFn(websocket.CloseMessage, data)
			return
		}
		if c.wsConn == nil {
			return
		}
		var deadline time.Time
		if c.writeTimeout > 0 {
			deadline = time.Now().Add(c.writeTimeout)
		}
		_ = c.wsConn.WriteControl(websocket.CloseMessage, data, deadline)
	})
}

// CloseWithReason sends a close frame and then closes the socket. It is the
// graceful counterpart to Close for paths that want the client to observe a
// specific WebSocket close code.
func (c *Connection) CloseWithReason(code int, reason string) {
	c.SendCloseFrame(code, reason)
	c.Close()
}

// CloseGracefully sends a Going Away close frame and closes the socket.
func (c *Connection) CloseGracefully() {
	c.CloseWithReason(websocket.CloseGoingAway, "server shutting down")
}

// Close closes the connection and cleans up resources.
// Safe to call multiple times; only the first call takes effect. The state
// transition is serialized with Manager.Add/SetAuthed so a connection cannot
// be registered after it has already been closed.
func (c *Connection) Close() {
	c.lifecycleMu.Lock()
	if c.state.Load() == int32(ConnStateClosed) {
		c.lifecycleMu.Unlock()
		return
	}
	c.state.Store(int32(ConnStateClosed))
	c.stopAuthTimerLocked()
	c.lifecycleMu.Unlock()

	c.finalizeClose()
}

// finalizeClose releases the socket and notifies the owner exactly once. The
// caller must have won the state transition under lifecycleMu.
func (c *Connection) finalizeClose() {
	if c.wsConn != nil {
		c.wsConn.Close()
	}
	// Stop new data/stream producers, then drain what they already enqueued.
	// Holding sendMu while closed/draining prevents the reserve-then-enqueue
	// race that would otherwise leak queued-byte budget after close.
	c.sendMu.Lock()
	c.enqueueClosed = true
	close(c.closeCh)
	for c.inflightSends > 0 {
		c.sendCond.Wait()
	}
	for {
		select {
		case data := <-c.sendCh:
			c.queuedDataBytes.Add(-int64(len(data)))
			c.budget.Release(int64(len(data)))
			continue
		default:
		}
		break
	}
	for {
		select {
		case data := <-c.streamCh:
			c.queuedStreamBytes.Add(-int64(len(data)))
			c.budget.Release(int64(len(data)))
			continue
		default:
		}
		break
	}
	c.sendMu.Unlock()
	if c.onClose != nil {
		c.onClose(c)
	}
}

// State returns the current connection state.
func (c *Connection) State() ConnState {
	return ConnState(c.state.Load())
}

// StartAuthTimer closes an unauthenticated connection after d. The timer is
// cancelled by SetAuthed or Close under the same lifecycle lock, so an auth
// that wins the race is never closed by a stale timeout. A non-positive
// duration disables the timer.
func (c *Connection) StartAuthTimer(d time.Duration, onTimeout func()) {
	if c == nil || d <= 0 || onTimeout == nil {
		return
	}
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.state.Load() != int32(ConnStateConnected) {
		return
	}
	c.stopAuthTimerLocked()
	c.authTimer = time.AfterFunc(d, onTimeout)
}

// FailIfUnauthenticated transitions a still-unauthenticated connection to
// closed, writes the given close frame and runs normal cleanup. It returns
// false when the connection authenticated or closed first; the caller should
// then not count an admission rejection.
func (c *Connection) FailIfUnauthenticated(code int, reason string) bool {
	if c == nil {
		return false
	}
	c.lifecycleMu.Lock()
	if c.state.Load() != int32(ConnStateConnected) {
		c.lifecycleMu.Unlock()
		return false
	}
	c.state.Store(int32(ConnStateClosed))
	c.stopAuthTimerLocked()
	c.lifecycleMu.Unlock()

	c.SendCloseFrame(code, reason)
	c.finalizeClose()
	return true
}

func (c *Connection) stopAuthTimerLocked() {
	if c.authTimer != nil {
		c.authTimer.Stop()
		c.authTimer = nil
	}
}

// SetAuthed marks the connection as authenticated. It returns false when the
// connection already closed (for example an auth timeout fired first); callers
// must not register or acknowledge such a connection.
func (c *Connection) SetAuthed(userID int64, deviceID string) bool {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.state.Load() != int32(ConnStateConnected) {
		return false
	}
	c.stopAuthTimerLocked()
	c.userID = userID
	c.deviceID = deviceID
	c.state.Store(int32(ConnStateAuthed))
	return true
}

// UserID returns the associated user ID (0 if not authenticated).
func (c *Connection) UserID() int64 {
	c.lifecycleMu.RLock()
	defer c.lifecycleMu.RUnlock()
	return c.userID
}

// DeviceID returns the device identifier.
func (c *Connection) DeviceID() string {
	c.lifecycleMu.RLock()
	defer c.lifecycleMu.RUnlock()
	return c.deviceID
}

// ConnID returns the unique connection ID.
func (c *Connection) ConnID() string {
	return c.connID
}

// IsIdle checks if the connection has been inactive for the specified duration.
// MarkTopic records that this connection successfully received a notify for a
// group topic. The set is bounded; clearing it on overflow is safer than
// unbounded per-connection memory and only loses receipt dedup for old topics.
func (c *Connection) MarkTopic(topic string) {
	if c == nil || !strings.HasPrefix(topic, "grp_") {
		return
	}
	c.recentTopicsMu.Lock()
	if c.recentTopics == nil {
		c.recentTopics = make(map[string]struct{}, 16)
	}
	if len(c.recentTopics) >= 256 {
		clear(c.recentTopics)
	}
	c.recentTopics[topic] = struct{}{}
	c.recentTopicsMu.Unlock()
}

// KnowsTopic reports whether this socket received a notify for the group topic
// during its lifetime.
func (c *Connection) KnowsTopic(topic string) bool {
	if c == nil {
		return false
	}
	c.recentTopicsMu.RLock()
	_, ok := c.recentTopics[topic]
	c.recentTopicsMu.RUnlock()
	return ok
}

// MarkPushedMessages records that this socket was sent an ordered group notify
// batch. The highest topic_seq becomes the ACK/read-receipt high-water mark and
// the canonical msg_ids are retained for receipts. Callers invoke it before
// enqueueing the frame so a client that reacts instantly can never ACK a seq
// the gateway has not recorded yet. Marking before an enqueue that later fails
// is harmless: the client never observes that seq and cannot ACK it.
func (c *Connection) MarkPushedMessages(topic string, msgs []*v1.MessagePush) {
	if c == nil || topic == "" || len(msgs) == 0 || !strings.HasPrefix(topic, "grp_") {
		return
	}
	c.MarkTopic(topic)

	c.pushedMu.Lock()
	defer c.pushedMu.Unlock()
	if c.pushedTopics == nil {
		c.pushedTopics = make(map[string]*pushedTopicState, 16)
	}
	state := c.pushedTopics[topic]
	if state == nil {
		if len(c.pushedTopics) >= maxTrackedPushedTopics {
			clear(c.pushedTopics)
		}
		state = &pushedTopicState{msgIDs: make(map[uint64]int64, len(msgs))}
		c.pushedTopics[topic] = state
	}
	for _, msg := range msgs {
		if msg == nil || msg.GetTopicSeq() == 0 {
			continue
		}
		seq := msg.GetTopicSeq()
		if seq > state.maxSeq {
			state.maxSeq = seq
		}
		if id := msg.GetMsgId(); id != 0 {
			state.msgIDs[seq] = id
		}
	}
	c.trimPushedLocked(state)
}

// MarkKnownSeq advances the high-water mark for a group topic after a pull.
// Pulled messages are durable and readable by the client even though they were
// not pushed, so a subsequent read receipt for them is legitimate.
func (c *Connection) MarkKnownSeq(topic string, seq uint64) {
	if c == nil || topic == "" || seq == 0 || !strings.HasPrefix(topic, "grp_") {
		return
	}
	c.MarkTopic(topic)

	c.pushedMu.Lock()
	defer c.pushedMu.Unlock()
	if c.pushedTopics == nil {
		c.pushedTopics = make(map[string]*pushedTopicState, 16)
	}
	state := c.pushedTopics[topic]
	if state == nil {
		if len(c.pushedTopics) >= maxTrackedPushedTopics {
			clear(c.pushedTopics)
		}
		state = &pushedTopicState{msgIDs: make(map[uint64]int64)}
		c.pushedTopics[topic] = state
	}
	if seq > state.maxSeq {
		state.maxSeq = seq
	}
}

// trimPushedLocked keeps the canonical msg_id window bounded. Older ids are
// dropped; a later ACK for such a seq still updates delivery state but skips
// the receipt rather than trusting the client's msg_id.
func (c *Connection) trimPushedLocked(state *pushedTopicState) {
	if len(state.msgIDs) <= maxTrackedPushedSeqs {
		return
	}
	floor := uint64(0)
	if state.maxSeq > maxTrackedPushedSeqs {
		floor = state.maxSeq - maxTrackedPushedSeqs
	}
	for seq := range state.msgIDs {
		if seq <= floor {
			delete(state.msgIDs, seq)
		}
	}
	if len(state.msgIDs) > maxTrackedPushedSeqs*2 {
		clear(state.msgIDs)
	}
}

// IsKnownPushedSeq reports whether seq is within the highest group topic_seq
// this socket has been sent (or pulled). seq 0 is never plausible.
func (c *Connection) IsKnownPushedSeq(topic string, seq uint64) bool {
	if c == nil || seq == 0 {
		return false
	}
	c.pushedMu.RLock()
	defer c.pushedMu.RUnlock()
	state := c.pushedTopics[topic]
	return state != nil && seq <= state.maxSeq
}

// PushedMsgID returns the canonical msg_id observed for a pushed group seq.
func (c *Connection) PushedMsgID(topic string, seq uint64) (int64, bool) {
	if c == nil || seq == 0 {
		return 0, false
	}
	c.pushedMu.RLock()
	defer c.pushedMu.RUnlock()
	state := c.pushedTopics[topic]
	if state == nil {
		return 0, false
	}
	id, ok := state.msgIDs[seq]
	return id, ok && id != 0
}

func (c *Connection) IsIdle(timeout time.Duration) bool {
	last := time.Unix(0, c.lastActive.Load())
	return time.Since(last) > timeout
}

// RefreshActivity refreshes the last active time.
func (c *Connection) RefreshActivity() {
	c.lastActive.Store(time.Now().UnixNano())
}

// ShouldRefreshSession coalesces Redis session TTL refreshes. Heartbeats can
// arrive far more often than the session TTL needs to move; only one refresh
// per interval is necessary.
func (c *Connection) ShouldRefreshSession(interval time.Duration) bool {
	if c == nil || interval <= 0 {
		return true
	}
	now := time.Now().UnixNano()
	last := c.lastSessionRefresh.Load()
	if last != 0 && now-last < int64(interval) {
		return false
	}
	return c.lastSessionRefresh.CompareAndSwap(last, now)
}
