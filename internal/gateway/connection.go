package gateway

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"
	v1 "nonoka-im/api/im/v1"
	"nonoka-im/internal/metrics"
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
	maxQueuedDataBytes = 4 << 20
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
)

// sendLane selects which per-connection queue a frame is written to.
type sendLane uint8

const (
	sendLaneData sendLane = iota
	sendLaneControl
)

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
	// controlCh carries low-rate control replies (publish ACKs, auth,
	// heartbeat, receipts, recall). writeLoop drains it before sendCh so a
	// saturated notification lane cannot head-of-line block control packets.
	controlCh chan []byte

	// writeFn is an unexported test seam. Production connections write
	// through wsConn; nil means use the real websocket.
	writeFn func(data []byte) error
	// writeControlFn is an unexported test seam for WriteControl (close
	// frames). Gorilla permits WriteControl concurrently with the write loop.
	writeControlFn func(messageType int, data []byte) error

	metrics *metrics.Metrics

	closeCh chan struct{}
	// closeFrameOnce ensures a shutdown path and a racing Close never emit
	// duplicate close control frames.
	closeFrameOnce sync.Once

	// lifecycleMu serializes auth/register against Close. Without it, a
	// connection that closes between SetAuthed and Manager.Add can be inserted
	// into the manager after cleanup and leak forever.
	lifecycleMu sync.RWMutex

	lastActive atomic.Int64 // UnixNano for atomic access (#28)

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
		closeCh:      make(chan struct{}),
		onClose:      onClose,
		readTimeout:  readTimeout,
		writeTimeout: writeTimeout,
	}
	if len(m) > 0 {
		c.metrics = m[0]
	}
	c.lastActive.Store(time.Now().UnixNano())
	c.state.Store(int32(ConnStateConnected))
	return c
}

// Start starts the read and write goroutines.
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
// Control frames have priority over notification frames: when both lanes hold
// data the control lane is drained first, so a publish ACK cannot sit behind
// hundreds of queued CMD_NOTIFY_BATCH frames. The nested select is deliberate; a
// single select over both channels would pick randomly.
// Note: we do NOT defer c.Close() here because readLoop already does it.
// Both loops exiting will trigger Close via readLoop's defer.
func (c *Connection) writeLoop() {
	for {
		// Fast path: drain a queued control frame before considering data.
		select {
		case data := <-c.controlCh:
			if !c.writeFrame(data) {
				return
			}
			continue
		default:
		}

		// Park until either lane or close is ready. If both lanes became ready
		// while parked, select may wake on data; re-check control before
		// writing it so priority does not depend on select's random choice.
		select {
		case data := <-c.controlCh:
			if !c.writeFrame(data) {
				return
			}
		case data := <-c.sendCh:
			c.queuedDataBytes.Add(-int64(len(data)))
			select {
			case control := <-c.controlCh:
				if !c.writeFrame(control) {
					return
				}
			default:
			}
			if !c.writeFrame(data) {
				return
			}
		case <-c.closeCh:
			return
		}
	}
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
// heartbeat, receipts, recall) use controlCh and notification traffic uses
// sendCh. Returns ErrSendChannelFull or ErrControlChannelFull when the
// corresponding buffer is full.
func (c *Connection) Send(packet *v1.Packet) error {
	data, err := proto.Marshal(packet)
	if err != nil {
		return err
	}
	if isControlCommand(packet.GetCmd()) {
		return c.SendRawBytesControl(data)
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

func (c *Connection) sendRawBytesInternal(data []byte) error {
	size := int64(len(data))
	if c.queuedDataBytes.Add(size) > maxQueuedDataBytes {
		c.queuedDataBytes.Add(-size)
		return ErrSendChannelFull
	}
	select {
	case c.sendCh <- data:
		return nil
	case <-c.closeCh:
		c.queuedDataBytes.Add(-size)
		return ErrConnectionClosed
	default:
		c.queuedDataBytes.Add(-size)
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
		// CMD_NOTIFY_BATCH, CMD_AGENT_RUN_EVENT, CMD_BOT_STREAM_EVENT,
		// CMD_PULL replies and any future bulk push stay on the data lane.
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
	size := int64(len(data))
	if c.queuedDataBytes.Add(size) > maxQueuedDataBytes {
		c.queuedDataBytes.Add(-size)
		return ErrSendChannelFull
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case c.sendCh <- data:
		return nil
	case <-c.closeCh:
		c.queuedDataBytes.Add(-size)
		return ErrConnectionClosed
	case <-timer.C:
		c.queuedDataBytes.Add(-size)
		return ErrSendChannelFull
	}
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
	c.lifecycleMu.Unlock()

	if c.wsConn != nil {
		c.wsConn.Close()
	}
	close(c.closeCh)
	if c.onClose != nil {
		c.onClose(c)
	}
}

// State returns the current connection state.
func (c *Connection) State() ConnState {
	return ConnState(c.state.Load())
}

// SetAuthed marks the connection as authenticated. It is a no-op if the
// connection has already been closed.
func (c *Connection) SetAuthed(userID int64, deviceID string) {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.state.Load() != int32(ConnStateConnected) {
		return
	}
	c.userID = userID
	c.deviceID = deviceID
	c.state.Store(int32(ConnStateAuthed))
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
func (c *Connection) IsIdle(timeout time.Duration) bool {
	last := time.Unix(0, c.lastActive.Load())
	return time.Since(last) > timeout
}

// RefreshActivity refreshes the last active time.
func (c *Connection) RefreshActivity() {
	c.lastActive.Store(time.Now().UnixNano())
}
