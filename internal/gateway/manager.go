package gateway

import (
	"sync"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
	"google.golang.org/protobuf/proto"
)

const shardCount = 32

// connShard holds a subset of connections, protected by its own RWMutex.
// This design reduces lock contention compared to a single sync.Map.
type connShard struct {
	mu    sync.RWMutex
	conns map[string]*Connection        // connID -> Connection
	users map[int64]map[string]struct{} // userID -> set of connIDs
}

func newConnShard() *connShard {
	return &connShard{
		conns: make(map[string]*Connection),
		users: make(map[int64]map[string]struct{}),
	}
}

// Manager manages all active WebSocket connections using sharded maps.
// It supports multi-device login: one user can have multiple connections.
type Manager struct {
	shards  [shardCount]*connShard
	metrics *metrics.Metrics
	log     *log.Helper
}

// NewManager creates a new connection manager.
func NewManager(logger log.Logger, m ...*metrics.Metrics) *Manager {
	mgr := &Manager{
		log: log.NewHelper(logger),
	}
	if len(m) > 0 {
		mgr.metrics = m[0]
	}
	for i := range shardCount {
		mgr.shards[i] = newConnShard()
	}
	return mgr
}

func (m *Manager) getShard(userID int64) *connShard {
	if userID == 0 {
		return m.shards[0]
	}
	// Use FNV-1a hash for better distribution than simple modulo
	h := uint32(2166136261)
	uid := uint64(userID)
	for range 8 {
		h ^= uint32(uid & 0xFF)
		h *= 16777619
		uid >>= 8
	}
	return m.shards[h%shardCount]
}

// Add registers a connection to the manager and returns older connections for
// the same user and device. The caller should close the returned connections
// after publishing the new distributed session, so an old connection cannot
// remove its replacement from Redis during cleanup.
func (m *Manager) Add(c *Connection) []*Connection {
	// Serialize registration against Close. Holding the lifecycle write lock
	// while inserting prevents the close-after-SetAuthed/before-Add race from
	// leaving a closed connection in the manager forever.
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.state.Load() == int32(ConnStateClosed) {
		return nil
	}
	userID, deviceID := c.userID, c.deviceID
	if userID == 0 {
		return nil
	}

	shard := m.getShard(userID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	var replaced []*Connection
	if userConns := shard.users[userID]; userConns != nil {
		for connID := range userConns {
			old := shard.conns[connID]
			if old == nil || old.ConnID() == c.ConnID() {
				continue
			}
			if old.DeviceID() == deviceID {
				replaced = append(replaced, old)
			}
		}
	}

	shard.conns[c.ConnID()] = c
	if shard.users[userID] == nil {
		shard.users[userID] = make(map[string]struct{})
	}
	shard.users[userID][c.ConnID()] = struct{}{}

	m.metrics.IncConnectionsTotal()
	m.metrics.AddActiveConnections(1)
	m.log.Infof("connection added: user_id=%d conn_id=%s device_id=%s", userID, c.ConnID(), deviceID)
	return replaced
}

// Remove removes a connection from the manager.
func (m *Manager) Remove(c *Connection) {
	userID := c.UserID()
	shard := m.getShard(userID)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	// A connection can close between SetAuthed and Add. In that case it was
	// never registered; do not decrement the active-connection metric or
	// touch another connection that may have reused the id.
	existing, ok := shard.conns[c.ConnID()]
	if !ok || existing != c {
		return
	}
	delete(shard.conns, c.ConnID())

	if userID != 0 {
		if userConns, ok := shard.users[userID]; ok {
			delete(userConns, c.ConnID())
			if len(userConns) == 0 {
				delete(shard.users, userID)
			}
		}
	}

	m.metrics.AddActiveConnections(-1)
	m.log.Infof("connection removed: user_id=%d conn_id=%s", c.UserID(), c.ConnID())
}

// Get returns a single connection by user ID.
// If multiple devices are online, returns any one of them.
func (m *Manager) Get(userID int64) *Connection {
	shard := m.getShard(userID)
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	if userConns, ok := shard.users[userID]; ok {
		for connID := range userConns {
			if c, ok := shard.conns[connID]; ok {
				return c
			}
		}
	}
	return nil
}

// GetAll returns all connections of a user.
func (m *Manager) GetAll(userID int64) []*Connection {
	shard := m.getShard(userID)
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	userConns, ok := shard.users[userID]
	if !ok || len(userConns) == 0 {
		return nil
	}

	result := make([]*Connection, 0, len(userConns))
	for connID := range userConns {
		if c, ok := shard.conns[connID]; ok {
			result = append(result, c)
		}
	}
	return result
}

// BroadcastToUser sends a packet to all devices of a user.
// It pre-serializes the packet once and copies the bytes for each connection,
// avoiding N repeated protobuf marshals. Control packets (receipts, recalls,
// ACKs) are routed to the control lane; notification traffic uses the data
// lane.
func (m *Manager) BroadcastToUser(userID int64, packet *v1.Packet) int {
	data, err := proto.Marshal(packet)
	if err != nil {
		m.log.Warnf("marshal packet for broadcast failed: %v", err)
		return 0
	}
	if isControlCommand(packet.GetCmd()) {
		return m.broadcastToUserRaw(userID, data, sendLaneControl)
	}
	if isStreamCommand(packet.GetCmd()) {
		return m.broadcastToUserRaw(userID, data, sendLaneStream)
	}
	return m.broadcastToUserRaw(userID, data, sendLaneData)
}

// BroadcastToUserRaw sends pre-marshaled data to all devices of a user on the
// data lane. The caller must ensure data is not modified after this call.
func (m *Manager) BroadcastToUserRaw(userID int64, data []byte) int {
	return m.broadcastToUserRaw(userID, data, sendLaneData)
}

// BroadcastToUserRawControl sends pre-marshaled control data (ACK/receipt/
// recall frames) to all devices of a user on the control lane. The caller must
// ensure data is not modified after this call and must not pass notification
// frames.
func (m *Manager) BroadcastToUserRawControl(userID int64, data []byte) int {
	return m.broadcastToUserRaw(userID, data, sendLaneControl)
}

// BroadcastToUserRawStream sends pre-marshaled transient stream data (agent run
// event batches, bot stream events) to all devices of a user on the stream lane.
// The caller must ensure data is not modified after this call and must not pass
// durable notification frames.
func (m *Manager) BroadcastToUserRawStream(userID int64, data []byte) int {
	return m.broadcastToUserRaw(userID, data, sendLaneStream)
}

func (m *Manager) broadcastToUserRaw(userID int64, data []byte, lane sendLane) int {
	start := time.Now()
	conns := m.GetAll(userID)
	if len(conns) == 0 {
		return 0
	}

	sent := 0
	for _, c := range conns {
		// data is immutable during this call, skip per-connection copy. The
		// send is non-blocking: a slow client must not make every other user on
		// this gateway wait, and durable messages are recoverable via pull.
		var err error
		switch lane {
		case sendLaneControl:
			err = c.SendRawBytesControlUnsafe(data)
		case sendLaneStream:
			err = c.SendRawBytesStreamUnsafe(data)
		default:
			err = c.SendRawBytesUnsafe(data)
		}
		if err != nil {
			switch err {
			case ErrSendChannelFull:
				m.metrics.IncGatewayPushDropped()
				m.log.Debugf("broadcast to conn %s dropped: send queue full", c.ConnID())
			case ErrStreamChannelFull:
				// The connection already incremented the stream-drop counter.
				m.log.Debugf("broadcast stream to conn %s dropped: stream queue full", c.ConnID())
			case ErrControlChannelFull:
				// The connection already incremented the control-drop counter;
				// keep this at debug level to avoid a log storm on slow clients.
				m.log.Debugf("broadcast control to conn %s dropped: control queue full", c.ConnID())
			default:
				m.log.Warnf("broadcast to conn %s failed: %v", c.ConnID(), err)
			}
			continue
		}
		sent++
	}

	m.metrics.ObservePushLatency(time.Since(start).Seconds())
	m.metrics.AddMessagesPushed(float64(sent))
	return sent
}

// CloseByConnID closes a local connection by id. It is used by the session
// replacement subscriber so a same-device login on another gateway cannot
// leave this socket alive as a ghost writer.
func (m *Manager) CloseByConnID(connID string) bool {
	if connID == "" {
		return false
	}
	for i := range shardCount {
		shard := m.shards[i]
		shard.mu.RLock()
		c := shard.conns[connID]
		shard.mu.RUnlock()
		if c != nil {
			m.log.Infof("closing replaced connection: conn_id=%s user_id=%d", c.ConnID(), c.UserID())
			c.Close()
			return true
		}
	}
	return false
}

// Range iterates over all connections.
// It copies the connection pointers under each shard's read lock before calling f,
// so f can safely trigger Add/Remove without causing map iteration races.
func (m *Manager) Range(f func(c *Connection) bool) {
	for i := range shardCount {
		shard := m.shards[i]
		shard.mu.RLock()
		conns := make([]*Connection, 0, len(shard.conns))
		for _, c := range shard.conns {
			conns = append(conns, c)
		}
		shard.mu.RUnlock()

		for _, c := range conns {
			if !f(c) {
				return
			}
		}
	}
}

// Count returns the total number of active connections.
func (m *Manager) Count() int {
	count := 0
	for i := range shardCount {
		shard := m.shards[i]
		shard.mu.RLock()
		count += len(shard.conns)
		shard.mu.RUnlock()
	}
	return count
}

// UserCount returns the number of online users.
func (m *Manager) UserCount() int {
	count := 0
	for i := range shardCount {
		shard := m.shards[i]
		shard.mu.RLock()
		count += len(shard.users)
		shard.mu.RUnlock()
	}
	return count
}
