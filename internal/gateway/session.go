package gateway

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/gatewayregistry"

	"github.com/redis/go-redis/v9"
)

const (
	// SessionChangeChannel is the Redis Pub/Sub channel used to broadcast
	// session registration/unregistration events.
	SessionChangeChannel = gatewayregistry.SessionChangeChannel
)

// SessionChangeEvent describes a change in the distributed session index.
type SessionChangeEvent struct {
	UserID    int64  `json:"user_id"`
	DeviceID  string `json:"device_id"`
	Action    string `json:"action"` // "set", "del", "expire"
	NodeID    string `json:"node_id"`
	OldNodeID string `json:"old_node_id,omitempty"`
	OldConnID string `json:"old_conn_id,omitempty"`
	NewConnID string `json:"new_conn_id,omitempty"`
	At        int64  `json:"at"`
}

// publishSessionChange publishes a session change event to Redis Pub/Sub.
// Errors are logged but not returned: this is a best-effort cache invalidation
// mechanism and should not block the hot path.
func (s *SessionManager) publishSessionChange(ctx context.Context, userID int64, deviceID, action, oldNodeID, oldConnID, newConnID string) {
	if s.redis == nil {
		return
	}
	event := SessionChangeEvent{
		UserID:    userID,
		DeviceID:  deviceID,
		Action:    action,
		NodeID:    s.nodeID,
		OldNodeID: oldNodeID,
		OldConnID: oldConnID,
		NewConnID: newConnID,
		At:        time.Now().Unix(),
	}
	data, err := json.Marshal(event)
	if err != nil {
		return
	}
	_ = s.redis.Publish(ctx, SessionChangeChannel, data)
}

// StartReplacementSubscriber closes local sockets that a same-device auth on
// another gateway has replaced. The event only carries the old conn id, so a
// gateway never closes the new connection that won the race.
func (s *SessionManager) StartReplacementSubscriber(ctx context.Context, closeLocal func(connID string) bool) {
	if s == nil || s.redis == nil || closeLocal == nil {
		return
	}
	pubsub := s.redis.Subscribe(ctx, SessionChangeChannel)
	defer pubsub.Close()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-pubsub.Channel():
			if !ok {
				return
			}
			var event SessionChangeEvent
			if err := json.Unmarshal([]byte(msg.Payload), &event); err != nil {
				continue
			}
			if event.Action != "set" || event.OldConnID == "" || event.OldConnID == event.NewConnID {
				continue
			}
			// Older publishers put the whole "node|conn" session value in
			// old_conn_id. Normalize both formats to a bare connection id.
			legacyNodeID, oldConnID := splitSessionValue(event.OldConnID)
			oldNodeID := event.OldNodeID
			if oldNodeID == "" {
				oldNodeID = legacyNodeID
			}
			if oldConnID == "" {
				oldConnID = event.OldConnID
			}
			if oldConnID == "" || oldConnID == event.NewConnID {
				continue
			}
			// Only the gateway that owned the old socket needs to close it.
			if oldNodeID != "" && oldNodeID != s.nodeID {
				continue
			}
			closeLocal(oldConnID)
		}
	}
}

// SessionManager manages distributed session index using Redis.
// It tracks which gateway node each user is connected to.
type SessionManager struct {
	redis redis.UniversalClient
	// nodeID is the unique identifier of this gateway node.
	nodeID string
}

// NewSessionManager creates a new session manager.
func NewSessionManager(redis redis.UniversalClient, nodeID string) *SessionManager {
	return &SessionManager{
		redis:  redis,
		nodeID: nodeID,
	}
}

// userSessionKey returns the Redis key for a user's session.
func (s *SessionManager) userSessionKey(userID int64) string {
	return gatewayregistry.SessionKey(userID)
}

// deviceSessionKey returns the Redis key for a user's device session index.
func (s *SessionManager) deviceSessionKey(userID int64) string {
	return gatewayregistry.DeviceSessionKey(userID)
}

// ReserveDevice atomically claims one device slot in the shared per-user
// session hash. Re-authenticating a device that already holds a slot is always
// allowed; a new device is rejected when the hash already holds maxDevices
// entries. The hash TTL is refreshed on every successful reservation so an
// abandoned connection cannot pin a slot past the heartbeat window.
//
// The check and the write run in one Lua script, so concurrent auth requests
// from multiple gateways cannot race past the cap. A Redis outage is returned
// to the caller, which fails open: availability of the IM service is more
// important than a best-effort admission check.
func (s *SessionManager) ReserveDevice(ctx context.Context, userID int64, deviceID, connID string, ttl time.Duration, maxDevices int) (bool, error) {
	if s == nil || s.redis == nil || userID <= 0 || deviceID == "" || maxDevices <= 0 {
		return true, nil
	}
	seconds := int64(ttl / time.Second)
	if seconds < 1 {
		seconds = 1
	}
	const reserveDeviceScript = `
		local device_key = KEYS[1]
		local device_id = ARGV[1]
		local value = ARGV[2]
		local ttl_seconds = tonumber(ARGV[3])
		local max_devices = tonumber(ARGV[4])

		-- A reconnecting device keeps its slot even when the cap is full.
		if redis.call("hexists", device_key, device_id) == 0 then
			if redis.call("hlen", device_key) >= max_devices then
				return 0
			end
		end
		redis.call("hset", device_key, device_id, value)
		redis.call("expire", device_key, ttl_seconds)
		return 1
	`
	allowed, err := s.redis.Eval(ctx, reserveDeviceScript, []string{s.deviceSessionKey(userID)},
		deviceID, sessionValue(s.nodeID, connID), seconds, maxDevices).Int()
	if err != nil {
		return false, err
	}
	return allowed == 1, nil
}

// SetSession registers a user's session to this node with TTL and returns the
// connection id previously registered for the same device (if any).
func (s *SessionManager) SetSession(ctx context.Context, userID int64, deviceID, connID string, ttl time.Duration) (string, error) {
	key := s.userSessionKey(userID)
	deviceKey := s.deviceSessionKey(userID)
	ttlMillis := ttl.Milliseconds()
	if ttlMillis < 1000 {
		ttlMillis = 1000
	}
	const setSessionScript = `
		local old = redis.call('hget', KEYS[2], ARGV[2]) or ''
		redis.call('set', KEYS[1], ARGV[1], 'PX', ARGV[4])
		redis.call('hset', KEYS[2], ARGV[2], ARGV[3])
		redis.call('pexpire', KEYS[2], ARGV[4])
		return old
	`
	old, err := s.redis.Eval(ctx, setSessionScript, []string{key, deviceKey},
		s.nodeID, deviceID, sessionValue(s.nodeID, connID), ttlMillis).Text()
	if err != nil {
		return "", err
	}
	oldNodeID, oldConnID := splitSessionValue(old)
	s.publishSessionChange(ctx, userID, deviceID, "set", oldNodeID, oldConnID, connID)
	return oldConnID, nil
}

// splitSessionValue accepts both the current node|connection format and legacy
// node-only values. Legacy values yield an empty connection id.
func splitSessionValue(value string) (nodeID, connID string) {
	nodeID, connID, _ = strings.Cut(value, "|")
	return nodeID, connID
}

// GetSession returns the node ID where the user is connected.
func (s *SessionManager) GetSession(ctx context.Context, userID int64) (string, error) {
	key := s.userSessionKey(userID)
	return s.redis.Get(ctx, key).Result()
}

// GetDevices returns all devices of a user and their node IDs.
func (s *SessionManager) GetDevices(ctx context.Context, userID int64) (map[string]string, error) {
	deviceKey := s.deviceSessionKey(userID)
	return s.redis.HGetAll(ctx, deviceKey).Result()
}

// DelSession removes a user's session if it belongs to this node.
func (s *SessionManager) DelSession(ctx context.Context, userID int64, deviceID, connID string) error {
	userKey := s.userSessionKey(userID)
	deviceKey := s.deviceSessionKey(userID)

	// Use Lua script to ensure we only delete if the session belongs to this node
	const delSessionScript = `
		local user_key = KEYS[1]
		local device_key = KEYS[2]
		local node_id = ARGV[1]
		local device_id = ARGV[2]
		local expected = ARGV[3]

		-- An older socket for the same device must never remove its replacement.
		if redis.call("hget", device_key, device_id) ~= expected then
			return 0
		end
		redis.call("hdel", device_key, device_id)

		-- Check if user session belongs to this node
		local current = redis.call("get", user_key)
		if current == node_id then
			-- Check if there are other devices on this node
			local devices = redis.call("hgetall", device_key)
			local has_local = false
			for i = 2, #devices, 2 do
				if devices[i] == node_id or string.sub(devices[i], 1, string.len(node_id) + 1) == node_id .. "|" then
					has_local = true
					break
				end
			end
			if not has_local then
				redis.call("del", user_key)
			end
		end
		return 1
	`

	deleted, err := s.redis.Eval(ctx, delSessionScript, []string{userKey, deviceKey}, s.nodeID, deviceID, sessionValue(s.nodeID, connID)).Int()
	if err == redis.Nil {
		return nil
	}
	if err == nil && deleted == 1 {
		s.publishSessionChange(ctx, userID, deviceID, "del", s.nodeID, connID, "")
	}
	return err
}

// ExpireSession refreshes the TTL of a user's session.
// Expiration does not change the routing mapping, so it does not publish a
// session change event; subscribers rely on TTL for cache entries anyway.
func (s *SessionManager) ExpireSession(ctx context.Context, userID int64, deviceID, connID string, ttl time.Duration) error {
	userKey := s.userSessionKey(userID)
	deviceKey := s.deviceSessionKey(userID)
	const expireSessionScript = `
		if redis.call("hget", KEYS[2], ARGV[1]) ~= ARGV[2] then
			return 0
		end
		redis.call("expire", KEYS[1], ARGV[3])
		redis.call("expire", KEYS[2], ARGV[3])
		return 1
	`
	seconds := int64(ttl / time.Second)
	if seconds < 1 {
		seconds = 1
	}
	return s.redis.Eval(ctx, expireSessionScript, []string{userKey, deviceKey}, deviceID, sessionValue(s.nodeID, connID), seconds).Err()
}

// IsOnline checks if a user is online.
func (s *SessionManager) IsOnline(ctx context.Context, userID int64) bool {
	_, err := s.GetSession(ctx, userID)
	return err == nil
}

// IsUserOnline reports whether at least one device is routed to a gateway whose
// registry heartbeat is still alive. Stale session hashes therefore do not make
// a user appear online after a gateway crash.
func (s *SessionManager) IsUserOnline(ctx context.Context, userID int64, nodeTTL time.Duration) (bool, error) {
	devices, err := s.GetDevices(ctx, userID)
	if err != nil {
		return false, err
	}
	if len(devices) == 0 {
		return false, nil
	}
	nodes, err := GetAliveNodes(ctx, s.redis, nodeTTL)
	if err != nil {
		return false, err
	}
	alive := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		alive[node.NodeID] = struct{}{}
	}
	for _, value := range devices {
		if _, ok := alive[sessionNodeID(value)]; ok {
			return true, nil
		}
	}
	return false, nil
}

func sessionValue(nodeID, connID string) string {
	return gatewayregistry.SessionValue(nodeID, connID)
}

// sessionNodeID accepts both the current node|connection format and legacy
// node-only values so rolling upgrades do not interrupt message routing.
func sessionNodeID(value string) string {
	return gatewayregistry.SessionNodeID(value)
}
