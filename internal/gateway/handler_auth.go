package gateway

import (
	"context"
	"regexp"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/authn"

	jwt5 "github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
)

// deviceIDPattern restricts client-supplied device identifiers to a compact,
// log-safe ASCII set. Without a bound, a client could use megabytes of text as
// a Redis hash field and blow up the shared session index.
var deviceIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

func validDeviceID(deviceID string) bool {
	return deviceIDPattern.MatchString(deviceID)
}

// sessionTTL returns the Redis session TTL derived from the heartbeat window.
func (h *Handler) sessionTTL() time.Duration {
	ttl := h.heartbeatTimeout * 2
	if ttl <= 0 {
		ttl = 90 * time.Second
	}
	return ttl
}

// handleAuth validates JWT token and binds the connection to a user.
func (h *Handler) handleAuth(ctx context.Context, c *Connection, packet *v1.Packet) {
	if c.State() != ConnStateConnected {
		h.log.Warnf("auth rejected: conn %s already authenticated", c.ConnID())
		return
	}

	req := packet.GetAuthReq()
	if req == nil {
		h.sendError(c, packet.Seq, v1.Command_CMD_AUTH, 4001, "invalid payload")
		return
	}

	if req.Token == "" {
		h.sendError(c, packet.Seq, v1.Command_CMD_AUTH, 4002, "token required")
		return
	}

	// Parse and validate JWT
	token, err := jwt5.Parse(req.Token, func(token *jwt5.Token) (any, error) {
		if _, ok := token.Method.(*jwt5.SigningMethodHMAC); !ok {
			return nil, ErrInvalidToken
		}
		return h.jwtSecret, nil
	})
	if err != nil || !token.Valid {
		h.log.Warnf("auth invalid token: conn %s, err=%v", c.ConnID(), err)
		h.sendError(c, packet.Seq, v1.Command_CMD_AUTH, 4003, "invalid token")
		return
	}

	claims, ok := token.Claims.(jwt5.MapClaims)
	if !ok {
		h.sendError(c, packet.Seq, v1.Command_CMD_AUTH, 4004, "invalid claims")
		return
	}

	userID, ok := authn.Int64(claims, "user_id")
	if !ok {
		h.sendError(c, packet.Seq, v1.Command_CMD_AUTH, 4005, "invalid user_id")
		return
	}

	deviceID := req.DeviceId
	if deviceID == "" {
		deviceID = "default"
	}
	if !validDeviceID(deviceID) {
		h.log.Warnf("auth rejected: invalid device_id: conn=%s", c.ConnID())
		h.sendError(c, packet.Seq, v1.Command_CMD_AUTH, 4001, "invalid device_id")
		return
	}

	// Enforce the global per-user device cap against the shared session hash.
	// The check is best-effort: a Redis outage fails open so an infrastructure
	// incident cannot lock every user out of the IM service. Re-auth of an
	// already-registered device is always allowed.
	if h.sessionManager != nil && h.maxDevicesPerUser > 0 {
		checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		allowed, err := h.sessionManager.ReserveDevice(checkCtx, userID, deviceID, c.ConnID(), h.sessionTTL(), h.maxDevicesPerUser)
		cancel()
		switch {
		case err != nil:
			h.log.Warnf("device admission check failed (fail open): user_id=%d device_id=%s err=%v", userID, deviceID, err)
		case !allowed:
			if h.metrics != nil {
				h.metrics.IncGatewayAdmissionRejected("device_limit")
			}
			h.log.Warnf("auth rejected: user_id=%d device_id=%s reason=device_limit conn=%s", userID, deviceID, c.ConnID())
			h.sendError(c, packet.Seq, v1.Command_CMD_AUTH, errCodeTooManyDevices, "too many devices for this account")
			c.CloseWithReason(websocket.ClosePolicyViolation, "too many devices")
			return
		}
	}

	// Mark connection as authenticated. A false result means an auth timeout
	// or Close won the race; clean up a just-reserved slot and stop.
	if !c.SetAuthed(userID, deviceID) {
		if h.sessionManager != nil {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_ = h.sessionManager.DelSession(cleanupCtx, userID, deviceID, c.ConnID())
			cancel()
		}
		return
	}

	// Register to connection manager
	replaced := h.manager.Add(c)

	// Register to distributed session index. A failure here must not fall
	// through to a "successful" auth whose route still points at the old socket.
	if h.sessionManager != nil {
		sessionCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := h.sessionManager.SetSession(sessionCtx, c.UserID(), deviceID, c.ConnID(), h.sessionTTL())
		cancel()
		if err != nil {
			h.log.Warnf("set session failed: user_id=%d, err=%v", c.UserID(), err)
			h.sendError(c, packet.Seq, v1.Command_CMD_AUTH, 5003, "session store unavailable")
			c.CloseWithReason(websocket.CloseTryAgainLater, "session store unavailable")
			return
		}
		// The auth timeout or a peer close can win the race while SetSession is
		// in flight. DelSession runs as part of Close, but it may have already
		// observed the old route; remove the route this call just wrote so Redis
		// never points at a dead connection. DelSession is guarded by connID, so
		// it cannot delete a newer replacement route.
		if c.State() == ConnStateClosed {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_ = h.sessionManager.DelSession(cleanupCtx, c.UserID(), deviceID, c.ConnID())
			cleanupCancel()
			return
		}
	}

	// A device has one authoritative socket. Close older local sockets only
	// after Redis points at this connection; their guarded cleanup then becomes
	// a no-op instead of deleting the replacement route.
	for _, old := range replaced {
		h.log.Infof("replacing connection: user_id=%d device_id=%s old_conn_id=%s new_conn_id=%s",
			c.UserID(), deviceID, old.ConnID(), c.ConnID())
		old.Close()
	}

	// Send auth success response (critical: client is waiting).
	_ = c.SendWithTimeout(&v1.Packet{
		Cmd: v1.Command_CMD_AUTH,
		Seq: packet.Seq,
		Payload: &v1.Packet_AuthResp{
			AuthResp: &v1.AuthResponse{
				Success:  true,
				UserId:   int64(userID),
				DeviceId: deviceID,
			},
		},
	}, h.sendTimeout)

	h.log.Infof("auth success: user_id=%d, conn_id=%s, device_id=%s", int64(userID), c.ConnID(), deviceID)
}
