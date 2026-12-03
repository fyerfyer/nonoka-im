package gateway

import (
	"context"
	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"time"
)

// handleHeartbeat processes heartbeat packets and updates session TTL.
func (h *Handler) handleHeartbeat(ctx context.Context, c *Connection, packet *v1.Packet) {
	c.RefreshActivity()

	if c.UserID() != 0 && h.sessionManager != nil {
		ttl := h.sessionTTL()
		if c.ShouldRefreshSession(ttl / 2) {
			hbCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := h.sessionManager.ExpireSession(hbCtx, c.UserID(), c.DeviceID(), c.ConnID(), ttl)
			cancel()
			if err != nil {
				h.log.Warnf("expire session failed: user_id=%d, err=%v", c.UserID(), err)
			}
		}
	}

	// Echo heartbeat back to client (non-critical, use non-blocking Send).
	_ = c.Send(&v1.Packet{
		Cmd: v1.Command_CMD_HEARTBEAT,
		Seq: packet.Seq,
	})
}
