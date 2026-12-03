package gateway

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	imapp "github.com/fyerfyer/nonoka-im/internal/im/app"
	"github.com/fyerfyer/nonoka-im/internal/metrics"

	"github.com/go-kratos/kratos/v2/log"
	"golang.org/x/time/rate"
)

// Default per-connection message rate limit (token bucket) applied to
// publish packets. Overridable via gateway.msg_rate_limit in config.
const (
	defaultMsgRatePerSec = 10.0
	defaultMsgBurst      = 20
	// errCodeRateLimited is returned to the sender when a connection
	// exceeds its publish rate limit. The connection stays open.
	errCodeRateLimited = 4029

	// defaultAckRatePerSec leaves room for clients that ACK per message
	// instead of per notify batch: 200 control packets per second per client
	// is four times the one-batch-per-100ms baseline, while the burst absorbs
	// reconnect/backlog spikes. Perf configs raise this further.
	defaultAckRatePerSec = 200.0
	defaultAckBurst      = 1000
	// defaultMaxDevicesPerUser caps distinct devices per user across all
	// gateways unless overridden by configuration.
	defaultMaxDevicesPerUser = 8
	// errCodeTooManyDevices is returned when auth would exceed the global
	// per-user device cap. The connection is then closed with policy violation.
	errCodeTooManyDevices = 4031
)

// Handler handles incoming WebSocket packets.
type Handler struct {
	manager        *Manager
	sessionManager *SessionManager
	messages       *imapp.MessageService
	query          *imapp.QueryService
	jwtSecret      []byte
	metrics        *metrics.Metrics
	log            *log.Helper

	// Heartbeat settings
	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration

	// Send timeout for critical messages (e.g., ACKs, auth responses).
	sendTimeout  time.Duration
	recallWindow time.Duration
	groupMembers func(context.Context, string) ([]int64, error)
	peerBus      *PeerBus

	// Per-connection publish rate limit (token bucket). limiters maps
	// connID to the connection's bucket; entries are removed on close.
	msgRate  float64
	msgBurst int
	limiters sync.Map

	// Per-connection ACK/READ_RECEIPT/PULL rate limit. It is separate from
	// the publish bucket so a busy publisher cannot throttle its own ACKs.
	ackRate     float64
	ackBurst    int
	ackLimiters sync.Map

	// maxDevicesPerUser is the global per-user device cap enforced during
	// auth against the shared Redis session hash. <=0 disables the check.
	maxDevicesPerUser int

	// receiptSem bounds async ACK/read receipt processing.
	receiptSem     chan struct{}
	receiptDrops   atomic.Uint64
	receiptDedup   map[string]time.Time
	receiptDedupMu sync.Mutex

	// baseCtx is the parent of every handler-side operation. Shutdown cancels
	// it so in-flight publishes, pulls and receipts stop promptly.
	ctxMu      sync.Mutex
	baseCtx    context.Context
	baseCancel context.CancelFunc
	draining   bool
	tasks      sync.WaitGroup
}

// HeartbeatConfig holds heartbeat-related configuration.
type HeartbeatConfig struct {
	Interval     time.Duration
	Timeout      time.Duration
	ReadTimeout  time.Duration // WebSocket read timeout (0 = default)
	WriteTimeout time.Duration // WebSocket write timeout (0 = default)
}

// NewHandler creates a new packet handler.
func NewHandler(manager *Manager, sessionManager *SessionManager, messages *imapp.MessageService, query *imapp.QueryService, jwtSecret []byte, hb HeartbeatConfig, logger log.Logger, m ...*metrics.Metrics) *Handler {
	h := &Handler{
		manager:           manager,
		sessionManager:    sessionManager,
		messages:          messages,
		query:             query,
		jwtSecret:         jwtSecret,
		heartbeatInterval: hb.Interval,
		heartbeatTimeout:  hb.Timeout,
		sendTimeout:       100 * time.Millisecond,
		recallWindow:      2 * time.Minute,
		msgRate:           defaultMsgRatePerSec,
		msgBurst:          defaultMsgBurst,
		ackRate:           defaultAckRatePerSec,
		ackBurst:          defaultAckBurst,
		maxDevicesPerUser: defaultMaxDevicesPerUser,
		receiptSem:        make(chan struct{}, 512),
		receiptDedup:      make(map[string]time.Time),
		log:               log.NewHelper(logger),
	}
	if len(m) > 0 {
		h.metrics = m[0]
	}
	return h
}

// SetMessageRateLimit configures the per-connection publish rate limit.
// msgPerSec <= 0 disables limiting (fail open); burst < 1 resets to 1.
// Existing per-connection buckets are reset.
func (h *Handler) SetMessageRateLimit(msgPerSec float64, burst int) {
	if burst < 1 {
		burst = 1
	}
	if msgPerSec > 0 {
		h.msgRate = msgPerSec
		h.msgBurst = burst
	} else {
		// Unlimited: a very high rate with the requested burst.
		h.msgRate = float64(rate.Inf)
		h.msgBurst = burst
	}
	h.limiters = sync.Map{}
}

// SetAckRateLimit configures the per-connection ACK/READ_RECEIPT/PULL token
// bucket. ackPerSec <= 0 disables limiting (fail open); burst < 1 resets to 1.
// Existing buckets are reset.
func (h *Handler) SetAckRateLimit(ackPerSec float64, burst int) {
	if burst < 1 {
		burst = 1
	}
	if ackPerSec > 0 {
		h.ackRate = ackPerSec
		h.ackBurst = burst
	} else {
		h.ackRate = float64(rate.Inf)
		h.ackBurst = burst
	}
	h.ackLimiters = sync.Map{}
}

// SetMaxDevicesPerUser configures the global per-user device cap enforced at
// auth. Non-positive values disable the check.
func (h *Handler) SetMaxDevicesPerUser(max int) {
	h.maxDevicesPerUser = max
}

// limiterFor returns (creating if needed) the token bucket of a connection.
func (h *Handler) limiterFor(connID string) *rate.Limiter {
	if v, ok := h.limiters.Load(connID); ok {
		return v.(*rate.Limiter)
	}
	limiter := rate.NewLimiter(rate.Limit(h.msgRate), h.msgBurst)
	actual, _ := h.limiters.LoadOrStore(connID, limiter)
	return actual.(*rate.Limiter)
}

// ackLimiterFor returns (creating if needed) the control-packet bucket of a
// connection.
func (h *Handler) ackLimiterFor(connID string) *rate.Limiter {
	if v, ok := h.ackLimiters.Load(connID); ok {
		return v.(*rate.Limiter)
	}
	limiter := rate.NewLimiter(rate.Limit(h.ackRate), h.ackBurst)
	actual, _ := h.ackLimiters.LoadOrStore(connID, limiter)
	return actual.(*rate.Limiter)
}

// allowReceiptPacket applies the ACK/READ_RECEIPT/PULL rate limit. A limiting
// failure drops the packet instead of closing the socket: the client can retry
// and durable state remains recoverable via pull.
func (h *Handler) allowReceiptPacket(c *Connection) bool {
	if c == nil || h.ackRate <= 0 {
		return true
	}
	if h.ackLimiterFor(c.ConnID()).Allow() {
		return true
	}
	if h.metrics != nil {
		h.metrics.IncGatewayReceiptRateLimited()
	}
	h.log.Warnf("control packet rate limited: conn=%s user_id=%d", c.ConnID(), c.UserID())
	return false
}

// SetRecallWindow configures the server-side recall age limit.
func (h *Handler) SetRecallWindow(window time.Duration) {
	if window > 0 {
		h.recallWindow = window
	}
}

// SetGroupMemberResolver enables real-time recall fan-out for group topics.
func (h *Handler) SetGroupMemberResolver(resolve func(context.Context, string) ([]int64, error)) {
	h.groupMembers = resolve
}

// SetPeerBus enables gateway-to-gateway fan-out for receipts and recalls.
func (h *Handler) SetPeerBus(bus *PeerBus) {
	h.peerBus = bus
}

// Start installs the parent context used by all handler operations. It is
// called before the gateway starts serving; a handler without Start lazily
// uses context.Background for unit tests and embedders.
func (h *Handler) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	h.ctxMu.Lock()
	if h.baseCtx != nil {
		h.ctxMu.Unlock()
		return
	}
	h.baseCtx, h.baseCancel = context.WithCancel(ctx)
	base := h.baseCtx
	h.ctxMu.Unlock()

	// Same-device logins may land on another gateway. Close the local old
	// socket when that gateway publishes the replacement event.
	if h.sessionManager != nil && h.manager != nil {
		go h.sessionManager.StartReplacementSubscriber(base, h.manager.CloseByConnID)
	}
}

// baseContext returns the parent context for handler operations, creating a
// background one if Start was never called.
func (h *Handler) baseContext() context.Context {
	h.ctxMu.Lock()
	defer h.ctxMu.Unlock()
	if h.baseCtx == nil {
		h.baseCtx, h.baseCancel = context.WithCancel(context.Background())
	}
	return h.baseCtx
}

// beginTask admits one handler task. It returns false after shutdown started,
// so no new work is accepted while Shutdown drains. The Add and the draining
// check share ctxMu, which keeps WaitGroup Add/Wait ordering safe.
func (h *Handler) beginTask() (context.Context, bool) {
	h.ctxMu.Lock()
	defer h.ctxMu.Unlock()
	if h.draining {
		return nil, false
	}
	if h.baseCtx == nil {
		h.baseCtx, h.baseCancel = context.WithCancel(context.Background())
	}
	h.tasks.Add(1)
	return h.baseCtx, true
}

func (h *Handler) endTask() {
	h.tasks.Done()
}

// BeginShutdown stops admitting new handler tasks and cancels in-flight work.
// Call Wait (or Shutdown) afterwards to drain accepted tasks.
func (h *Handler) BeginShutdown() {
	h.ctxMu.Lock()
	h.draining = true
	cancel := h.baseCancel
	h.ctxMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Wait blocks until every accepted handler task returns or ctx expires.
func (h *Handler) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		h.tasks.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown stops admitting tasks, cancels their base context and waits for
// them to finish. It is used by WebSocketServer when the gateway drains.
func (h *Handler) Shutdown(ctx context.Context) error {
	h.BeginShutdown()
	return h.Wait(ctx)
}

// fanoutToUsers delivers a packet to all devices of the listed users. With a
// peer bus it publishes once and lets every gateway deliver to its local
// sessions; without Redis it falls back to the local connection manager.
func (h *Handler) fanoutToUsers(ctx context.Context, userIDs []int64, packet *v1.Packet) {
	if len(userIDs) == 0 || packet == nil {
		return
	}
	unique := make([]int64, 0, len(userIDs))
	seen := make(map[int64]struct{}, len(userIDs))
	for _, id := range userIDs {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	// Deliver locally first. A publish that succeeds before the local Redis
	// subscription is ready must not lose this gateway's own sessions.
	for _, id := range unique {
		h.manager.BroadcastToUser(id, packet)
	}
	if h.peerBus != nil {
		if err := h.peerBus.Publish(ctx, unique, packet); err != nil {
			h.log.Warnf("gateway peer fanout failed for remote sessions: %v", err)
		}
	}
}

// HandlePacket processes an incoming packet from a connection.
func (h *Handler) HandlePacket(c *Connection, packet *v1.Packet) {
	ctx, ok := h.beginTask()
	if !ok {
		h.log.Debugf("packet dropped during gateway shutdown: conn %s cmd %d", c.ConnID(), packet.Cmd)
		return
	}
	defer h.endTask()

	switch packet.Cmd {
	case v1.Command_CMD_HEARTBEAT:
		h.handleHeartbeat(ctx, c, packet)
	case v1.Command_CMD_AUTH:
		h.handleAuth(ctx, c, packet)
	case v1.Command_CMD_PUBLISH:
		h.handlePublish(ctx, c, packet)
	case v1.Command_CMD_PULL:
		h.handlePull(ctx, c, packet)
	case v1.Command_CMD_ACK:
		h.handleAck(ctx, c, packet)
	case v1.Command_CMD_ACK_BATCH:
		h.handleAckBatch(ctx, c, packet)
	case v1.Command_CMD_READ_RECEIPT:
		h.handleReadReceipt(ctx, c, packet)
	case v1.Command_CMD_RECALL:
		h.handleRecall(ctx, c, packet)
	default:
		h.log.Warnf("unknown command from conn %s: %d", c.ConnID(), packet.Cmd)
	}
}

// sendError sends a structured error response to the client.
func (h *Handler) sendError(c *Connection, seq uint64, cmd v1.Command, code int32, message string) {
	_ = c.SendWithTimeout(&v1.Packet{
		Cmd: cmd,
		Seq: seq,
		Payload: &v1.Packet_Error{
			Error: &v1.ErrorResponse{
				Code:      code,
				Message:   message,
				Retryable: code >= 5000, // server errors are retryable
			},
		},
	}, h.sendTimeout)
}

// OnConnectionClose handles connection cleanup when a connection closes.
func (h *Handler) OnConnectionClose(c *Connection) {
	h.limiters.Delete(c.ConnID())
	h.ackLimiters.Delete(c.ConnID())

	if c.UserID() != 0 {
		// Remove from local connection manager
		h.manager.Remove(c)

		// Remove from distributed session index. Shutdown cancels the handler
		// base context before connections finish closing, so detach cleanup
		// from that cancellation; otherwise stale session keys survive to TTL.
		if h.sessionManager != nil {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(h.baseContext()), 2*time.Second)
			defer cancel()
			if err := h.sessionManager.DelSession(ctx, c.UserID(), c.DeviceID(), c.ConnID()); err != nil {
				h.log.Warnf("del session failed: user_id=%d, err=%v", c.UserID(), err)
			}
		}
	}

	h.log.Infof("connection closed: conn_id=%s, user_id=%d", c.ConnID(), c.UserID())
}
