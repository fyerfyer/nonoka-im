package gateway

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	// defaultMaxConnections bounds accepted WebSocket sockets per gateway.
	defaultMaxConnections = 10000
	// defaultAuthTimeout is how long a newly upgraded socket may stay
	// unauthenticated before it is closed with a policy violation.
	defaultAuthTimeout = 10 * time.Second
	// defaultQueueBudgetBytes bounds queued data/stream bytes across all
	// connections on one gateway. Slow clients are shed by dropping frames
	// (durable messages remain pullable), not by exhausting the container.
	defaultQueueBudgetBytes = 256 << 20
)

// WebSocketServer is the gateway WebSocket server.
type WebSocketServer struct {
	handler *Handler
	log     *log.Helper

	upgrader websocket.Upgrader

	readTimeout  time.Duration
	writeTimeout time.Duration

	maxConnections int
	authTimeout    time.Duration
	queueBudget    *queueBudget

	// connMu guards draining, conns and the admission limits. Upgrades
	// register their connection under the same lock that Shutdown uses to
	// stop admission, so no connection can be added after the drain starts
	// waiting and the total cap cannot be raced by concurrent upgrades.
	connMu   sync.Mutex
	conns    map[string]*Connection
	draining bool
	connWG   sync.WaitGroup

	idleStop     chan struct{}
	idleStopOnce sync.Once
	idleStart    sync.Once
	idleWG       sync.WaitGroup
}

// NewWebSocketServer creates a new WebSocket server.
// allowedOrigins restricts the Origin header that may initiate a WebSocket
// handshake. If empty, all origins are allowed (convenient for development but
// unsafe for production).
func NewWebSocketServer(handler *Handler, logger log.Logger, readTimeout time.Duration, writeTimeout time.Duration, allowedOrigins []string) *WebSocketServer {
	if readTimeout <= 0 {
		readTimeout = 60 * time.Second
	}
	if writeTimeout <= 0 {
		writeTimeout = 10 * time.Second
	}

	s := &WebSocketServer{
		handler:        handler,
		log:            log.NewHelper(logger),
		readTimeout:    readTimeout,
		writeTimeout:   writeTimeout,
		maxConnections: defaultMaxConnections,
		authTimeout:    defaultAuthTimeout,
		queueBudget:    newQueueBudget(defaultQueueBudgetBytes),
		conns:          make(map[string]*Connection),
		idleStop:       make(chan struct{}),
	}

	s.upgrader = websocket.Upgrader{
		CheckOrigin:     s.buildCheckOrigin(allowedOrigins),
		ReadBufferSize:  8192,
		WriteBufferSize: 8192,
	}

	if len(allowedOrigins) == 0 {
		s.log.Warn("no allowed_origins configured for WebSocket; accepting all origins (unsafe for production)")
	}

	return s
}

// Start installs the WebSocket handler's base context. Call it from
// BeforeStart so Shutdown can cancel publishes, pulls and receipts.
func (s *WebSocketServer) Start(ctx context.Context) {
	if s == nil || s.handler == nil {
		return
	}
	s.handler.Start(ctx)
}

// SetAdmissionLimits configures the total connection cap and the
// unauthenticated-connection timeout. Non-positive values keep the defaults;
// callers configure this before Start.
func (s *WebSocketServer) SetAdmissionLimits(maxConnections int, authTimeout time.Duration) {
	if s == nil {
		return
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if maxConnections > 0 {
		s.maxConnections = maxConnections
	}
	if authTimeout > 0 {
		s.authTimeout = authTimeout
	}
}

// IsDraining reports whether the server has stopped accepting upgrades.
func (s *WebSocketServer) IsDraining() bool {
	if s == nil {
		return true
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	return s.draining
}

// buildCheckOrigin returns an Origin validation function.
// An empty allowedOrigins list permits every origin. Otherwise only the listed
// origins (matched case-insensitively by suffix) are accepted.
func (s *WebSocketServer) buildCheckOrigin(allowedOrigins []string) func(r *http.Request) bool {
	if len(allowedOrigins) == 0 {
		return func(r *http.Request) bool {
			return true
		}
	}

	// Normalize to lower case for case-insensitive comparison.
	allowed := make([]string, len(allowedOrigins))
	for i, o := range allowedOrigins {
		allowed[i] = strings.ToLower(strings.TrimSpace(o))
	}

	return func(r *http.Request) bool {
		origin := strings.ToLower(r.Header.Get("Origin"))
		if origin == "" {
			// Browsers always send Origin. Native/SDK clients authenticate
			// with a JWT after connecting, so an absent Origin is allowed.
			return true
		}
		for _, a := range allowed {
			// Exact match only. HasSuffix("...evil.com", "example.com")
			// would accept attacker-controlled origins.
			if a == "*" || a == origin {
				return true
			}
		}
		s.log.Warnf("websocket origin rejected: %s", origin)
		return false
	}
}

// ServeHTTP implements http.Handler for WebSocket upgrade.
func (s *WebSocketServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.IsDraining() {
		http.Error(w, "gateway is draining", http.StatusServiceUnavailable)
		return
	}
	if s.atCapacity() {
		s.incAdmissionRejected("total_connections")
		http.Error(w, "gateway is at capacity", http.StatusServiceUnavailable)
		return
	}

	wsConn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		s.log.Warnf("websocket upgrade failed: %v", err)
		return
	}

	wsConn.SetReadLimit(maxWebSocketFrameBytes)
	connID := uuid.New().String()
	var m *metrics.Metrics
	if s.handler != nil {
		m = s.handler.metrics
	}
	conn := NewConnection(wsConn, connID, s.readTimeout, s.writeTimeout, s.onConnectionClose, m)
	conn.SetQueueBudget(s.queueBudget)

	// Re-check draining and the total cap under connMu. An upgrade can race
	// with Shutdown or with other upgrades between the fast check and the
	// registration below. Only registered sockets count toward the cap, so a
	// rejected upgrade never consumes a slot.
	s.connMu.Lock()
	if s.draining {
		s.connMu.Unlock()
		conn.CloseWithReason(websocket.CloseGoingAway, "gateway is draining")
		return
	}
	if s.maxConnections > 0 && len(s.conns) >= s.maxConnections {
		s.connMu.Unlock()
		s.incAdmissionRejected("total_connections")
		s.log.Warnf("websocket admission rejected: conn_id=%s reason=total_connections", connID)
		conn.CloseWithReason(websocket.CloseTryAgainLater, "gateway is at capacity")
		return
	}
	s.conns[connID] = conn
	s.connWG.Add(1)
	authTimeout := s.authTimeout
	s.connMu.Unlock()

	// Start handling packets. A handler panic must not crash the whole
	// gateway process; close only the offending connection.
	conn.Start(func(packet *v1.Packet) {
		defer func() {
			if r := recover(); r != nil {
				s.log.Errorf("websocket handler panic: conn_id=%s err=%v", connID, r)
				conn.Close()
			}
		}()
		if s.handler != nil {
			s.handler.HandlePacket(conn, packet)
		}
	})
	conn.StartAuthTimer(authTimeout, func() { s.onAuthTimeout(conn) })

	s.log.Infof("websocket connected: conn_id=%s, remote=%s", connID, wsConn.RemoteAddr().String())
}

// atCapacity reports whether the accepted-connection count has reached the
// configured cap.
func (s *WebSocketServer) atCapacity() bool {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.draining {
		return false
	}
	return s.maxConnections > 0 && len(s.conns) >= s.maxConnections
}

// onAuthTimeout closes a socket that never completed CMD_AUTH. The connection
// method performs the state transition under lifecycleMu, so an auth that won
// the race is never closed and does not emit a false rejection metric.
func (s *WebSocketServer) onAuthTimeout(conn *Connection) {
	if !conn.FailIfUnauthenticated(websocket.ClosePolicyViolation, "authentication timeout") {
		return
	}
	s.incAdmissionRejected("auth_timeout")
	s.log.Warnf("websocket admission rejected: conn_id=%s reason=auth_timeout", conn.ConnID())
}

func (s *WebSocketServer) incAdmissionRejected(reason string) {
	if s != nil && s.handler != nil && s.handler.metrics != nil {
		s.handler.metrics.IncGatewayAdmissionRejected(reason)
	}
}

// Shutdown drains the WebSocket server:
//  1. stop accepting upgrades (new handshakes get 503),
//  2. reject new handler tasks and cancel their base context,
//  3. send a Going Away close frame to every live connection,
//  4. wait for connections and handler tasks to finish,
//  5. force-close remaining sockets when ctx expires.
//
// The caller should pass a deadline; the gateway itself does not impose one.
func (s *WebSocketServer) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.connMu.Lock()
	alreadyDraining := s.draining
	s.draining = true
	conns := make([]*Connection, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.connMu.Unlock()

	if s.handler != nil {
		s.handler.BeginShutdown()
	}
	s.stopIdleChecker()

	if !alreadyDraining {
		for _, c := range conns {
			c.SendCloseFrame(websocket.CloseGoingAway, "gateway shutting down")
		}
	}
	s.log.Infof("websocket draining: connections=%d", len(conns))

	// Handler tasks first: their contexts were just canceled, so publishes,
	// pulls and receipts should return quickly. Then wait for each connection's
	// read loop to observe the close frame and exit.
	if s.handler != nil {
		if err := s.handler.Wait(ctx); err != nil {
			s.forceCloseAll()
			s.incShutdownTimeout()
			return err
		}
	}
	if err := waitGroupContext(ctx, &s.connWG); err != nil {
		s.forceCloseAll()
		s.incShutdownTimeout()
		return err
	}
	return nil
}

func (s *WebSocketServer) incShutdownTimeout() {
	if s.handler != nil && s.handler.metrics != nil {
		s.handler.metrics.IncGatewayShutdownTimeout()
	}
}

// forceCloseAll closes every remaining connection. Close itself is idempotent;
// cleanup callbacks run concurrently so one slow Redis session delete cannot
// serialize the whole drain past its deadline.
func (s *WebSocketServer) forceCloseAll() {
	s.connMu.Lock()
	conns := make([]*Connection, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.connMu.Unlock()
	for _, c := range conns {
		go c.Close()
	}
}

func waitGroupContext(ctx context.Context, wg *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// onConnectionClose is called when a connection is closed.
func (s *WebSocketServer) onConnectionClose(c *Connection) {
	if s == nil {
		return
	}
	s.connMu.Lock()
	_, tracked := s.conns[c.ConnID()]
	if tracked {
		delete(s.conns, c.ConnID())
	}
	s.connMu.Unlock()
	if tracked {
		// Release the drain before slower per-connection cleanup (session
		// deletion) so the shutdown deadline covers socket closure, not Redis.
		s.connWG.Done()
	}
	if s.handler != nil {
		s.handler.OnConnectionClose(c)
	}
}

// StartIdleChecker starts a background goroutine to close idle connections.
// Shutdown stops it.
func (s *WebSocketServer) StartIdleChecker(idleTimeout time.Duration, interval time.Duration) {
	if s == nil || s.handler == nil || s.handler.manager == nil || interval <= 0 {
		return
	}
	s.idleStart.Do(func() {
		s.idleWG.Add(1)
		go func() {
			defer s.idleWG.Done()
			ticker := time.NewTicker(interval)
			defer ticker.Stop()

			for {
				select {
				case <-ticker.C:
					s.handler.manager.Range(func(c *Connection) bool {
						if c.IsIdle(idleTimeout) {
							s.log.Infof("closing idle connection: conn_id=%s, user_id=%d", c.ConnID(), c.UserID())
							c.Close()
						}
						return true
					})
				case <-s.idleStop:
					return
				}
			}
		}()
	})
}

func (s *WebSocketServer) stopIdleChecker() {
	s.idleStopOnce.Do(func() { close(s.idleStop) })
	s.idleWG.Wait()
}
