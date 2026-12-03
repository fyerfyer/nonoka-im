package server

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"strings"

	agentv1 "github.com/fyerfyer/nonoka-im/api/agent/v1"
	botv1 "github.com/fyerfyer/nonoka-im/api/bot/v1"
	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/conf"
	"github.com/fyerfyer/nonoka-im/internal/gateway"
	"github.com/fyerfyer/nonoka-im/internal/httpapi"
	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/fyerfyer/nonoka-im/internal/service"

	kerrors "github.com/go-kratos/kratos/v2/errors"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/go-kratos/kratos/v2/middleware"
	jwtMiddleware "github.com/go-kratos/kratos/v2/middleware/auth/jwt"
	"github.com/go-kratos/kratos/v2/middleware/recovery"
	"github.com/go-kratos/kratos/v2/middleware/selector"
	"github.com/go-kratos/kratos/v2/transport"
	khttp "github.com/go-kratos/kratos/v2/transport/http"
	jwt5 "github.com/golang-jwt/jwt/v5"
	"github.com/rs/cors"
)

// NewHTTPServer new an HTTP server.
func NewHTTPServer(c *conf.Server, auth *service.AuthService, dispatch *gateway.DispatchService, message *service.MessageService, user *service.UserService, conversation *service.ConversationService, group *service.GroupService, file *service.FileService, agents *service.AgentHTTP, bots *service.BotHTTP, outbox *service.OutboxAdminHTTP, system *gateway.SystemHTTP, idem *httpapi.Idempotency, ws *gateway.WebSocketServer, authConf *conf.Auth, gatewayConf *conf.GatewayConfig, rateLimiter *AuthRateLimiter, logger log.Logger, m *metrics.Metrics) *khttp.Server {
	middlewares := []middleware.Middleware{
		recovery.Recovery(),
		httpapi.RequestIDMiddleware(),
		httpapi.AuditRequestMetaMiddleware(),
	}
	if rateLimiter != nil {
		middlewares = append(middlewares, selector.Server(
			rateLimiter.Middleware(),
		).Match(func(ctx context.Context, operation string) bool {
			switch operation {
			case "/api.im.v1.AuthService/Login",
				"/api.im.v1.AuthService/Register",
				"/api.im.v1.AuthService/RefreshToken":
				return true
			}
			return false
		}).Build())
	}
	middlewares = append(middlewares, selector.Server(
		jwtMiddleware.Server(func(token *jwt5.Token) (interface{}, error) {
			if token.Method.Alg() != jwt5.SigningMethodHS256.Alg() {
				return nil, kerrors.Unauthorized("INVALID_TOKEN", "invalid token algorithm")
			}
			if token.Header["typ"] == "agent-bot" {
				secret := os.Getenv("AGENT_WORKER_JWT_SECRET")
				if len(secret) < 32 {
					return nil, kerrors.Unauthorized("BOT_TOKEN_DISABLED", "bot credentials unavailable")
				}
				return []byte(secret), nil
			}
			return []byte(authConf.JwtSecret), nil
		}),
	).Match(func(ctx context.Context, operation string) bool {
		// Skip JWT validation for public endpoints and bot runtime routes.
		// Bot runtime routes authenticate an opaque bot token in the handler.
		if tr, ok := transport.FromServerContext(ctx); ok {
			if requestTransport, ok := tr.(interface{ Request() *http.Request }); ok && requestTransport.Request() != nil {
				path := requestTransport.Request().URL.Path
				switch {
				case strings.HasPrefix(path, "/v1/bot/"),
					path == "/healthz",
					path == "/readyz",
					path == "/metrics",
					path == "/ws",
					strings.HasPrefix(path, "/debug/pprof/"):
					return false
				}
			}
		}
		switch operation {
		case "/api.im.v1.AuthService/Register",
			"/api.im.v1.AuthService/Login",
			"/api.im.v1.AuthService/RefreshToken",
			"/api.im.v1.DispatchService/Gateway":
			return false
		}
		if strings.HasPrefix(operation, "/v1/media/") {
			return false
		}
		return true
	}).Build())
	if rateLimiter != nil {
		middlewares = append(middlewares, selector.Server(
			rateLimiter.SendMiddleware(),
		).Match(func(_ context.Context, operation string) bool {
			return operation == "/api.im.v1.MessageService/SendMessage"
		}).Build())
	}
	middlewares = append(middlewares, func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req interface{}) (interface{}, error) {
			claims, ok := jwtMiddleware.FromContext(ctx)
			if !ok {
				return next(ctx, req)
			}
			mapped, ok := claims.(jwt5.MapClaims)
			if !ok || mapped["scope"] == nil {
				return next(ctx, req)
			}
			tr, ok := transport.FromServerContext(ctx)
			if !ok || tr.Operation() != "/api.im.v1.MessageService/SendMessage" || agents == nil {
				return nil, kerrors.Forbidden("BOT_SCOPE", "bot credential can only send messages")
			}
			messageReq, ok := req.(*v1.SendMessageRequest)
			if !ok || messageReq.Topic != mapped["topic"] || !(strings.HasPrefix(messageReq.ClientMsgId, "agent-") || strings.HasPrefix(messageReq.ClientMsgId, "agent-tool-")) {
				return nil, kerrors.Forbidden("BOT_SCOPE", "bot credential scope mismatch")
			}
			if err := agents.VerifyBotSend(ctx, mapped); err != nil {
				return nil, kerrors.Forbidden("BOT_SCOPE", "bot credential not authorized")
			}
			return next(ctx, req)
		}
	})
	middlewares = append(middlewares, agentIdempotencyMiddleware(idem))

	var opts = []khttp.ServerOption{
		khttp.Middleware(middlewares...),
		khttp.ResponseEncoder(agentNumericResponseEncoder),
		khttp.ErrorEncoder(agentErrorEncoder),
	}
	if c.Http.Network != "" {
		opts = append(opts, khttp.Network(c.Http.Network))
	}
	if c.Http.Addr != "" {
		opts = append(opts, khttp.Address(c.Http.Addr))
	}
	if c.Http.Timeout != nil {
		opts = append(opts, khttp.Timeout(c.Http.Timeout.AsDuration()))
	}

	// Configure CORS for local frontend development if origins are provided.
	if gatewayConf != nil && len(gatewayConf.CorsOrigins) > 0 {
		corsOpts := cors.Options{
			AllowedMethods:   []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
			AllowedHeaders:   []string{"Authorization", "Content-Type", "Accept", "Idempotency-Key", "X-Request-Id"},
			AllowCredentials: true,
			MaxAge:           86400,
		}
		// If "*" is present, allow any localhost origin and configured origins.
		if hasWildcardOrigin(gatewayConf.CorsOrigins) {
			corsOpts.AllowOriginFunc = func(origin string) bool {
				return isLoopbackOrigin(origin) ||
					isConfiguredOrigin(origin, gatewayConf.CorsOrigins)
			}
		} else {
			corsOpts.AllowedOrigins = gatewayConf.CorsOrigins
		}
		corsHandler := cors.New(corsOpts)
		opts = append(opts, khttp.Filter(func(h http.Handler) http.Handler {
			return corsHandler.Handler(h)
		}))
	}

	srv := khttp.NewServer(opts...)
	v1.RegisterAuthServiceHTTPServer(srv, auth)
	v1.RegisterDispatchServiceHTTPServer(srv, dispatch)
	if message != nil {
		v1.RegisterMessageServiceHTTPServer(srv, message)
	}
	if user != nil {
		v1.RegisterUserServiceHTTPServer(srv, user)
	}
	if conversation != nil {
		v1.RegisterConversationServiceHTTPServer(srv, conversation)
	}
	if group != nil {
		v1.RegisterGroupServiceHTTPServer(srv, group)
	}
	// File upload/download are stream-oriented, so they are registered as
	// raw routes on the kratos router instead of generated JSON handlers.
	if file != nil {
		r := srv.Route("/")
		r.POST("/v1/files", file.UploadHTTP)
		r.GET("/v1/files/{file_id}", file.DownloadHTTP)
		r.POST("/v1/files/{file_id}/share", file.ShareHTTP)
		r.POST("/v1/files/{file_id}/sign", file.SignHTTP)
		r.GET("/v1/media/{file_id}", file.DownloadSignedHTTP)
	}
	if agents != nil {
		// Agent configuration HTTP is generated from api/agent/v1.
		agentv1.RegisterAgentServiceHTTPServer(srv, agents)
		// Agent quota and audit HTTP is generated from api/agent/v1.
		agentv1.RegisterAgentQuotaServiceHTTPServer(srv, agents)
		agentv1.RegisterAgentAuditServiceHTTPServer(srv, agents)
		// Agent run/approval HTTP is generated from api/agent/v1.
		agentv1.RegisterAgentRunServiceHTTPServer(srv, agents)
		// Agent registry HTTP is generated from api/agent/v1.
		agentv1.RegisterAgentRegistryServiceHTTPServer(srv, agents)
	}
	if bots != nil {
		// Owner-facing management API is generated from api/bot/v1.
		botv1.RegisterBotServiceHTTPServer(srv, bots)

		r := srv.Route("/")
		// Runtime API (bot token, authenticated in the handler).
		r.GET("/v1/bot/me", bots.Me)
		r.POST("/v1/bot/messages", bots.SendMessage)
		r.GET("/v1/bot/messages/by-client-id/{clientMsgId}", bots.MessageByClientID)
		r.GET("/v1/bot/messages", bots.History)
		r.POST("/v1/bot/streams", bots.CreateStream)
		r.POST("/v1/bot/streams/{streamId}/chunks", bots.AppendStream)
		r.POST("/v1/bot/streams/{streamId}/finalize", bots.FinalizeStream)
		r.DELETE("/v1/bot/streams/{streamId}", bots.AbortStream)
	}
	if outbox != nil {
		// Outbox DLQ HTTP is generated from api/agent/v1.
		agentv1.RegisterAgentOutboxAdminServiceHTTPServer(srv, outbox)
	}
	if system != nil {
		r := srv.Route("/")
		r.GET("/healthz", system.Healthz)
		r.GET("/readyz", system.Readyz)
		r.GET("/v1/admin/gateways", system.ListGateways)
	}

	// Register WebSocket handler
	if ws != nil {
		srv.Handle("/ws", ws)
	}

	// Register Prometheus metrics and pprof endpoints for observability.
	if m != nil {
		metricsBase := m.Handler()
		metricsHandler := metricsBase
		if token := strings.TrimSpace(os.Getenv("OBSERVABILITY_METRICS_TOKEN")); token != "" {
			metricsHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !pprofTokenMatches(r, token) {
					w.Header().Set("WWW-Authenticate", `Bearer realm="metrics"`)
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				metricsBase.ServeHTTP(w, r)
			})
		}
		srv.Handle("/metrics", metricsHandler)
	}
	for pattern, handler := range pprofHandlers() {
		srv.HandleFunc(pattern, handler)
	}

	return srv
}

func isLoopbackOrigin(origin string) bool {
	u, err := url.Parse(origin)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	switch u.Hostname() {
	case "localhost", "127.0.0.1", "::1":
		return true
	default:
		return false
	}
}

func hasWildcardOrigin(origins []string) bool {
	for _, o := range origins {
		if o == "*" {
			return true
		}
	}
	return false
}

func isConfiguredOrigin(origin string, origins []string) bool {
	for _, o := range origins {
		if o == origin {
			return true
		}
	}
	return false
}
