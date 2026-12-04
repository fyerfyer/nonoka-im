package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync/atomic"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/authn"
	"github.com/fyerfyer/nonoka-im/internal/authz"
	"github.com/fyerfyer/nonoka-im/internal/conf"

	jwtMiddleware "github.com/go-kratos/kratos/v2/middleware/auth/jwt"
	khttp "github.com/go-kratos/kratos/v2/transport/http"
	jwt5 "github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
)

var (
	errGatewayDraining  = errors.New("gateway draining")
	errRedisUnavailable = errors.New("redis unavailable")
)

const (
	defaultGatewayAdminStrategy = "consistent_hash"
	defaultGatewayAdminNodeTTL  = 30 * time.Second
)

// SystemHTTP exposes deployment-level operational state that is not part of
// the IM user API. It is intentionally small: the reference console needs a
// stable read-only view of the live gateway registry.
type SystemHTTP struct {
	redis      redis.UniversalClient
	strategy   string
	nodeTTL    time.Duration
	authorizer authz.PlatformAuthorizer
	draining   atomic.Bool
}

func NewSystemHTTP(redisClient redis.UniversalClient, dispatch *conf.Dispatch, authorizer authz.PlatformAuthorizer) *SystemHTTP {
	strategy := defaultGatewayAdminStrategy
	nodeTTL := defaultGatewayAdminNodeTTL
	if dispatch != nil {
		if dispatch.GetStrategy() != "" {
			strategy = dispatch.GetStrategy()
		}
		if dispatch.GetNodeTtl() != nil {
			nodeTTL = dispatch.GetNodeTtl().AsDuration()
		}
	}
	if nodeTTL <= 0 {
		nodeTTL = defaultGatewayAdminNodeTTL
	}
	return &SystemHTTP{
		redis:      redisClient,
		strategy:   strategy,
		nodeTTL:    nodeTTL,
		authorizer: authorizer,
	}
}

type gatewayNodeView struct {
	NodeID      string    `json:"nodeId"`
	URL         string    `json:"url"`
	GrpcAddr    string    `json:"grpcAddr"`
	Connections int       `json:"connections"`
	HeartbeatAt time.Time `json:"heartbeatAt"`
	Alive       bool      `json:"alive"`
}

type gatewayListReply struct {
	Strategy       string            `json:"strategy"`
	NodeTTLSeconds int64             `json:"nodeTtlSeconds"`
	Degraded       bool              `json:"degraded"`
	Warning        string            `json:"warning,omitempty"`
	Gateways       []gatewayNodeView `json:"gateways"`
}

// ListGateways returns the live gateway nodes discovered from Redis
// heartbeats. A Redis outage is reported as a degraded 200 response so the
// operator console can distinguish "no gateways" from "registry unavailable".
// Healthz is a cheap liveness endpoint. It must not fail because a shared
// dependency is slow; restarting every gateway would make a dependency outage
// worse.
func (s *SystemHTTP) Healthz(c khttp.Context) error {
	c.Response().Header().Set("Content-Type", "text/plain; charset=utf-8")
	c.Response().WriteHeader(http.StatusOK)
	_, _ = c.Response().Write([]byte("ok"))
	return nil
}

// BeginDrain marks this gateway as shutting down. Readiness starts failing
// immediately so the load balancer removes the node before its listeners stop.
func (s *SystemHTTP) BeginDrain() {
	if s == nil {
		return
	}
	s.draining.Store(true)
}

// Ready is the dependency-aware admission check. It intentionally does not
// look at connection count: a busy but healthy gateway must stay in the load
// balancer, while a draining gateway or one that cannot reach Redis must be
// removed.
func (s *SystemHTTP) Ready(ctx context.Context) error {
	if s == nil {
		return errRedisUnavailable
	}
	if s.draining.Load() {
		return errGatewayDraining
	}
	if s.redis == nil {
		return errRedisUnavailable
	}
	if err := s.redis.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("%w: %v", errRedisUnavailable, err)
	}
	return nil
}

// Readyz exposes Ready over HTTP for Kubernetes-style probes.
func (s *SystemHTTP) Readyz(c khttp.Context) error {
	ctx, cancel := context.WithTimeout(c.Request().Context(), time.Second)
	defer cancel()
	c.Response().Header().Set("Content-Type", "text/plain; charset=utf-8")
	if err := s.Ready(ctx); err != nil {
		c.Response().WriteHeader(http.StatusServiceUnavailable)
		_, _ = c.Response().Write([]byte(err.Error()))
		return nil
	}
	c.Response().WriteHeader(http.StatusOK)
	_, _ = c.Response().Write([]byte("ready"))
	return nil
}

func (s *SystemHTTP) ListGateways(c khttp.Context) error {
	h := c.Middleware(func(ctx context.Context, _ interface{}) (interface{}, error) {
		uid := extractUserIDFromContext(ctx)
		if uid <= 0 {
			writeAgentJSON(c.Response(), http.StatusUnauthorized, map[string]string{
				"code": "UNAUTHORIZED", "message": "authentication required",
			})
			return nil, nil
		}
		if s.authorizer == nil || s.authorizer.CanManagePlatform(ctx, uid) != nil {
			writeAgentJSON(c.Response(), http.StatusForbidden, map[string]string{
				"code": "FORBIDDEN", "message": "platform admin required",
			})
			return nil, nil
		}

		reply := gatewayListReply{
			Strategy:       s.strategy,
			NodeTTLSeconds: int64(s.nodeTTL / time.Second),
			Gateways:       []gatewayNodeView{},
		}
		if s.redis == nil {
			reply.Degraded = true
			reply.Warning = "gateway registry is not configured"
			writeAgentJSON(c.Response(), http.StatusOK, reply)
			return nil, nil
		}

		nodes, err := GetAliveNodes(ctx, s.redis, s.nodeTTL)
		if err != nil {
			reply.Degraded = true
			reply.Warning = "gateway registry unavailable: " + err.Error()
			writeAgentJSON(c.Response(), http.StatusOK, reply)
			return nil, nil
		}

		sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeID < nodes[j].NodeID })
		for _, node := range nodes {
			reply.Gateways = append(reply.Gateways, gatewayNodeView{
				NodeID:      node.NodeID,
				URL:         node.URL,
				GrpcAddr:    node.GrpcAddr,
				Connections: node.ConnCount,
				HeartbeatAt: node.UpdatedAt,
				Alive:       true,
			})
		}
		writeAgentJSON(c.Response(), http.StatusOK, reply)
		return nil, nil
	})
	_, err := h(c, nil)
	return err
}

func extractUserIDFromContext(ctx context.Context) int64 {
	claims, ok := jwtMiddleware.FromContext(ctx)
	if !ok {
		return 0
	}
	if mapClaims, ok := claims.(jwt5.MapClaims); ok {
		if uid, ok := authn.Int64(mapClaims, "user_id"); ok {
			return uid
		}
	}
	return 0
}

func writeAgentJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
