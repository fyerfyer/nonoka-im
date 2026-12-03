package server

import (
	"context"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	pb "github.com/fyerfyer/nonoka-im/api/im/v1"

	"github.com/go-kratos/kratos/v2/errors"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/go-kratos/kratos/v2/middleware"
	jwtMiddleware "github.com/go-kratos/kratos/v2/middleware/auth/jwt"
	"github.com/go-kratos/kratos/v2/transport"
	khttp "github.com/go-kratos/kratos/v2/transport/http"
	jwt5 "github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
)

// Fixed-window rate limits for the public auth endpoints. Keys live for
// one window; both limits of a login request must pass.
const (
	rateLimitWindow = time.Minute

	defaultLoginIPLimit    = 10  // im:rl:login:ip:{ip}
	defaultLoginUserLimit  = 5   // im:rl:login:user:{username}
	defaultRegisterIPLimit = 5   // im:rl:register:ip:{ip}
	defaultRefreshIPLimit  = 10  // im:rl:refresh:ip:{ip}
	defaultSendUserLimit   = 300 // im:rl:send:user:{user_id}
)

// AuthRateLimits configures the fixed windows. Zero fields use secure
// defaults; values are requests per minute.
type AuthRateLimits struct {
	LoginIP      int64
	LoginUser    int64
	RegisterIP   int64
	RefreshIP    int64
	HTTPSendUser int64
}

func (l AuthRateLimits) withDefaults() AuthRateLimits {
	if l.LoginIP <= 0 {
		l.LoginIP = defaultLoginIPLimit
	}
	if l.LoginUser <= 0 {
		l.LoginUser = defaultLoginUserLimit
	}
	if l.RegisterIP <= 0 {
		l.RegisterIP = defaultRegisterIPLimit
	}
	if l.RefreshIP <= 0 {
		l.RefreshIP = defaultRefreshIPLimit
	}
	if l.HTTPSendUser <= 0 {
		l.HTTPSendUser = defaultSendUserLimit
	}
	return l
}

// AuthRateLimiter brute-force protection for /v1/auth/login and
// /v1/auth/register. It uses Redis fixed windows (INCR + EXPIRE) so limits
// are shared across all server instances. Redis failures fail open: an
// unavailable limiter must not take down login for everyone.
type AuthRateLimiter struct {
	redis  redis.UniversalClient
	log    *log.Helper
	limits AuthRateLimits
}

// NewAuthRateLimiter creates the limiter with secure defaults. A nil redis
// client disables limiting (every request is allowed).
func NewAuthRateLimiter(r redis.UniversalClient, logger log.Logger) *AuthRateLimiter {
	return NewAuthRateLimiterWithLimits(r, AuthRateLimits{}, logger)
}

// NewAuthRateLimiterWithLimits creates the limiter with explicit limits.
func NewAuthRateLimiterWithLimits(r redis.UniversalClient, limits AuthRateLimits, logger log.Logger) *AuthRateLimiter {
	return &AuthRateLimiter{redis: r, log: log.NewHelper(logger), limits: limits.withDefaults()}
}

// Middleware returns a kratos middleware that applies the auth endpoint
// limits. It only inspects the operation: mounting it via selector to the
// login/register routes keeps it off everything else.
func (l *AuthRateLimiter) Middleware() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req interface{}) (interface{}, error) {
			operation := ""
			if tr, ok := transport.FromServerContext(ctx); ok {
				operation = tr.Operation()
			}
			allowed, err := l.Allow(ctx, operation, clientIP(ctx), requestUsername(req))
			if err != nil {
				l.log.Warnf("auth rate limiter error (allowing request): %v", err)
			}
			if !allowed {
				return nil, errors.New(429, "RATE_LIMITED", "too many requests, please try again later")
			}
			return next(ctx, req)
		}
	}
}

// SendMiddleware applies the shared per-user HTTP send window. It must run
// after JWT authentication so the user ID is available.
func (l *AuthRateLimiter) SendMiddleware() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req interface{}) (interface{}, error) {
			if l == nil || l.redis == nil {
				return next(ctx, req)
			}
			userID := userIDFromContext(ctx)
			if userID <= 0 {
				return next(ctx, req)
			}
			allowed, err := l.AllowSend(ctx, userID)
			if err != nil {
				l.log.Warnf("send rate limiter error (allowing request): %v", err)
			}
			if !allowed {
				return nil, errors.New(429, "RATE_LIMITED", "too many messages, please slow down")
			}
			return next(ctx, req)
		}
	}
}

// AllowSend applies the fixed window for the HTTP message-send fallback.
func (l *AuthRateLimiter) AllowSend(ctx context.Context, userID int64) (bool, error) {
	if l == nil || l.redis == nil || userID <= 0 {
		return true, nil
	}
	return l.allowN(ctx, "im:rl:send:user:"+strconv.FormatInt(userID, 10), l.limits.HTTPSendUser)
}

// Allow reports whether a request may proceed. username is only used for
// the login-per-account window. Unknown/unmatched operations are always
// allowed.
func (l *AuthRateLimiter) Allow(ctx context.Context, operation, ip, username string) (bool, error) {
	if l == nil || l.redis == nil {
		return true, nil
	}
	if ip == "" {
		ip = "unknown"
	}

	switch operation {
	case "/api.im.v1.AuthService/Login":
		ok, err := l.allowN(ctx, "im:rl:login:ip:"+ip, l.limits.LoginIP)
		if err != nil || !ok {
			return ok, err
		}
		if username != "" {
			return l.allowN(ctx, "im:rl:login:user:"+username, l.limits.LoginUser)
		}
		return true, nil
	case "/api.im.v1.AuthService/Register":
		return l.allowN(ctx, "im:rl:register:ip:"+ip, l.limits.RegisterIP)
	case "/api.im.v1.AuthService/RefreshToken":
		return l.allowN(ctx, "im:rl:refresh:ip:"+ip, l.limits.RefreshIP)
	default:
		return true, nil
	}
}

// allowNScript increments and sets the window atomically. A crash between
// INCR and EXPIRE would otherwise leave a key with no TTL and permanently
// lock out the caller.
const allowNScript = `
local n = redis.call('incr', KEYS[1])
if n == 1 then
  redis.call('pexpire', KEYS[1], ARGV[1])
end
return n
`

// allowN implements one fixed window atomically.
func (l *AuthRateLimiter) allowN(ctx context.Context, key string, limit int64) (bool, error) {
	n, err := l.redis.Eval(ctx, allowNScript, []string{key}, rateLimitWindow.Milliseconds()).Int64()
	if err != nil {
		// Fail open on Redis errors.
		return true, err
	}
	return n <= limit, nil
}

func userIDFromContext(ctx context.Context) int64 {
	claims, ok := jwtMiddleware.FromContext(ctx)
	if !ok {
		return 0
	}
	mapped, ok := claims.(jwt5.MapClaims)
	if !ok {
		return 0
	}
	switch value := mapped["user_id"].(type) {
	case float64:
		return int64(value)
	case int64:
		return value
	case string:
		id, _ := strconv.ParseInt(value, 10, 64)
		return id
	default:
		return 0
	}
}

// clientIP extracts the client IP from the HTTP request, stripping the port.
// Forwarded headers are only used when the deployment explicitly sets
// TRUST_PROXY_HEADERS=true; otherwise a client can spoof X-Forwarded-For.
func clientIP(ctx context.Context) string {
	req, ok := khttp.RequestFromServerContext(ctx)
	if !ok || req == nil {
		return ""
	}
	if strings.EqualFold(strings.TrimSpace(os.Getenv("TRUST_PROXY_HEADERS")), "true") {
		if forwarded := req.Header.Get("X-Forwarded-For"); forwarded != "" {
			if first := strings.TrimSpace(strings.Split(forwarded, ",")[0]); first != "" {
				return first
			}
		}
	}
	return parseClientIP(req.RemoteAddr)
}

func parseClientIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err == nil {
		return host
	}
	return remoteAddr
}

// requestUsername pulls the login account from the decoded request so the
// per-account window can be applied.
func requestUsername(req interface{}) string {
	switch r := req.(type) {
	case *pb.LoginRequest:
		return r.GetUsername()
	default:
		return ""
	}
}
