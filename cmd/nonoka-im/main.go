package main

import (
	"context"
	"flag"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/conf"
	"github.com/fyerfyer/nonoka-im/internal/envguard"
	"github.com/fyerfyer/nonoka-im/internal/gateway"
	"github.com/fyerfyer/nonoka-im/internal/llm"
	"github.com/fyerfyer/nonoka-im/internal/logging"

	"github.com/go-kratos/kratos/v2"
	"github.com/go-kratos/kratos/v2/config"
	"github.com/go-kratos/kratos/v2/config/file"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/go-kratos/kratos/v2/middleware/tracing"
	"github.com/go-kratos/kratos/v2/transport/grpc"
	"github.com/go-kratos/kratos/v2/transport/http"

	_ "go.uber.org/automaxprocs"
)

func platformAdminIDs() []int64 {
	raw := strings.TrimSpace(os.Getenv("AGENT_ADMIN_USER_IDS"))
	if raw == "" {
		return nil
	}
	out := make([]int64, 0, 4)
	for _, part := range strings.Split(raw, ",") {
		if id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64); err == nil && id > 0 {
			out = append(out, id)
		}
	}
	return out
}

// go build -ldflags "-X main.Version=x.y.z"
var (
	// Name is the name of the compiled software.
	Name = "nonoka-im"
	// Version is the version of the compiled software.
	Version = "dev"
	// flagconf is the config flag.
	flagconf string
	// nodeID is the unique gateway node ID. Defaults to hostname.
	nodeID string

	id, _ = os.Hostname()
)

func init() {
	flag.StringVar(&flagconf, "conf", "../../configs", "config path, eg: -conf config.yaml")
	flag.StringVar(&nodeID, "node-id", "", "gateway node id, defaults to hostname")
}

func newApp(logger log.Logger, gs *grpc.Server, hs *http.Server, registry *gateway.GatewayRegistry, peerBus *gateway.PeerBus, ws *gateway.WebSocketServer, system *gateway.SystemHTTP, hb gateway.HeartbeatConfig, models *llm.Service, producer *gateway.KafkaProducer) *kratos.App {
	return kratos.New(
		kratos.ID(id),
		kratos.Name(Name),
		kratos.Version(Version),
		kratos.Metadata(map[string]string{}),
		kratos.Logger(logger),
		kratos.StopTimeout(30*time.Second),
		kratos.Server(
			gs,
			hs,
		),
		kratos.BeforeStart(func(ctx context.Context) error {
			if models != nil {
				if err := models.EnsurePlatformAdmins(ctx, platformAdminIDs()); err != nil {
					log.NewHelper(logger).Warnf("bootstrap platform admins: %v", err)
				}
			}
			if peerBus != nil {
				if err := peerBus.Start(ctx); err != nil {
					return err
				}
			}
			if ws != nil {
				ws.Start(ctx)
				idleTimeout := hb.Timeout
				if idleTimeout <= 0 {
					idleTimeout = 90 * time.Second
				}
				interval := hb.Interval
				if interval <= 0 {
					interval = 30 * time.Second
				}
				ws.StartIdleChecker(idleTimeout, interval)
			}
			return nil
		}),
		kratos.AfterStart(func(context.Context) error {
			// Advertise only after the HTTP/WebSocket listeners have started.
			if registry != nil {
				registry.StartHeartbeat()
			}
			return nil
		}),
		kratos.BeforeStop(func(ctx context.Context) error {
			// Fail readiness before unregistering or closing listeners so the
			// load balancer stops sending new clients to this pod.
			if system != nil {
				system.BeginDrain()
			}
			// Stop advertising this gateway first, then let existing WebSocket
			// sessions drain before the cross-node peer bus disappears.
			if registry != nil {
				unregisterCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				registry.Stop(unregisterCtx)
				cancel()
			}
			if ws != nil {
				shutdownCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				err := ws.Shutdown(shutdownCtx)
				cancel()
				if err != nil {
					log.NewHelper(logger).Warnf("websocket drain did not finish cleanly: %v", err)
				}
			}
			return nil
		}),
		kratos.AfterStop(func(context.Context) error {
			// Close shared transports only after HTTP/gRPC and WebSocket handlers
			// have stopped, so no in-flight request can use a closed producer or
			// peer bus.
			if producer != nil {
				runShutdownStep(logger, "close kafka producer", 5*time.Second, func() {
					_ = producer.Close()
				})
			}
			if peerBus != nil {
				runShutdownStep(logger, "stop peer bus", 5*time.Second, peerBus.Stop)
			}
			return nil
		}),
	)
}

// runShutdownStep bounds a close/stop call during shutdown. A step that does
// not finish is logged; the process is already exiting and must not hang.
func runShutdownStep(logger log.Logger, name string, timeout time.Duration, fn func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		log.NewHelper(logger).Warnf("%s did not finish within %s", name, timeout)
	}
}

// weakJWTSecret reports whether the configured HMAC key looks like a demo
// placeholder rather than an operator-generated secret.
func weakJWTSecret(secret string) bool {
	secret = strings.TrimSpace(secret)
	lower := strings.ToLower(secret)
	return len(secret) < 32 ||
		strings.Contains(lower, "change-me") ||
		strings.Contains(lower, "do-not-use-in-production")
}

func envTruthy(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// productionConfigViolations returns the unsafe settings that must reject a
// NONOKA_ENV=production startup. Local/demo profiles keep warnings only, so a
// developer checkout still runs without extra setup.
func productionConfigViolations(bc *conf.Bootstrap, getenv func(string) string) []string {
	var issues []string
	if weakJWTSecret(bc.GetAuth().GetJwtSecret()) {
		issues = append(issues, "auth.jwt_secret is a demo/weak secret; set a random 32+ byte value")
	}
	if len(bc.GetGateway().GetAllowedOrigins()) == 0 {
		issues = append(issues, "gateway.allowed_origins is empty; WebSocket would accept every origin")
	}
	if !envTruthy(getenv("OBSERVABILITY_PPROF_DISABLED")) && strings.TrimSpace(getenv("OBSERVABILITY_PPROF_TOKEN")) == "" {
		issues = append(issues, "pprof is enabled without OBSERVABILITY_PPROF_TOKEN; set the token or OBSERVABILITY_PPROF_DISABLED=1")
	}
	if token := strings.TrimSpace(getenv("INTERNAL_PUSH_TOKEN")); token == "" {
		issues = append(issues, "INTERNAL_PUSH_TOKEN is empty; internal push RPCs would be unauthenticated/disabled")
	} else if envguard.Weak(token) {
		issues = append(issues, "INTERNAL_PUSH_TOKEN is a published demo/weak value")
	}
	// Bot send credentials are verified by the gateway even though the agent
	// worker issues them. A missing value disables that feature; a published
	// demo value must never be accepted in production.
	if secret := strings.TrimSpace(getenv("AGENT_WORKER_JWT_SECRET")); secret != "" && envguard.Weak(secret) {
		issues = append(issues, "AGENT_WORKER_JWT_SECRET is a published demo/weak value")
	}
	if secret := strings.TrimSpace(getenv("AGENT_SECRET_KEY")); secret != "" && envguard.Weak(secret) {
		issues = append(issues, "AGENT_SECRET_KEY is a published demo/weak value")
	}
	if bc.GetData().GetKafka().GetAsync() {
		issues = append(issues, "kafka.async is enabled; gateway would ACK messages before the broker persists them")
	}
	return issues
}

// gatewayNodeConfigIssue detects a gateway whose node id is absent from a
// non-empty static dispatch list. Without an explicit WS/gRPC address such a
// node would advertise another gateway's URL and receive no routed pushes.
func gatewayNodeConfigIssue(bc *conf.Bootstrap) string {
	dispatchConf := bc.GetDispatch()
	if dispatchConf == nil || len(dispatchConf.GetGateways()) == 0 {
		return ""
	}
	node := strings.TrimSpace(os.Getenv("GATEWAY_NODE_ID"))
	if node == "" {
		node = id
	}
	for _, gw := range dispatchConf.GetGateways() {
		if gw.GetNodeId() == node {
			return ""
		}
	}
	if strings.TrimSpace(os.Getenv("GATEWAY_WS_ADDR")) == "" || strings.TrimSpace(os.Getenv("GATEWAY_GRPC_ADDR")) == "" {
		return "GATEWAY_NODE_ID " + strconv.Quote(node) + " is not in dispatch.gateways; set GATEWAY_WS_ADDR and GATEWAY_GRPC_ADDR"
	}
	return ""
}

// validateRuntimeConfig rejects unsafe settings in the production profile.
// Local demos keep working with a loud warning for the same findings.
func validateRuntimeConfig(bc *conf.Bootstrap, logger log.Logger) {
	helper := log.NewHelper(logger)
	issues := productionConfigViolations(bc, os.Getenv)
	production := strings.EqualFold(strings.TrimSpace(os.Getenv("NONOKA_ENV")), "production")
	if production {
		if len(issues) > 0 {
			helper.Fatalf("unsafe production configuration: %s", strings.Join(issues, "; "))
		}
		return
	}
	for _, issue := range issues {
		helper.Warnf("unsafe runtime configuration (allowed outside NONOKA_ENV=production): %s", issue)
	}
}

func main() {
	flag.Parse()
	if nodeID != "" {
		id = nodeID
	}
	logger := log.With(log.NewStdLogger(os.Stdout),
		"ts", log.DefaultTimestamp,
		"caller", log.DefaultCaller,
		"service.id", id,
		"service.name", Name,
		"service.version", Version,
		"trace.id", tracing.TraceID(),
		"span.id", tracing.SpanID(),
	)
	logger = logging.WithLevel(logger)
	c := config.New(
		config.WithSource(
			file.NewSource(flagconf),
		),
	)
	defer c.Close()

	if err := c.Load(); err != nil {
		panic(err)
	}

	var bc conf.Bootstrap
	if err := c.Scan(&bc); err != nil {
		panic(err)
	}
	if bc.Data == nil {
		bc.Data = &conf.Data{}
	}
	conf.ApplyDataEnv(bc.Data)
	if bc.Auth == nil {
		bc.Auth = &conf.Auth{}
	}
	conf.ApplyAuthEnv(bc.Auth)
	validateRuntimeConfig(&bc, logger)
	if issue := gatewayNodeConfigIssue(&bc); issue != "" {
		if strings.EqualFold(strings.TrimSpace(os.Getenv("NONOKA_ENV")), "production") {
			log.NewHelper(logger).Fatalf("unsafe gateway node configuration: %s", issue)
		}
		log.NewHelper(logger).Warnf("gateway node configuration: %s", issue)
	}

	app, cleanup, err := wireApp(bc.Server, bc.Data, bc.Auth, bc.Dispatch, bc.Gateway, bc.Search, logger)
	if err != nil {
		panic(err)
	}
	defer cleanup()

	// start and wait for stop signal
	if err := app.Run(); err != nil {
		panic(err)
	}
}
