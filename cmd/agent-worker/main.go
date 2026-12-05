package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/adapters"
	"github.com/fyerfyer/nonoka-im/internal/agent/app"
	"github.com/fyerfyer/nonoka-im/internal/agent/app/admin"
	"github.com/fyerfyer/nonoka-im/internal/agent/bootstrap"
	"github.com/fyerfyer/nonoka-im/internal/agent/credential"
	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/eino"
	"github.com/fyerfyer/nonoka-im/internal/agent/executor"
	"github.com/fyerfyer/nonoka-im/internal/agent/fakeruntime"
	"github.com/fyerfyer/nonoka-im/internal/agent/maintenance"
	agentmcp "github.com/fyerfyer/nonoka-im/internal/agent/mcp"
	agentmetrics "github.com/fyerfyer/nonoka-im/internal/agent/metrics"
	agentport "github.com/fyerfyer/nonoka-im/internal/agent/port"
	"github.com/fyerfyer/nonoka-im/internal/agent/ratelimit"
	"github.com/fyerfyer/nonoka-im/internal/agent/runtimecache"
	agentskills "github.com/fyerfyer/nonoka-im/internal/agent/skills"
	agentstore "github.com/fyerfyer/nonoka-im/internal/agent/store"
	"github.com/fyerfyer/nonoka-im/internal/agent/sweeper"
	"github.com/fyerfyer/nonoka-im/internal/agent/tools"
	"github.com/fyerfyer/nonoka-im/internal/agent/tools/builtin"
	"github.com/fyerfyer/nonoka-im/internal/agent/worker"
	"github.com/fyerfyer/nonoka-im/internal/audit"
	"github.com/fyerfyer/nonoka-im/internal/authz"
	"github.com/fyerfyer/nonoka-im/internal/conf"
	"github.com/fyerfyer/nonoka-im/internal/data"
	agentdata "github.com/fyerfyer/nonoka-im/internal/data/agent"
	imdata "github.com/fyerfyer/nonoka-im/internal/data/im"
	platformdata "github.com/fyerfyer/nonoka-im/internal/data/platform"
	"github.com/fyerfyer/nonoka-im/internal/envguard"
	"github.com/fyerfyer/nonoka-im/internal/httpx"
	imapp "github.com/fyerfyer/nonoka-im/internal/im/app"
	imgroup "github.com/fyerfyer/nonoka-im/internal/im/group"
	"github.com/fyerfyer/nonoka-im/internal/im/search"
	mongostore "github.com/fyerfyer/nonoka-im/internal/im/storage/mongo"
	kafkax "github.com/fyerfyer/nonoka-im/internal/kafka"
	"github.com/fyerfyer/nonoka-im/internal/llm"
	"github.com/fyerfyer/nonoka-im/internal/logging"
	"github.com/fyerfyer/nonoka-im/internal/messaging/httpclient"
	messagingim "github.com/fyerfyer/nonoka-im/internal/messaging/im"
	messagingmongo "github.com/fyerfyer/nonoka-im/internal/messaging/mongo"
	"github.com/fyerfyer/nonoka-im/internal/metrics/dbpool"
	"github.com/fyerfyer/nonoka-im/internal/realtime"
	"github.com/fyerfyer/nonoka-im/internal/server"

	"github.com/cloudwego/eino/adk/middlewares/skill"
	"github.com/go-kratos/kratos/v2"
	"github.com/go-kratos/kratos/v2/config"
	"github.com/go-kratos/kratos/v2/config/file"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/go-kratos/kratos/v2/transport"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var flagconf string

func init() {
	flag.StringVar(&flagconf, "conf", "../../configs", "config path, eg: -conf config.yaml")
}

func main() {
	flag.Parse()
	loadDotEnv(".env")
	logger := logging.WithLevel(log.NewStdLogger(os.Stdout))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	c := config.New(config.WithSource(file.NewSource(flagconf)))
	defer c.Close()
	if err := c.Load(); err != nil {
		panic(err)
	}
	var bc conf.Bootstrap
	if err := c.Scan(&bc); err != nil {
		panic(err)
	}
	secrets := bootstrap.ApplyEnv(&bc)
	if err := (envguard.Options{
		Env:   os.Getenv("NONOKA_ENV"),
		Warnf: log.NewHelper(logger).Warnf,
	}).Validate(
		envguard.Secret{Name: "AGENT_WORKER_JWT_SECRET", Required: true, MinLength: 32},
		envguard.Secret{Name: "AGENT_SECRET_KEY", Required: true, MinLength: 32},
		envguard.Secret{Name: "INTERNAL_PUSH_TOKEN", Required: true, MinLength: 32},
	); err != nil {
		panic(err)
	}
	if err := bootstrap.Normalize(&bc, secrets); err != nil {
		panic(err)
	}
	aw := bc.AgentWorker

	shutdownTelemetry, err := bootstrap.InitTracer(ctx, bc.Observability.OtlpTracesEndpoint)
	if err != nil {
		panic(err)
	}
	defer shutdownTelemetry()

	agentMetrics := agentmetrics.New()
	dataLayer, cleanup, err := data.NewData(bc.Data)
	if err != nil {
		panic(err)
	}
	defer cleanup()
	if sqlDB, dbErr := dataLayer.DB().DB(); dbErr == nil {
		_ = dbpool.RegisterPoolMetrics(agentMetrics.Registry, sqlDB, "agent-worker")
	}

	mongoClient, err := mongo.Connect(options.Client().ApplyURI(bc.Data.Mongodb.Uri))
	if err != nil {
		panic(fmt.Errorf("connect mongo: %w", err))
	}
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		_ = mongoClient.Disconnect(shutdownCtx)
	}()
	pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
	if err := mongoClient.Ping(pingCtx, nil); err != nil {
		pingCancel()
		panic(fmt.Errorf("ping mongo: %w", err))
	}
	pingCancel()
	mongoDB := mongoClient.Database(bc.Data.Mongodb.Database)

	az, err := authz.NewOpenFGAFromEnvWithOptions(authz.CacheOptions{
		PositiveTTL: envDuration("OPENFGA_CACHE_TTL", 30*time.Second),
		DenyTTL:     envDuration("OPENFGA_CACHE_DENY_TTL", 2*time.Second),
		MaxEntries:  envInt("OPENFGA_CACHE_MAX_ENTRIES", 100000),
		Disabled:    envBool("OPENFGA_CACHE_DISABLED", false),
	})
	if err != nil {
		panic(err)
	}
	az.AttachInvalidationBus(ctx, authz.NewRedisInvalidationBus(dataLayer.Redis))
	agentMetrics.Registry.MustRegister(az.Collector())
	store := agentdata.NewStore(dataLayer.DB())
	registry := platformdata.NewStore(dataLayer.DB())
	// Reconcile virtual queue counters before workers start; the migration
	// backfills them, and this also repairs a previous process that crashed
	// between a run transition and its head update.
	repairCtx, repairCancel := context.WithTimeout(ctx, 10*time.Second)
	if err := store.RepairQueueHeads(repairCtx); err != nil {
		logger.Log(log.LevelWarn, "msg", fmt.Sprintf("repair agent queue heads: %v", err))
	}
	repairCancel()

	runtimeCache := runtimecache.New(runtimecache.Options{
		AgentTTL:   envDuration("AGENT_RUNTIME_CACHE_AGENT_TTL", 15*time.Second),
		ModelTTL:   envDuration("AGENT_RUNTIME_CACHE_MODEL_TTL", 15*time.Second),
		MCPTTL:     envDuration("AGENT_RUNTIME_CACHE_MCP_TTL", 30*time.Second),
		MaxEntries: envInt("AGENT_RUNTIME_CACHE_MAX_ENTRIES", 10000),
		Metrics:    agentMetrics,
	})
	runtimeInvalidator := runtimecache.NewInvalidator(dataLayer.Redis, runtimeCache, logger)

	sealKey, err := credential.SealKeyFromEnv()
	if err != nil {
		sealKey = []byte(secrets.SecretKey)
	}
	if len(sealKey) < 32 {
		panic("AGENT_SECRET_KEY must contain at least 32 bytes")
	}
	llmCfg := llm.ConfigFromEnv()
	// The fake runtime never calls a provider, so a lab deployment should not
	// need a real provider secret just to resolve the catalog endpoint.
	llmCfg.AllowMissingKey = envBool("AGENT_FAKE_RUNTIME", false)
	if preferred := strings.TrimSpace(aw.BootstrapModel); preferred != "" && preferred != llmCfg.Seed.ModelKey {
		llmCfg.Seed.ModelKey = preferred
		if strings.TrimSpace(os.Getenv("LLM_BOOTSTRAP_DISPLAY_NAME")) == "" {
			llmCfg.Seed.DisplayName = preferred
		}
	}
	modelSvc := llm.NewService(registry, az, llm.EnvKeyResolver{}, llmCfg)
	var seedModelID int64
	var seedModelKey string
	if model, serr := modelSvc.Bootstrap(ctx); serr != nil {
		logger.Log(log.LevelWarn, "msg", fmt.Sprintf("bootstrap model catalog: %v", serr))
	} else if model != nil {
		seedModelID, seedModelKey = int64(model.ID), model.ModelKey
	}
	var rateLimiter app.RateLimiter
	if envBool("AGENT_RATE_LIMIT_ENABLED", false) {
		rateLimiter = ratelimit.NewRedisLimiter(dataLayer.Redis, ratelimit.Config{
			RequestPerMinute: envInt("AGENT_RATE_LIMIT_RPM", 60),
			TokenPerMinute:   envInt("AGENT_RATE_LIMIT_TPM", 200000),
			Window:           time.Minute,
		})
	}
	var usageBuffer *app.UsageBuffer
	if envBool("AGENT_USAGE_BUFFER_ENABLED", true) {
		usageBuffer = app.NewUsageBuffer(store, app.UsageBufferConfig{
			FlushInterval: envDuration("AGENT_USAGE_FLUSH_INTERVAL", time.Second),
			BatchSize:     envInt("AGENT_USAGE_FLUSH_BATCH", 512),
			MaxPending:    envInt("AGENT_USAGE_MAX_PENDING", 10000),
			Metrics:       agentMetrics,
			Log:           log.NewHelper(logger),
		})
	}
	quotaService := app.NewQuotaService(store, app.QuotaConfig{
		Timezone: envString("AGENT_QUOTA_TIMEZONE", "Asia/Shanghai"),
		User: domain.QuotaLimits{
			MaxConcurrentRuns: envInt("AGENT_USER_MAX_CONCURRENT_RUNS", 2),
			DailyRuns:         envInt("AGENT_USER_DAILY_RUNS", 200),
			DailyTokens:       int64(envInt("AGENT_USER_DAILY_TOKENS", 2_000_000)),
			DailyCostUSD:      envFloat("AGENT_USER_DAILY_COST_USD", 5),
			MonthlyTokens:     int64(envInt("AGENT_USER_MONTHLY_TOKENS", 20_000_000)),
			MonthlyCostUSD:    envFloat("AGENT_USER_MONTHLY_COST_USD", 50),
			MaxToolTurns:      envInt("AGENT_USER_MAX_TOOL_TURNS", 8),
		},
		Agent: domain.QuotaLimits{
			MaxConcurrentRuns: envInt("AGENT_MAX_CONCURRENT_RUNS", 4),
			DailyRuns:         envInt("AGENT_DAILY_RUNS", 500),
			DailyTokens:       int64(envInt("AGENT_DAILY_TOKENS", 5_000_000)),
			DailyCostUSD:      envFloat("AGENT_DAILY_COST_USD", 10),
			MonthlyTokens:     int64(envInt("AGENT_MONTHLY_TOKENS", 50_000_000)),
			MonthlyCostUSD:    envFloat("AGENT_MONTHLY_COST_USD", 100),
			MaxToolTurns:      envInt("AGENT_MAX_TOOL_TURNS", 8),
		},
		MaxSessionQueued: envInt("AGENT_MAX_SESSION_QUEUED", 3),
		// The global cap is a soft admission guard now; it no longer serializes
		// every dispatcher on one advisory lock. Keep it high enough for a
		// multi-replica worker pool to drain a burst without deferring runs.
		MaxGlobalQueued:      envInt("AGENT_MAX_GLOBAL_QUEUED", 10000),
		UsageCacheTTL:        time.Duration(envInt("AGENT_QUOTA_USAGE_CACHE_MS", 2000)) * time.Millisecond,
		MonthlyUsageCacheTTL: time.Duration(envInt("AGENT_QUOTA_MONTHLY_CACHE_MS", 10000)) * time.Millisecond,
		RateLimiter:          rateLimiter,
		RateLimitFailClosed:  envBool("AGENT_RATE_LIMIT_FAIL_CLOSED", false),
		Metrics:              agentMetrics,
	})
	quotaService.UsageBuffer = usageBuffer

	replySender := &adapters.Sender{
		Client: &httpclient.Client{BaseURL: aw.ImHttpUrl, HTTP: httpx.NewClient(httpx.DefaultPoolConfig(), 30*time.Second)},
		TokenIssuer: func(agentID, botID int64, topic string) (string, error) {
			return credential.Sign(secrets.JWTSecret, agentID, botID, topic)
		},
	}
	groupMembers := imgroup.NewService(imdata.NewGroupMemberRepo(dataLayer.DB(), logger), dataLayer.Redis, logger)
	directory := &adapters.Directory{
		Groups:  imdata.NewGroupRepo(dataLayer.DB(), logger),
		Members: groupMembers,
		Users:   imdata.NewAuthRepo(dataLayer.DB(), dataLayer.Redis, logger),
	}

	messageStorage := mongostore.NewStore(mongoDB, logger)
	searchIndex, err := search.NewIndex(bc.Search, mongoDB)
	if err != nil {
		logger.Log(log.LevelWarn, "msg", fmt.Sprintf("search backend disabled: %v", err))
	}
	if client, ok := searchIndex.(*search.Client); ok && client.Enabled() {
		if err := client.EnsureIndex(ctx); err != nil {
			logger.Log(log.LevelWarn, "msg", fmt.Sprintf("search index setup deferred: %v", err))
		}
	}
	query := &imapp.QueryService{
		Reader: messageStorage, Search: searchIndex, Authorizer: az,
		MemberChecker: directory.Groups, Bots: dataLayer, Log: log.NewHelper(logger),
	}
	imReader := messagingim.NewReader(query)
	fileStore := mongostore.NewFileStore(mongoDB)
	toolsBackend := &app.MessageTools{
		Reader:     adapters.Messages{Reader: imReader},
		Authorizer: az,
		Sender:     replySender,
		Files:      adapters.Files{Reader: messagingmongo.NewFiles(fileStore)},
		Directory:  directory,
		Citations:  adapters.Citations{Store: store},
	}
	mcpProvider := &agentmcp.Provider{
		Store: registry, Sealer: credential.EnvSealer{Key: sealKey}, Guard: agentmcp.NewGuardFromEnv(),
		ToolGuard: az, IdleTTL: 10 * time.Minute, MaxClients: 64,
		MaxConcurrentCalls:     envInt("MCP_MAX_CONCURRENT_CALLS", 64),
		MaxConcurrentPerServer: envInt("MCP_MAX_CONCURRENT_PER_SERVER", 8),
		CircuitFailures:        envInt("MCP_CIRCUIT_FAILURES", 5),
		CircuitCooldown:        envDuration("MCP_CIRCUIT_COOLDOWN", 30*time.Second),
		Metrics:                agentMetrics,
	}
	defer mcpProvider.Close()

	builtinRegistry := builtin.NewRegistry(toolsBackend, az, 8192)
	modelPool := httpx.DefaultPoolConfig()
	// Non-streaming provider calls can spend a long time generating before
	// response headers; the run context still enforces the overall deadline.
	modelPool.ResponseHeaderTimeout = 120 * time.Second
	modelHTTP := httpx.NewClient(modelPool, 0)
	deps := eino.Deps{
		MCPToolProvider: mcpProvider.Tools,
		ToolCatalog:     builtinRegistry,
		Metrics:         agentMetrics,
		SkillBackendFactory: func(bindings []agentport.SkillBinding) (skill.Backend, error) {
			return agentskills.NewBackend(registry, bindings), nil
		},
		Checkpoints: &agentstore.CheckPoints{Store: store},
		Ledger:      store,
		HTTPClient:  modelHTTP,
		ProviderRetry: eino.ProviderRetryConfig{
			MaxRetries: envInt("LLM_RETRY_MAX", 2),
			BaseDelay:  envDuration("LLM_RETRY_BASE_DELAY", 500*time.Millisecond),
			MaxDelay:   envDuration("LLM_RETRY_MAX_DELAY", 8*time.Second),
		},
		ProviderCapacity: eino.ProviderCapacityConfig{
			MaxConcurrency:  envInt("LLM_PROVIDER_MAX_CONCURRENCY", 64),
			CircuitFailures: envInt("LLM_PROVIDER_CIRCUIT_FAILURES", 5),
			CircuitCooldown: envDuration("LLM_PROVIDER_CIRCUIT_COOLDOWN", 30*time.Second),
		},
		MarkSideEffect: func(ctx context.Context, rc tools.RunContext) error {
			ok, err := store.MarkRunSideEffect(ctx, rc.RunID, rc.AttemptID)
			if err != nil {
				return err
			}
			if !ok {
				return domain.ErrRunState
			}
			return nil
		},
	}
	for _, t := range builtinRegistry.Tools() {
		deps.Tools = append(deps.Tools, t)
	}
	var rt agentport.Runtime
	if envBool("AGENT_FAKE_RUNTIME", false) {
		logger.Log(log.LevelWarn, "msg", "AGENT_FAKE_RUNTIME is enabled; model calls are disabled")
		rt = fakeruntime.New(envDuration("AGENT_FAKE_RUNTIME_DELAY", 150*time.Millisecond))
	} else {
		engine, err := eino.New(ctx, deps)
		if err != nil {
			panic(err)
		}
		rt = engine
	}

	gatewayGRPC := strings.TrimSpace(os.Getenv("GATEWAY_GRPC_ADDR"))
	gatewayAddrs := make([]string, 0, 2)
	for _, addr := range strings.Split(gatewayGRPC, ",") {
		if addr = strings.TrimSpace(addr); addr != "" {
			gatewayAddrs = append(gatewayAddrs, addr)
		}
	}
	if len(gatewayAddrs) == 0 && bc.Dispatch != nil {
		for _, node := range bc.Dispatch.Gateways {
			if addr := strings.TrimSpace(node.GetGatewayGrpcAddr()); addr != "" {
				gatewayAddrs = append(gatewayAddrs, addr)
			}
		}
	}
	var runTransport realtime.RunEventTransport
	var eventBatcher *realtime.RunEventBatcher
	if len(gatewayAddrs) > 0 {
		pusher, err := realtime.NewGatewayPusher(gatewayAddrs, logger)
		if err != nil {
			panic(err)
		}
		nodeTTL := 30 * time.Second
		if bc.Dispatch != nil && bc.Dispatch.NodeTtl != nil {
			nodeTTL = bc.Dispatch.NodeTtl.AsDuration()
		}
		router := realtime.NewGatewayRouter(dataLayer.Redis, nodeTTL, logger)
		if err := router.Start(ctx); err != nil {
			panic(fmt.Errorf("start gateway router: %w", err))
		}
		defer func() { _ = router.Stop() }()
		pusher.SetRouter(router)
		eventBatcher = realtime.NewRunEventBatcher(pusher, realtime.RunEventBatcherConfig{
			FlushInterval: envDuration("AGENT_STREAM_BATCH_FLUSH", 10*time.Millisecond),
			MaxEvents:     envInt("AGENT_STREAM_BATCH_EVENTS", 64),
			MaxBytes:      envInt("AGENT_STREAM_BATCH_BYTES", 256<<10),
		}, logger)
		runTransport = eventBatcher
	}
	broadcaster := realtime.NewRunBroadcaster(
		realtime.NewRedisRunEventStore(dataLayer.Redis),
		runTransport,
		func(ctx context.Context, event realtime.RunEvent) error {
			return store.AppendRunStep(ctx, &domain.AgentRunStep{
				RunID: event.RunID, Seq: event.Seq, Type: string(event.Type), Tool: event.Tool,
				ToolCallID: event.ToolCallID, Summary: event.Summary, Status: event.Status,
				CreatedAt: time.Now(),
			})
		},
		logger,
	)
	broadcaster.OnEvent = func(event realtime.RunEvent) {
		agentMetrics.ObserveStreamEvent(string(event.Type))
	}
	// Coalesce token deltas so the Eino stream reader is not blocked on a
	// Redis INCR + gateway gRPC round trip for every chunk. Durable and
	// terminal events still flush the buffer synchronously.
	broadcaster.DeltaFlushInterval = envDuration("AGENT_STREAM_DELTA_FLUSH", 25*time.Millisecond)
	if eventBatcher != nil {
		// Registered before broadcaster.Close so LIFO shutdown flushes the
		// broadcaster into the batcher first, then drains the batcher to gRPC.
		defer eventBatcher.Close()
	}
	defer broadcaster.Close()

	harness := &app.Harness{
		Store: store, Runtime: rt, Authorizer: az, Sender: replySender, MaxAttempts: int(aw.MaxAttempts),
		Files: toolsBackend.Files, Quota: quotaService, Stream: broadcaster, Audience: directory,
		StreamGroupAudience: envBool("AGENT_STREAM_GROUP_AUDIENCE", false),
		Metrics:             agentMetrics, Log: log.NewHelper(logger),
	}
	quotaNotifier := &app.QuotaNotifier{Quota: quotaService, Sender: replySender}
	fairEnabled := !aw.GetDisableFairScheduler() && !envBool("AGENT_FAIR_SCHEDULER_DISABLED", false)
	fairHeadsPerPoll := int(aw.GetFairHeadsPerPoll())
	if fairHeadsPerPoll <= 0 {
		fairHeadsPerPoll = 64
	}
	fairHeadsPerPoll = envInt("AGENT_FAIR_HEADS_PER_POLL", fairHeadsPerPoll)
	fairRunsPerAgent := int(aw.GetFairRunsPerAgent())
	if fairRunsPerAgent <= 0 {
		fairRunsPerAgent = 4
	}
	fairRunsPerAgent = envInt("AGENT_FAIR_RUNS_PER_AGENT", fairRunsPerAgent)
	fairStarvation := 60 * time.Second
	if d := aw.GetFairStarvationThreshold(); d != nil && d.AsDuration() > 0 {
		fairStarvation = d.AsDuration()
	}
	fairStarvation = envDuration("AGENT_FAIR_STARVATION_THRESHOLD", fairStarvation)
	exec := &executor.Executor{
		Store: runtimecache.WrapStore(store, runtimeCache), Registry: runtimecache.WrapRegistry(registry, runtimeCache),
		Models: runtimecache.WrapModels(modelSvc, runtimeCache), Authorizer: az, Harness: harness,
		Reader: toolsBackend.Reader,
		Quota:  quotaService, Notifier: quotaNotifier,
		MaxAttempts: int(aw.MaxAttempts), RunTimeout: aw.RunTimeout.AsDuration(),
		Lease: aw.Lease.AsDuration(), Heartbeat: aw.Heartbeat.AsDuration(),
		StarvationThreshold: fairStarvation,
		Stream:              broadcaster, Metrics: agentMetrics,
		SearchEnabled: searchIndex != nil, Log: log.NewHelper(logger),
	}
	auditSvc := audit.NewService(registry)
	auditRelay := &audit.Relay{
		Events:    registry,
		Outbox:    registry,
		Log:       log.NewHelper(logger),
		BatchSize: envInt("AUDIT_OUTBOX_BATCH_SIZE", 50),
		Interval:  envDuration("AUDIT_OUTBOX_RELAY_INTERVAL", 2*time.Second),
	}
	replyReconciler := &app.ReplyReconciler{
		Store:     store,
		Resolver:  adapters.ReplyResolver{Reader: imReader},
		Interval:  envDuration("AGENT_REPLY_RECONCILE_INTERVAL", 10*time.Second),
		BatchSize: envInt("AGENT_REPLY_RECONCILE_BATCH", 100),
		Log:       log.NewHelper(logger),
	}
	mcpAdmin := admin.NewMCPService(registry, az, mcpProvider, credential.EnvSealer{Key: sealKey}, auditSvc, logger)
	mcpAdmin.Metrics = agentMetrics
	mcpAdmin.Cache = runtimeInvalidator
	dispatcher := &worker.Dispatcher{
		Store: store, Authorizer: az, Reader: toolsBackend.Reader,
		Quota: quotaService, Notifier: quotaNotifier, Metrics: agentMetrics, Log: log.NewHelper(logger),
	}
	sweeperRunner := &sweeper.Sweeper{
		Store: store, Metrics: agentMetrics, Log: log.NewHelper(logger),
		Interval: aw.SweepInterval.AsDuration(), MaxAttempts: int(aw.MaxAttempts),
		Reconcile: exec.ReconcileTerminal,
	}

	maintenanceRunner := &maintenance.Runner{
		Locker: store, Metrics: agentMetrics, Log: log.NewHelper(logger),
		Tasks: []maintenance.Task{
			{
				Name: "terminal-event-reconcile", Interval: envDuration("AGENT_TERMINAL_EVENT_RECONCILE_INTERVAL", 30*time.Second), Timeout: 30 * time.Second,
				Run: func(ctx context.Context) error {
					ids, err := store.UnemittedTerminalRuns(ctx, time.Now().Add(-24*time.Hour), 100)
					if err != nil {
						return err
					}
					for _, runID := range ids {
						if err := exec.ReconcileTerminal(ctx, runID); err != nil {
							log.NewHelper(logger).Warnf("reconcile terminal event for run %d: %v", runID, err)
						}
					}
					return nil
				},
			},
			{
				Name: "mcp-health", Interval: envDuration("AGENT_MCP_HEALTH_INTERVAL", 5*time.Minute), Timeout: 2 * time.Minute,
				Run: func(ctx context.Context) error { mcpAdmin.HealthCheckAll(ctx); return nil },
			},
			{
				Name: "reply-reconcile", Interval: envDuration("AGENT_REPLY_RECONCILE_INTERVAL", 10*time.Second), Timeout: 30 * time.Second,
				Run: func(ctx context.Context) error {
					_, err := replyReconciler.Reconcile(ctx)
					return err
				},
			},
			{
				Name: "audit-retention", Interval: 24 * time.Hour, Timeout: 30 * time.Minute,
				Run: func(ctx context.Context) error {
					days := envInt("AUDIT_RETENTION_DAYS", 365)
					if days <= 0 {
						return nil
					}
					cutoff := time.Now().AddDate(0, 0, -days)
					n, err := registry.PurgeAuditEvents(ctx, cutoff, 5000)
					if err == nil && n > 0 {
						logger.Log(log.LevelInfo, "msg", fmt.Sprintf("audit retention purge removed %d events", n))
					}
					return err
				},
			},
			{
				Name: "agent-retention", Interval: envDuration("AGENT_RETENTION_INTERVAL", time.Hour), Timeout: 30 * time.Minute,
				Run: func(ctx context.Context) error {
					return runAgentRetention(ctx, store, agentMetrics, logger)
				},
			},
			{
				Name: "agent-usage-reconcile", Interval: 24 * time.Hour, Timeout: 30 * time.Minute,
				Run: func(ctx context.Context) error {
					if !envBool("AGENT_USAGE_RECONCILE_ENABLED", true) {
						return nil
					}
					day := quotaService.Day(time.Now().AddDate(0, 0, -1))
					result, err := store.ReconcileUsageDaily(ctx, day)
					if err == nil {
						logger.Log(log.LevelInfo, "msg", fmt.Sprintf("usage reconcile day=%s events=%d rows=%d tokens=%d/%d cost=%.6f",
							result.Day.Format("2006-01-02"), result.Events, result.Rows, result.InputTokens, result.OutputTokens, result.CostUSD))
					}
					return err
				},
			},
			{
				Name: "agent-queue-repair", Interval: envDuration("AGENT_QUEUE_REPAIR_INTERVAL", 30*time.Second), Timeout: 10 * time.Second,
				Run: func(ctx context.Context) error { return store.RepairQueueHeads(ctx) },
			},
		},
	}
	if usageBuffer != nil {
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = usageBuffer.Close(closeCtx)
		}()
	}

	if expected := int(bc.Data.Kafka.Partitions); expected > 0 {
		strict := envBool("AGENT_KAFKA_STRICT_PARTITIONS", false)
		if envBool("AGENT_KAFKA_ENSURE_TOPICS", false) {
			replication := envInt("KAFKA_REPLICATION_FACTOR", 1)
			topics := []string{bc.Data.Kafka.Topic}
			dlq := bc.Data.Kafka.DlqTopic
			if dlq == "" {
				dlq = bc.Data.Kafka.Topic + "-dlq"
			}
			topics = append(topics, dlq)
			if bc.Data.Kafka.GetDlqReplayEnabled() {
				park := bc.Data.Kafka.GetDlqParkTopic()
				if park == "" {
					park = dlq + "-parked"
				}
				topics = append(topics, park)
			}
			ensureCtx, ensureCancel := context.WithTimeout(ctx, 20*time.Second)
			for _, topic := range topics {
				err := kafkax.EnsureTopicAtLeast(ensureCtx, bc.Data.Kafka.Brokers, kafkax.TopicSpec{
					Topic: topic, Partitions: expected, ReplicationFactor: replication,
				})
				if err != nil {
					logger.Log(log.LevelWarn, "msg", fmt.Sprintf("agent kafka topic ensure %s: %v", topic, err))
				}
			}
			ensureCancel()
		}
		checkCtx, checkCancel := context.WithTimeout(ctx, 5*time.Second)
		partitions, checkErr := kafkax.TopicPartitionCount(checkCtx, bc.Data.Kafka.Brokers, bc.Data.Kafka.Topic)
		checkCancel()
		if checkErr != nil {
			logger.Log(log.LevelWarn, "msg", fmt.Sprintf("kafka partition validation skipped for %s: %v", bc.Data.Kafka.Topic, checkErr))
		} else if partitions < expected {
			message := fmt.Sprintf(
				"kafka topic %s has %d partitions but config expects %d; agent-worker replicas above that limit will sit idle",
				bc.Data.Kafka.Topic, partitions, expected)
			if strict {
				logger.Log(log.LevelError, "msg", message)
				os.Exit(1)
			}
			logger.Log(log.LevelWarn, "msg", message)
		}
	}

	consumer := kafkax.NewConsumer(kafkax.ConsumerConfig{
		Brokers: bc.Data.Kafka.Brokers, Topic: bc.Data.Kafka.Topic, GroupID: bc.Data.Kafka.ConsumerGroup,
		WorkerCount: int(bc.Data.Kafka.WorkerCount), MaxRetries: int(bc.Data.Kafka.MaxRetries),
		TransientMaxRetries: int(bc.Data.Kafka.GetTransientMaxRetries()),
		TransientBackoff:    durationOrZero(bc.Data.Kafka.TransientBackoff),
		HandlerTimeout:      aw.DispatchTimeout.AsDuration(), RetryBackoff: 500 * time.Millisecond,
		DLQTopic: bc.Data.Kafka.DlqTopic, CommitBatchSize: int(bc.Data.Kafka.CommitBatchSize),
		CommitFlushInterval: durationOrZero(bc.Data.Kafka.CommitFlushInterval),
	}, nil, logger)
	// The agent-events DLQ is shared by agent-worker and bot-worker consumer
	// groups. One replayer group (same GroupID) shards the work across
	// instances and never replays the same poison message twice.
	var dlqReplayer *kafkax.DLQReplayer
	if bc.Data.Kafka.GetDlqReplayEnabled() {
		dlqReplayer = kafkax.NewDLQReplayer(kafkax.DLQReplayerConfig{
			Brokers:     bc.Data.Kafka.Brokers,
			SourceTopic: bc.Data.Kafka.Topic,
			DLQTopic:    bc.Data.Kafka.DlqTopic,
			ParkTopic:   bc.Data.Kafka.GetDlqParkTopic(),
			MaxReplays:  int(bc.Data.Kafka.GetDlqMaxReplays()),
			Interval:    durationOrZero(bc.Data.Kafka.DlqReplayInterval),
		}, logger)
	}
	claimBatchSize := int(aw.ClaimBatchSize)
	if claimBatchSize <= 0 {
		claimBatchSize = 16
	}
	claimBatchSize = envInt("AGENT_CLAIM_BATCH_SIZE", claimBatchSize)
	queueMetricsInterval := aw.QueueMetricsInterval.AsDuration()
	if queueMetricsInterval <= 0 {
		queueMetricsInterval = 10 * time.Second
	}
	queueMetricsInterval = envDuration("AGENT_QUEUE_METRICS_INTERVAL", queueMetricsInterval)
	runWorkers := int(aw.RunWorkers)
	if runWorkers <= 0 {
		runWorkers = 8
	}
	runWorkers = envInt("AGENT_RUN_WORKERS", runWorkers)
	batchWorkers := int(aw.GetBatchRunWorkers())
	if batchWorkers <= 0 {
		batchWorkers = 0
	}
	batchWorkers = envInt("AGENT_BATCH_RUN_WORKERS", batchWorkers)
	runner := &worker.Worker{
		Store: store, Dispatcher: dispatcher, Executor: exec, Sweeper: sweeperRunner, Consumer: consumer,
		Metrics: agentMetrics, Log: log.NewHelper(logger),
		RunWorkers: runWorkers, BatchRunWorkers: batchWorkers,
		QueuedPoll:     aw.QueuedPoll.AsDuration(),
		ClaimBatchSize: claimBatchSize,
		FairScheduler:  fairEnabled, FairHeadsPerPoll: fairHeadsPerPoll,
		FairRunsPerAgent: fairRunsPerAgent, FairStarvationThreshold: fairStarvation,
		MetricsEvery: queueMetricsInterval,
		StopGrace:    envDuration("AGENT_SHUTDOWN_GRACE", 30*time.Second),
		Background: []func(context.Context){
			func(ctx context.Context) { groupMembers.StartInvalidationSubscriber(ctx) },
			func(ctx context.Context) { mcpProvider.StartJanitor(ctx, 5*time.Minute) },
			func(ctx context.Context) { runtimeInvalidator.Run(ctx) },
			func(ctx context.Context) {
				if usageBuffer != nil {
					usageBuffer.Start(ctx)
				}
			},
			func(ctx context.Context) { auditRelay.Run(ctx) },
			func(ctx context.Context) { maintenanceRunner.Start(ctx) },
			func(ctx context.Context) {
				if dlqReplayer != nil {
					_ = dlqReplayer.Start(ctx)
				}
			},
		},
	}
	consumer.SetHandler(runner.HandleEvent)

	healthAddr := bc.Observability.HealthAddr
	metricsAddr := bc.Observability.MetricsAddr
	ready := func(ctx context.Context) error {
		if !runner.Ready() {
			return fmt.Errorf("kafka consumer not ready")
		}
		if sqlDB, err := dataLayer.DB().DB(); err == nil {
			if err := sqlDB.PingContext(ctx); err != nil {
				return fmt.Errorf("postgres not ready: %w", err)
			}
		}
		if err := mongoClient.Ping(ctx, nil); err != nil {
			return fmt.Errorf("mongodb not ready: %w", err)
		}
		return nil
	}
	health := server.NewProbeServer("agent-worker-health", healthAddr, nil, ready, logger)
	var metrics *server.ProbeServer
	if metricsAddr != "" && metricsAddr != healthAddr {
		metrics = server.NewProbeServer("agent-worker-metrics", metricsAddr, promhttp.HandlerFor(agentMetrics.Registry, promhttp.HandlerOpts{}), nil, logger)
	}
	servers := []transport.Server{runner, health}
	if metrics != nil {
		servers = append(servers, metrics)
	}
	application := kratos.New(
		kratos.Name("agent-worker"),
		kratos.Logger(logger),
		kratos.StopTimeout(30*time.Second),
		kratos.Server(servers...),
		kratos.BeforeStart(func(ctx context.Context) error {
			if aw.BootstrapOwnerId > 0 && seedModelID <= 0 {
				logger.Log(log.LevelWarn, "msg", "bootstrap agent skipped: no curated model available (configure LLM_BOOTSTRAP_* or add a model in /admin)")
				return nil
			}
			return bootstrap.SeedAgent(ctx, store, az, bootstrap.SeedInput{
				AgentID: aw.BootstrapAgentId, BotID: aw.BootstrapBotId, OwnerID: aw.BootstrapOwnerId,
				Name: aw.BootstrapName, Instruction: aw.BootstrapInstruction,
				ModelID: seedModelID, ModelKey: seedModelKey,
			}, logger)
		}),
	)
	if err := application.Run(); err != nil {
		logger.Log(log.LevelError, "msg", fmt.Sprintf("agent worker: %v", err))
		os.Exit(1)
	}
}

// runAgentRetention performs bounded terminal-run and usage-event retention.
// The maintenance runner already guarantees one replica at a time; this loop
// drains several bounded batches so a large backlog does not take days.
func runAgentRetention(ctx context.Context, store app.RetentionStore, metrics *agentmetrics.Metrics, logger log.Logger) error {
	if !envBool("AGENT_RETENTION_ENABLED", true) {
		return nil
	}
	batch := envInt("AGENT_RETENTION_BATCH", 1000)
	if batch <= 0 {
		batch = 1000
	}
	if batch > domain.MaxRetentionBatchSize {
		batch = domain.MaxRetentionBatchSize
	}
	dryRun := envBool("AGENT_RETENTION_DRY_RUN", false)
	includeTurns := envBool("AGENT_RETENTION_INCLUDE_TURNS", false)
	var archive func(context.Context, domain.RetentionArchiveBatch) error
	if dir := envString("AGENT_RETENTION_ARCHIVE_DIR", ""); dir != "" {
		archive = app.NewFileArchiver(dir).Archive
	}
	if days := envInt("AGENT_RUN_RETENTION_DAYS", 180); days > 0 {
		opts := domain.RunRetentionOptions{
			Cutoff: time.Now().AddDate(0, 0, -days), BatchSize: batch,
			DryRun: dryRun, IncludeTurns: includeTurns,
		}
		for pass := 0; pass < 100; pass++ {
			result, err := store.DeleteExpiredTerminalRuns(ctx, opts, archive)
			if err != nil {
				return err
			}
			observeRetentionCounts(metrics, result.Counts)
			logger.Log(log.LevelInfo, "msg", fmt.Sprintf(
				"agent retention runs=%d steps=%d citations=%d invocations=%d approvals=%d checkpoints=%d turns=%d dry_run=%t",
				result.Counts.Runs, result.Counts.RunSteps, result.Counts.RunCitations,
				result.Counts.ToolInvocations, result.Counts.Approvals, result.Counts.Checkpoints,
				result.Counts.Turns, result.DryRun))
			if dryRun || result.Counts.Runs < int64(batch) {
				break
			}
		}
	}
	if days := envInt("AGENT_USAGE_RETENTION_DAYS", 365); days > 0 {
		cutoff := time.Now().AddDate(0, 0, -days)
		for pass := 0; pass < 100; pass++ {
			result, err := store.DeleteUsageEventsBefore(ctx, cutoff, batch, dryRun)
			if err != nil {
				return err
			}
			if metrics != nil {
				metrics.ObserveRetentionDeleted("agent_usage_events", result.Events)
			}
			if dryRun || result.Events < int64(batch) {
				break
			}
		}
	}
	return nil
}

func observeRetentionCounts(metrics *agentmetrics.Metrics, counts domain.RunRetentionCounts) {
	if metrics == nil {
		return
	}
	metrics.ObserveRetentionDeleted("agent_runs", counts.Runs)
	metrics.ObserveRetentionDeleted("agent_run_steps", counts.RunSteps)
	metrics.ObserveRetentionDeleted("agent_run_citations", counts.RunCitations)
	metrics.ObserveRetentionDeleted("agent_tool_invocations", counts.ToolInvocations)
	metrics.ObserveRetentionDeleted("agent_approvals", counts.Approvals)
	metrics.ObserveRetentionDeleted("agent_checkpoints", counts.Checkpoints)
	metrics.ObserveRetentionDeleted("agent_turns", counts.Turns)
}
