//go:build wireinject
// +build wireinject

// The build tag makes sure the stub is not built in the final build.

package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/app"
	"github.com/fyerfyer/nonoka-im/internal/agent/app/admin"
	"github.com/fyerfyer/nonoka-im/internal/agent/credential"
	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentmcp "github.com/fyerfyer/nonoka-im/internal/agent/mcp"
	"github.com/fyerfyer/nonoka-im/internal/agent/runtimecache"
	"github.com/fyerfyer/nonoka-im/internal/alert"
	"github.com/fyerfyer/nonoka-im/internal/audit"
	"github.com/fyerfyer/nonoka-im/internal/authz"
	"github.com/fyerfyer/nonoka-im/internal/biz"
	botadapters "github.com/fyerfyer/nonoka-im/internal/bot/adapters"
	botapp "github.com/fyerfyer/nonoka-im/internal/bot/app"
	botdelivery "github.com/fyerfyer/nonoka-im/internal/bot/delivery"
	botratelimit "github.com/fyerfyer/nonoka-im/internal/bot/ratelimit"
	botstream "github.com/fyerfyer/nonoka-im/internal/bot/stream"
	"github.com/fyerfyer/nonoka-im/internal/conf"
	"github.com/fyerfyer/nonoka-im/internal/data"
	agentdata "github.com/fyerfyer/nonoka-im/internal/data/agent"
	botdata "github.com/fyerfyer/nonoka-im/internal/data/bot"
	imdata "github.com/fyerfyer/nonoka-im/internal/data/im"
	platformdata "github.com/fyerfyer/nonoka-im/internal/data/platform"
	"github.com/fyerfyer/nonoka-im/internal/gateway"
	"github.com/fyerfyer/nonoka-im/internal/httpapi"
	imapp "github.com/fyerfyer/nonoka-im/internal/im/app"
	imgroup "github.com/fyerfyer/nonoka-im/internal/im/group"
	"github.com/fyerfyer/nonoka-im/internal/im/search"
	mongostore "github.com/fyerfyer/nonoka-im/internal/im/storage/mongo"
	"github.com/fyerfyer/nonoka-im/internal/llm"
	"github.com/fyerfyer/nonoka-im/internal/messaging"
	messagingim "github.com/fyerfyer/nonoka-im/internal/messaging/im"
	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/fyerfyer/nonoka-im/internal/metrics/dbpool"
	"github.com/fyerfyer/nonoka-im/internal/realtime"
	"github.com/fyerfyer/nonoka-im/internal/server"
	"github.com/fyerfyer/nonoka-im/internal/service"

	"github.com/go-kratos/kratos/v2"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/google/wire"
	"github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"gorm.io/gorm"
)

// provideKafkaConfig returns Kafka configuration from the config file, falling
// back to environment variables and sensible defaults. By default the producer
// operates synchronously (Async=false) so that Gateway only ACKs clients after
// Kafka has acknowledged the message.
func provideKafkaConfig(confData *conf.Data) gateway.KafkaConfig {
	var cfg gateway.KafkaConfig
	if confData != nil && confData.Kafka != nil {
		cfg = gateway.KafkaConfigFromProto(confData.Kafka)
	}

	// Environment variables override config file values.
	if brokers := os.Getenv("KAFKA_BROKERS"); brokers != "" {
		cfg.Brokers = nil
		for _, b := range strings.Split(brokers, ",") {
			if b = strings.TrimSpace(b); b != "" {
				cfg.Brokers = append(cfg.Brokers, b)
			}
		}
	}
	if topic := os.Getenv("KAFKA_TOPIC"); topic != "" {
		cfg.Topic = topic
	}

	if len(cfg.Brokers) == 0 {
		cfg.Brokers = []string{"127.0.0.1:9092"}
	}
	if cfg.Topic == "" {
		cfg.Topic = "im-messages"
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 100
	}
	return cfg
}

// provideNodeIDString returns the unique node ID as a plain string.
// This is used by gateway.SessionManager which expects a string.
func provideNodeIDString() string {
	nodeID := os.Getenv("GATEWAY_NODE_ID")
	if nodeID == "" {
		nodeID = id
	}
	if nodeID == "" {
		nodeID, _ = os.Hostname()
	}
	if nodeID == "" {
		nodeID = "gateway-0"
	}
	return nodeID
}

// NodeID is a unique identifier for a gateway node, used to disambiguate
// wire providers that would otherwise have the same type.
type NodeID string

// provideNodeID returns the unique node ID as a typed NodeID.
func provideNodeID() NodeID {
	return NodeID(provideNodeIDString())
}

// GatewayURL is the WebSocket endpoint advertised to clients.
type GatewayURL string

// provideGatewayURL derives the WebSocket URL from environment or config.
// GATEWAY_WS_ADDR always wins; the static dispatch list is only a fallback.
func provideGatewayURL(dispatchConf *conf.Dispatch, nodeID NodeID) GatewayURL {
	if wsAddr := strings.TrimSpace(os.Getenv("GATEWAY_WS_ADDR")); wsAddr != "" {
		return GatewayURL(wsAddr)
	}
	id := string(nodeID)
	if dispatchConf != nil {
		for _, gw := range dispatchConf.Gateways {
			if gw.NodeId == id && gw.GatewayUrl != "" {
				return GatewayURL(gw.GatewayUrl)
			}
		}
	}
	// A node missing from the static list must supply its own address. Falling
	// back to gateways[0] makes gateway-3 silently advertise gateway-1's URL.
	if dispatchConf != nil && len(dispatchConf.Gateways) > 0 && dispatchConf.Gateways[0].GatewayUrl != "" {
		return GatewayURL(dispatchConf.Gateways[0].GatewayUrl)
	}
	return "ws://localhost:8000/ws"
}

// GatewayGrpcAddr is the gRPC endpoint advertised to other services (msgworker).
type GatewayGrpcAddr string

// provideGatewayGrpcAddr derives the gRPC address from environment or config.
// GATEWAY_GRPC_ADDR always wins; the static list and server.grpc are fallbacks.
func provideGatewayGrpcAddr(dispatchConf *conf.Dispatch, serverConf *conf.Server, nodeID NodeID) GatewayGrpcAddr {
	if grpcAddr := strings.TrimSpace(os.Getenv("GATEWAY_GRPC_ADDR")); grpcAddr != "" {
		return GatewayGrpcAddr(grpcAddr)
	}
	id := string(nodeID)
	if dispatchConf != nil {
		for _, gw := range dispatchConf.Gateways {
			if gw.NodeId == id && gw.GetGatewayGrpcAddr() != "" {
				return GatewayGrpcAddr(gw.GetGatewayGrpcAddr())
			}
		}
	}
	// A node missing from the static list must supply its own address.
	grpcAddr := ""
	if dispatchConf != nil && len(dispatchConf.Gateways) > 0 {
		grpcAddr = dispatchConf.Gateways[0].GetGatewayGrpcAddr()
	}
	if grpcAddr == "" && serverConf != nil && serverConf.Grpc != nil {
		grpcAddr = serverConf.Grpc.Addr
	}
	if grpcAddr == "" {
		grpcAddr = "127.0.0.1:9000"
	}
	return GatewayGrpcAddr(grpcAddr)
}

// GatewayRegistryConfig holds heartbeat configuration for the gateway registry.
type GatewayRegistryConfig struct {
	Interval time.Duration
	TTL      time.Duration
}

// provideGatewayRegistryConfig returns heartbeat interval and TTL from config or defaults.
func provideGatewayRegistryConfig(dispatchConf *conf.Dispatch) GatewayRegistryConfig {
	cfg := GatewayRegistryConfig{
		Interval: 10 * time.Second,
		TTL:      30 * time.Second,
	}
	if dispatchConf != nil {
		if dispatchConf.HeartbeatInterval != nil {
			cfg.Interval = dispatchConf.HeartbeatInterval.AsDuration()
		}
		if dispatchConf.NodeTtl != nil {
			cfg.TTL = dispatchConf.NodeTtl.AsDuration()
		}
	}
	return cfg
}

// provideJWTSecret extracts the JWT secret from auth config.
func provideJWTSecret(c *conf.Auth) []byte {
	return []byte(c.JwtSecret)
}

// provideHeartbeatConfig returns heartbeat configuration from config or defaults (#32).
func provideHeartbeatConfig(gatewayConf *conf.GatewayConfig) gateway.HeartbeatConfig {
	cfg := gateway.HeartbeatConfig{
		Interval: 30 * time.Second,
		Timeout:  90 * time.Second,
	}
	if gatewayConf != nil {
		if gatewayConf.HeartbeatInterval != nil {
			cfg.Interval = gatewayConf.HeartbeatInterval.AsDuration()
		}
		if gatewayConf.HeartbeatTimeout != nil {
			cfg.Timeout = gatewayConf.HeartbeatTimeout.AsDuration()
		}
		if gatewayConf.ReadTimeout != nil {
			cfg.ReadTimeout = gatewayConf.ReadTimeout.AsDuration()
		}
		if gatewayConf.WriteTimeout != nil {
			cfg.WriteTimeout = gatewayConf.WriteTimeout.AsDuration()
		}
	}
	return cfg
}

// provideRedisClient extracts the Redis client from Data.
func provideRedisClient(d *data.Data) redis.UniversalClient {
	return d.Redis
}

// provideGormDB exposes the shared PostgreSQL handle to data subpackages.
func provideGormDB(d *data.Data) *gorm.DB {
	return d.DB()
}

// provideMongoDB creates a MongoDB client and returns the database.
func provideMongoDB(c *conf.Data) (*mongo.Database, func(), error) {
	if c == nil || c.Mongodb == nil || c.Mongodb.Uri == "" {
		return nil, nil, fmt.Errorf("mongodb config is required")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(c.Mongodb.Uri))
	if err != nil {
		return nil, nil, fmt.Errorf("connect mongodb: %w", err)
	}
	db := client.Database(c.Mongodb.Database)
	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Disconnect(ctx)
	}
	return db, cleanup, nil
}

// provideMessageStorage creates a MessageStorage from MongoDB database and ensures indexes.
func provideMessageStorage(db *mongo.Database, searchConf *conf.Search, logger log.Logger, m *metrics.Metrics) (*mongostore.Store, error) {
	storage := mongostore.NewStore(db, logger, m)
	storage.SetSearchIndexes(search.MongoBackendActive(searchConf))
	// Recall is served by the gateway; it must be able to enqueue a Meili
	// delete task even though the relay runs in msgworker.
	storage.SetSearchEnabled(search.IsMeilisearch(searchConf))
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := storage.EnsureIndexesWithRetry(ctx, logger, 6, 5*time.Second); err != nil {
		return nil, fmt.Errorf("ensure mongodb indexes: %w", err)
	}
	return storage, nil
}

func provideFileStore(db *mongo.Database) *mongostore.FileStore {
	return mongostore.NewFileStore(db)
}

func provideIMMessageService(producer *gateway.DomainProducer, authorizer authz.Authorizer, attachments *imapp.FileService, groupRepo imdata.GroupRepo, logger log.Logger, m *metrics.Metrics) *imapp.MessageService {
	return &imapp.MessageService{
		Producer: producer, Authorizer: authorizer, Attachments: attachments,
		MemberChecker: groupRepo, Metrics: m, Log: log.NewHelper(logger),
	}
}

func provideSearchIndex(searchConf *conf.Search, db *mongo.Database) (imapp.SearchIndex, error) {
	return search.NewIndex(searchConf, db)
}

func provideIMQueryService(storage *mongostore.Store, authorizer authz.Authorizer, searchIndex imapp.SearchIndex, conversations imdata.ConversationRepo, groupRepo imdata.GroupRepo, dataData *data.Data, logger log.Logger) *imapp.QueryService {
	return &imapp.QueryService{Reader: storage, Search: searchIndex, Authorizer: authorizer, Conversations: conversations, MemberChecker: groupRepo, Bots: dataData, Log: log.NewHelper(logger)}
}

func provideIMConversationService(repo imdata.ConversationRepo, query *imapp.QueryService) *imapp.ConversationService {
	return &imapp.ConversationService{Repo: repo, Query: query}
}

func provideIMGroupService(repo imdata.GroupRepo, authorizer *authz.OpenFGA, members *imgroup.Service) *imapp.GroupService {
	return &imapp.GroupService{Repo: repo, Authorizer: authorizer, Invalidator: members, MemberChecker: repo}
}

// provideGroupMemberService builds the shared group-member cache. The gateway
// only needs it for invalidation and recall fan-out; msgworker uses the same
// implementation for message fan-out.
func provideGroupMemberService(repo imdata.GroupMemberRepo, redisClient redis.UniversalClient, logger log.Logger) *imgroup.Service {
	return imgroup.NewService(repo, redisClient, logger)
}

func provideIMFileService(store *mongostore.FileStore, authorizer *authz.OpenFGA, shareClaims *imdata.FileShareClaims) *imapp.FileService {
	return &imapp.FileService{Store: store, Authorizer: authorizer, MaxUpload: service.DefaultMaxUploadBytes, ShareClaims: shareClaims}
}

func provideIMOutboxService(storage *mongostore.Store, logger log.Logger) *imapp.OutboxService {
	svc := &imapp.OutboxService{Repo: storage, Log: log.NewHelper(logger)}
	if url := strings.TrimSpace(os.Getenv("AGENT_OUTBOX_ALERT_WEBHOOK")); url != "" {
		svc.Notifier = alert.NewWebhook(url)
	}
	if raw := strings.TrimSpace(os.Getenv("AGENT_OUTBOX_ALERT_MIN_INTERVAL")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			svc.AlertMinInterval = d
		}
	}
	if raw := strings.TrimSpace(os.Getenv("AGENT_OUTBOX_ALERT_MAX_AGE")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			svc.AlertMaxAge = d
		}
	}
	return svc
}

func provideOutboxAdmin(outbox *imapp.OutboxService) messaging.OutboxAdmin {
	return messagingim.NewOutboxAdmin(outbox)
}

func provideIdempotency(d *data.Data) *httpapi.Idempotency {
	return &httpapi.Idempotency{Store: platformdata.NewIdempotencyStore(d.DB()), LockTTL: 30 * time.Second}
}

func provideRuntimeInvalidator(redisClient redis.UniversalClient, logger log.Logger) *runtimecache.Invalidator {
	return runtimecache.NewInvalidator(redisClient, nil, logger)
}

func provideOpenFGA(dataData *data.Data, processMetrics *metrics.Metrics) (*authz.OpenFGA, error) {
	opts := authz.CacheOptions{
		PositiveTTL: 30 * time.Second,
		DenyTTL:     2 * time.Second,
		MaxEntries:  100000,
	}
	if raw := strings.TrimSpace(os.Getenv("OPENFGA_CACHE_TTL")); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil {
			opts.PositiveTTL = parsed
		}
	}
	if raw := strings.TrimSpace(os.Getenv("OPENFGA_CACHE_DENY_TTL")); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil {
			opts.DenyTTL = parsed
		}
	}
	if raw := strings.TrimSpace(os.Getenv("OPENFGA_CACHE_MAX_ENTRIES")); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
			opts.MaxEntries = parsed
		}
	}
	if raw := strings.TrimSpace(os.Getenv("OPENFGA_CACHE_DISABLED")); raw != "" {
		opts.Disabled = raw == "1" || strings.EqualFold(raw, "true")
	}
	az, err := authz.NewOpenFGAFromEnvWithOptions(opts)
	if err != nil {
		return nil, err
	}
	if dataData != nil && dataData.Redis != nil {
		az.AttachInvalidationBus(context.Background(), authz.NewRedisInvalidationBus(dataData.Redis))
	}
	if processMetrics != nil {
		_ = processMetrics.Registry().Register(az.Collector())
	}
	return az, nil
}

func provideAgentAdminService(store *agentdata.Store, platform *platformdata.Store, models *llm.Service, az *authz.OpenFGA, groups imdata.GroupRepo, users biz.AuthRepo, auditor *audit.Service, cache *runtimecache.Invalidator, logger log.Logger) *admin.AgentService {
	svc := admin.NewAgentService(store, platform, models, az, groups, userDirectory{repo: users}, auditor, logger)
	svc.Cache = cache
	return svc
}

func provideAuditService(platform *platformdata.Store) *audit.Service {
	return audit.NewService(platform)
}

func provideQuotaService(store *agentdata.Store, az *authz.OpenFGA, auditor *audit.Service) *app.QuotaService {
	svc := app.NewQuotaService(store, app.QuotaConfig{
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
		MaxGlobalQueued:  envInt("AGENT_MAX_GLOBAL_QUEUED", 200),
		UsageCacheTTL:    time.Duration(envInt("AGENT_QUOTA_USAGE_CACHE_MS", 2000)) * time.Millisecond,
	})
	svc.Authz = az
	svc.Audit = auditor
	return svc
}

func provideBotStore(db *gorm.DB) *botdata.Store { return botdata.NewStore(db) }

func provideBotService(store *botdata.Store, az *authz.OpenFGA, auditor *audit.Service, logger log.Logger) (*botapp.Service, error) {
	sealer, err := botadapters.NewSealer()
	if err != nil {
		return nil, err
	}
	return botapp.NewService(store, az, sealer, botadapters.NewWebhookGuard(), auditor, logger), nil
}

func provideBotAuth(store *botdata.Store, logger log.Logger) *botapp.AuthService {
	return botapp.NewAuthService(store, logger)
}

func provideBotReader(query *imapp.QueryService) *botadapters.Reader {
	return &botadapters.Reader{Query: query}
}

func provideBotSender(messages *imapp.MessageService) *botadapters.Sender {
	return &botadapters.Sender{Messages: messages}
}

func provideBotUsers(users biz.AuthRepo) botadapters.Users {
	return botadapters.Users{Repo: users}
}

func provideBotGroupMembers(groups imdata.GroupRepo) botadapters.GroupMembers {
	return botadapters.GroupMembers{Repo: groups}
}

func provideBotRecipients(members botadapters.GroupMembers) botadapters.Recipients {
	return botadapters.Recipients{Groups: members}
}

func provideBotDelivery(store *botdata.Store, reader *botadapters.Reader, users botadapters.Users, sender *botadapters.Sender, logger log.Logger) (*botapp.DeliveryService, error) {
	sealer, err := botadapters.NewSealer()
	if err != nil {
		return nil, err
	}
	webhookSender := botdelivery.NewSender(botadapters.NewWebhookGuard(), logger)
	return botapp.NewDeliveryService(store, reader, users, webhookSender, sealer, logger), nil
}

func provideBotStreamPublisher(dispatch *conf.Dispatch, local GatewayGrpcAddr, logger log.Logger) (*botadapters.StreamPublisher, func(), error) {
	var addrs []string
	if dispatch != nil {
		for _, node := range dispatch.Gateways {
			if node.GetGatewayGrpcAddr() != "" {
				addrs = append(addrs, node.GetGatewayGrpcAddr())
			}
		}
	}
	if len(addrs) == 0 && local != "" {
		addrs = append(addrs, string(local))
	}
	if len(addrs) == 0 {
		return &botadapters.StreamPublisher{}, func() {}, nil
	}
	pusher, err := realtime.NewGatewayPusher(addrs, logger)
	if err != nil {
		return nil, nil, err
	}
	return &botadapters.StreamPublisher{Transport: pusher}, func() { _ = pusher.Close() }, nil
}

func provideBotStreamService(store *botdata.Store, az *authz.OpenFGA, streams *botstream.RedisStore, sender *botadapters.Sender, recipients botadapters.Recipients, publisher *botadapters.StreamPublisher, logger log.Logger) *botapp.StreamService {
	svc := botapp.NewStreamService(store, az, streams, sender, recipients, publisher, logger)
	return svc
}

func provideBotStreamStore(redisClient redis.UniversalClient) *botstream.RedisStore {
	return botstream.NewRedisStore(redisClient)
}

func provideBotHTTP(bots *botapp.Service, auth *botapp.AuthService, delivery *botapp.DeliveryService, streams *botapp.StreamService, reader *botadapters.Reader, sender *botadapters.Sender, limiter *botratelimit.Limiter, logger log.Logger) *service.BotHTTP {
	return service.NewBotHTTP(bots, auth, delivery, streams, reader, sender, limiter, logger)
}

func provideBotRateLimiter(redisClient redis.UniversalClient) *botratelimit.Limiter {
	return botratelimit.New(redisClient)
}

func envString(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// provideModelService wires the direct-provider model catalog. Provider
// credentials are resolved by key_ref at runtime; the gateway never stores or
// serves key values.
func provideModelService(platform *platformdata.Store, az *authz.OpenFGA, auditor *audit.Service, cache *runtimecache.Invalidator) *llm.Service {
	svc := llm.NewService(platform, az, llm.EnvKeyResolver{}, llm.ConfigFromEnv())
	svc.Audit = auditor
	svc.Cache = cache
	return svc
}

func envFloat(key string, fallback float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v < 0 {
		return fallback
	}
	return v
}

func envInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return fallback
	}
	return v
}

func provideRunEventBroadcaster(redisClient redis.UniversalClient, dispatch *conf.Dispatch, logger log.Logger) (*realtime.RunBroadcaster, func(), error) {
	var addrs []string
	if dispatch != nil {
		for _, node := range dispatch.Gateways {
			if node.GetGatewayGrpcAddr() != "" {
				addrs = append(addrs, node.GetGatewayGrpcAddr())
			}
		}
	}
	if len(addrs) == 0 {
		if addr := strings.TrimSpace(os.Getenv("GATEWAY_GRPC_ADDR")); addr != "" {
			addrs = []string{addr}
		}
	}
	var transport realtime.RunEventTransport
	var batcher *realtime.RunEventBatcher
	var pusher *realtime.GatewayPusher
	cleanup := func() {}
	if len(addrs) > 0 {
		var err error
		pusher, err = realtime.NewGatewayPusher(addrs, logger)
		if err != nil {
			return nil, nil, err
		}
		batcher = realtime.NewRunEventBatcher(pusher, realtime.RunEventBatcherConfig{
			FlushInterval: 10 * time.Millisecond,
			MaxEvents:     64,
			MaxBytes:      256 << 10,
		}, logger)
		transport = batcher
	}
	broadcaster := realtime.NewRunBroadcaster(realtime.NewRedisRunEventStore(redisClient), transport, nil, logger)
	cleanup = func() {
		broadcaster.Close()
		if batcher != nil {
			batcher.Close()
		}
		if pusher != nil {
			_ = pusher.Close()
		}
	}
	return broadcaster, cleanup, nil
}

func provideAgentRunService(store *agentdata.Store, az *authz.OpenFGA, redisClient redis.UniversalClient, publisher *realtime.RunBroadcaster) *admin.RunService {
	return admin.NewRunService(store, az, realtime.NewRedisRunEventStore(redisClient), publisher)
}

func provideAgentApprovalService(store *agentdata.Store, az *authz.OpenFGA, auditor *audit.Service, m *metrics.Metrics) *admin.ApprovalService {
	svc := admin.NewApprovalService(store, az, auditor)
	svc.Metrics = m
	return svc
}

func provideAgentMCPService(platform *platformdata.Store, az *authz.OpenFGA, auditor *audit.Service, cache *runtimecache.Invalidator, logger log.Logger) *admin.MCPService {
	sealKey, _ := credential.SealKeyFromEnv()
	sealer := credential.EnvSealer{Key: sealKey}
	discovery := &agentmcp.Provider{
		Store: platform, Sealer: sealer, Guard: agentmcp.NewGuardFromEnv(),
	}
	svc := admin.NewMCPService(platform, az, discovery, sealer, auditor, logger)
	svc.Cache = cache
	return svc
}

func provideAgentSkillService(platform *platformdata.Store, az *authz.OpenFGA, auditor *audit.Service) *admin.SkillService {
	return admin.NewSkillService(platform, az, auditor)
}

type userDirectory struct{ repo biz.AuthRepo }

func (u userDirectory) UserExists(ctx context.Context, userID int64) (bool, error) {
	_, err := u.repo.GetUserByID(ctx, userID)
	return err == nil, nil
}

// provideMetrics creates a Prometheus metrics collector.
func provideMetrics(dataData *data.Data) *metrics.Metrics {
	m := metrics.NewMetrics()
	if dataData != nil {
		if sqlDB, err := dataData.DB().DB(); err == nil {
			_ = dbpool.RegisterPoolMetrics(m.Registry(), sqlDB, "nonoka-im")
		}
	}
	return m
}

// provideMetricsSlice wraps a single metrics collector into a slice so that
// Wire can satisfy constructors that accept variadic metrics arguments.
func provideMetricsSlice(m *metrics.Metrics) []*metrics.Metrics {
	return []*metrics.Metrics{m}
}

// provideWebSocketServer creates a WebSocket server with configurable timeouts and origin policy.
func provideWebSocketServer(handler *gateway.Handler, logger log.Logger, hb gateway.HeartbeatConfig, gatewayConf *conf.GatewayConfig) *gateway.WebSocketServer {
	allowedOrigins := []string(nil)
	if gatewayConf != nil {
		allowedOrigins = gatewayConf.AllowedOrigins
	}
	ws := gateway.NewWebSocketServer(handler, logger, hb.ReadTimeout, hb.WriteTimeout, allowedOrigins)
	if gatewayConf != nil {
		ws.SetAdmissionLimits(int(gatewayConf.GetMaxConnections()), gatewayConf.GetAuthTimeout().AsDuration())
	}
	return ws
}

// provideHandler centralizes runtime-only gateway options so wire_gen.go stays generated.
func provideHandler(manager *gateway.Manager, sessions *gateway.SessionManager, messages *imapp.MessageService, query *imapp.QueryService, jwtSecret []byte, hb gateway.HeartbeatConfig, gatewayConf *conf.GatewayConfig, groupMembers *imgroup.Service, peerBus *gateway.PeerBus, logger log.Logger, m *metrics.Metrics) *gateway.Handler {
	h := gateway.NewHandler(manager, sessions, messages, query, jwtSecret, hb, logger, m)
	if gatewayConf != nil && gatewayConf.RecallWindow != nil {
		h.SetRecallWindow(gatewayConf.RecallWindow.AsDuration())
	}
	if gatewayConf != nil && gatewayConf.MsgRateLimit != nil {
		h.SetMessageRateLimit(gatewayConf.MsgRateLimit.MsgPerSec, int(gatewayConf.MsgRateLimit.Burst))
	}
	if gatewayConf != nil && gatewayConf.GetMaxDevicesPerUser() > 0 {
		h.SetMaxDevicesPerUser(int(gatewayConf.GetMaxDevicesPerUser()))
	}
	if gatewayConf != nil && gatewayConf.GetAckRateLimit() != nil {
		h.SetAckRateLimit(gatewayConf.GetAckRateLimit().GetMsgPerSec(), int(gatewayConf.GetAckRateLimit().GetBurst()))
	}
	h.SetPeerBus(peerBus)
	h.SetGroupMemberResolver(func(ctx context.Context, groupID string) ([]int64, error) {
		return groupMembers.GetGroupMembers(ctx, groupID)
	})
	return h
}

// provideAuthRateLimiter builds the auth-endpoint rate limiter on the
// shared Redis client. A missing Redis client yields a disabled limiter
// (Allow always true) so auth never hard-fails on infra misconfiguration.
func provideAuthRateLimiter(r redis.UniversalClient, auth *conf.Auth, logger log.Logger) *server.AuthRateLimiter {
	limits := server.AuthRateLimits{}
	if auth != nil && auth.GetRateLimit() != nil {
		limits.LoginIP = int64(auth.GetRateLimit().GetLoginIpPerMinute())
		limits.LoginUser = int64(auth.GetRateLimit().GetLoginUserPerMinute())
		limits.RegisterIP = int64(auth.GetRateLimit().GetRegisterIpPerMinute())
		limits.RefreshIP = int64(auth.GetRateLimit().GetRefreshIpPerMinute())
		limits.HTTPSendUser = int64(auth.GetRateLimit().GetHttpSendUserPerMinute())
	}
	return server.NewAuthRateLimiterWithLimits(r, limits, logger)
}

type sessionPresenceChecker struct {
	sessions *gateway.SessionManager
	nodeTTL  time.Duration
}

func (p *sessionPresenceChecker) IsUserOnline(ctx context.Context, userID int64) (bool, error) {
	return p.sessions.IsUserOnline(ctx, userID, p.nodeTTL)
}

func provideUserService(uc *biz.AuthUsecase, sessions *gateway.SessionManager, cfg GatewayRegistryConfig) *service.UserService {
	svc := service.NewUserService(uc)
	svc.SetPresenceChecker(&sessionPresenceChecker{sessions: sessions, nodeTTL: cfg.TTL})
	return svc
}

// provideGatewayRegistry creates a GatewayRegistry for node heartbeat registration.
func provideGatewayRegistry(redis redis.UniversalClient, nodeID NodeID, url GatewayURL, grpcAddr GatewayGrpcAddr, cfg GatewayRegistryConfig, manager *gateway.Manager, logger log.Logger) *gateway.GatewayRegistry {
	return gateway.NewGatewayRegistry(redis, string(nodeID), string(url), string(grpcAddr), cfg.Interval, cfg.TTL, manager, logger)
}

// wireApp init kratos application.
func wireApp(*conf.Server, *conf.Data, *conf.Auth, *conf.Dispatch, *conf.GatewayConfig, *conf.Search, log.Logger) (*kratos.App, func(), error) {
	panic(wire.Build(
		server.ProviderSet,
		data.ProviderSet,
		imdata.ProviderSet,
		biz.ProviderSet,
		service.ProviderSet,
		gateway.ProviderSet,
		provideNodeIDString,
		provideNodeID,
		provideGatewayURL,
		provideGatewayGrpcAddr,
		provideGatewayRegistryConfig,
		provideGatewayRegistry,
		provideJWTSecret,
		provideHeartbeatConfig,
		provideWebSocketServer,
		provideHandler,
		provideAuthRateLimiter,
		provideUserService,
		provideRedisClient,
		provideGormDB,
		provideKafkaConfig,
		provideMongoDB,
		provideMessageStorage,
		gateway.NewDomainProducer,
		provideFileStore,
		provideIMMessageService,
		provideSearchIndex,
		provideIMQueryService,
		provideIMConversationService,
		provideIMGroupService,
		provideGroupMemberService,
		provideIMFileService,
		provideIMOutboxService,
		provideOutboxAdmin,
		provideIdempotency,
		provideRuntimeInvalidator,
		provideAgentAdminService,
		provideAuditService,
		provideQuotaService,
		provideRunEventBroadcaster,
		provideAgentRunService,
		provideAgentApprovalService,
		provideAgentMCPService,
		provideAgentSkillService,
		provideModelService,
		provideBotStore,
		provideBotService,
		provideBotAuth,
		provideBotReader,
		provideBotSender,
		provideBotUsers,
		provideBotGroupMembers,
		provideBotRecipients,
		provideBotDelivery,
		provideBotStreamPublisher,
		provideBotStreamService,
		provideBotStreamStore,
		provideBotRateLimiter,
		provideBotHTTP,
		agentdata.NewStore,
		platformdata.NewStore,
		provideMetrics,
		provideMetricsSlice,
		provideOpenFGA,
		wire.Bind(new(authz.Authorizer), new(*authz.OpenFGA)),
		wire.Bind(new(authz.PlatformAuthorizer), new(*authz.OpenFGA)),
		newApp,
	))
}
