package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/alert"
	"github.com/fyerfyer/nonoka-im/internal/conf"
	"github.com/fyerfyer/nonoka-im/internal/data"
	imdata "github.com/fyerfyer/nonoka-im/internal/data/im"
	"github.com/fyerfyer/nonoka-im/internal/envguard"
	"github.com/fyerfyer/nonoka-im/internal/im/app"
	imconsumer "github.com/fyerfyer/nonoka-im/internal/im/consumer"
	imgroup "github.com/fyerfyer/nonoka-im/internal/im/group"
	impush "github.com/fyerfyer/nonoka-im/internal/im/push"
	"github.com/fyerfyer/nonoka-im/internal/im/search"
	"github.com/fyerfyer/nonoka-im/internal/im/seq"
	mongostore "github.com/fyerfyer/nonoka-im/internal/im/storage/mongo"
	kafkax "github.com/fyerfyer/nonoka-im/internal/kafka"
	"github.com/fyerfyer/nonoka-im/internal/logging"
	messagingkafka "github.com/fyerfyer/nonoka-im/internal/messaging/kafka"
	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/fyerfyer/nonoka-im/internal/realtime"
	"github.com/fyerfyer/nonoka-im/internal/server"

	"github.com/go-kratos/kratos/v2"
	"github.com/go-kratos/kratos/v2/config"
	"github.com/go-kratos/kratos/v2/config/file"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/go-kratos/kratos/v2/middleware/tracing"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	_ "go.uber.org/automaxprocs"
	"google.golang.org/protobuf/types/known/durationpb"
)

var flagconf string

func init() {
	flag.StringVar(&flagconf, "conf", "../../configs", "config path, eg: -conf config.yaml")
}

func main() {
	flag.Parse()
	logger := log.With(log.NewStdLogger(os.Stdout),
		"ts", log.DefaultTimestamp,
		"caller", log.DefaultCaller,
		"service.id", mustHostname(),
		"service.name", "msgworker",
		"trace.id", tracing.TraceID(),
		"span.id", tracing.SpanID(),
	)
	logger = logging.WithLevel(logger)
	c := config.New(config.WithSource(file.NewSource(flagconf)))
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
	if bc.Data.Database == nil {
		logger.Log(log.LevelFatal, "msg", "data config is required")
		os.Exit(1)
	}
	if err := (envguard.Options{
		Env:   os.Getenv("NONOKA_ENV"),
		Warnf: log.NewHelper(logger).Warnf,
	}).Validate(envguard.Secret{
		Name: "INTERNAL_PUSH_TOKEN", Required: true, MinLength: 32,
	}); err != nil {
		logger.Log(log.LevelFatal, "msg", err.Error())
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dataLayer, dataCleanup, err := data.NewData(bc.Data)
	if err != nil {
		logger.Log(log.LevelFatal, "msg", fmt.Sprintf("init data layer: %v", err))
		os.Exit(1)
	}
	defer dataCleanup()
	redisClient := dataLayer.Redis
	if redisClient == nil {
		logger.Log(log.LevelFatal, "msg", "redis config is required")
		os.Exit(1)
	}

	mongoClient, err := connectMongo(ctx, bc.Data)
	if err != nil {
		logger.Log(log.LevelFatal, "msg", err.Error())
		os.Exit(1)
	}
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		_ = mongoClient.Disconnect(shutdownCtx)
	}()
	mongoDB := mongoClient.Database(bc.Data.Mongodb.Database)

	m := metrics.NewMetrics()
	storage := mongostore.NewStore(mongoDB, logger, m)
	if bc.Data.Mongodb.WriteConcern != "" {
		storage.SetWriteConcern(bc.Data.Mongodb.WriteConcern)
	}
	var searchClient *search.Client
	if search.IsMeilisearch(bc.Search) {
		searchClient = search.FromConfig(bc.Search)
		storage.SetSearchEnabled(true)
		if err := searchClient.EnsureIndex(ctx); err != nil {
			logger.Log(log.LevelWarn, "msg", fmt.Sprintf("search index setup deferred: %v", err))
		}
	}
	// Only the Mongo search backend reads these topic/timestamp indexes; skip
	// them for Meilisearch/disabled deployments to avoid write amplification.
	storage.SetSearchIndexes(search.MongoBackendActive(bc.Search))
	if err := storage.EnsureIndexesWithRetry(ctx, logger, 6, 5*time.Second); err != nil {
		logger.Log(log.LevelFatal, "msg", fmt.Sprintf("ensure indexes: %v", err))
		os.Exit(1)
	}
	// Upgrade guard: the old Redis fallback only backed up seq 1 and every 100th
	// message. Raise topic_seqs to the real highest seq before the durable
	// allocator hands out a range that collides with existing rows.
	backfillCtx, backfillCancel := context.WithTimeout(ctx, 5*time.Minute)
	err = storage.BackfillTopicSeqFloors(backfillCtx)
	backfillCancel()
	if err != nil {
		logger.Log(log.LevelFatal, "msg", fmt.Sprintf("backfill topic seq floors: %v", err))
		os.Exit(1)
	}

	gatewayAddr := os.Getenv("GATEWAY_GRPC_ADDR")
	if gatewayAddr == "" && bc.Server != nil && bc.Server.Grpc != nil {
		gatewayAddr = bc.Server.Grpc.Addr
	}
	gatewayAddrs := make([]string, 0, 2)
	for _, addr := range strings.Split(gatewayAddr, ",") {
		if addr = strings.TrimSpace(addr); addr != "" {
			gatewayAddrs = append(gatewayAddrs, normalizePushAddr(addr))
		}
	}
	if len(gatewayAddrs) == 0 {
		gatewayAddrs = []string{"127.0.0.1:19000"}
	}
	rawPusher, err := realtime.NewGatewayPusher(gatewayAddrs, logger, m)
	if err != nil {
		logger.Log(log.LevelFatal, "msg", fmt.Sprintf("gateway pusher init failed: %v", err))
		os.Exit(1)
	}
	nodeTTL := 30 * time.Second
	if bc.Dispatch != nil && bc.Dispatch.NodeTtl != nil {
		nodeTTL = bc.Dispatch.NodeTtl.AsDuration()
	}
	router := realtime.NewGatewayRouter(redisClient, nodeTTL, logger)
	if bc.Msgworker != nil && bc.Msgworker.SessionCacheTtl != nil {
		router.SetSessionCacheTTL(bc.Msgworker.SessionCacheTtl.AsDuration())
	}
	if err := router.Start(ctx); err != nil {
		logger.Log(log.LevelFatal, "msg", fmt.Sprintf("router start: %v", err))
		os.Exit(1)
	}
	rawPusher.SetRouter(router)
	pusher := impush.NewPusher(rawPusher)

	seqGen := seq.New(redisClient, logger)
	seqGen.SetFloor(func(ctx context.Context, topic string) (uint64, error) {
		return storage.GetTopicMaxSeq(ctx, topic)
	})
	seqGen.SetAllocator(storage)

	nodeID := int64(1)
	var lease *seq.NodeLease
	if raw := strings.TrimSpace(os.Getenv("MSG_ID_NODE_ID")); raw != "" {
		if parsed, parseErr := strconv.ParseInt(raw, 10, 64); parseErr == nil && parsed >= 0 && parsed < 1024 {
			nodeID = parsed
		} else {
			logger.Log(log.LevelFatal, "msg", fmt.Sprintf("invalid MSG_ID_NODE_ID %q", raw))
			os.Exit(1)
		}
	} else {
		var leaseErr error
		lease, leaseErr = seq.AcquireNodeID(ctx, redisClient, fmt.Sprintf("%s:%d", mustHostname(), os.Getpid()), logger)
		if leaseErr != nil {
			logger.Log(log.LevelFatal, "msg", fmt.Sprintf("allocate snowflake node id: %v", leaseErr))
			os.Exit(1)
		}
		nodeID = lease.ID
		// Default 10s refresh against a 30s TTL with a 10s safety margin: the
		// generator stops before Redis can hand this node ID to another process.
		go lease.KeepAlive(ctx, 0)
		defer func() {
			releaseCtx, releaseCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer releaseCancel()
			lease.Release(releaseCtx)
		}()
	}
	ids := seq.NewIDs(nodeID, lease)
	conversations := imdata.NewConversationRepo(dataLayer.DB(), logger)
	conversationFlush := 100 * time.Millisecond
	if bc.Msgworker != nil && bc.Msgworker.GetConversationFlushInterval() != nil {
		conversationFlush = bc.Msgworker.GetConversationFlushInterval().AsDuration()
	}
	conversationQueue := app.NewConversationCoalescer(conversations, logger,
		conversationFlush,
		int(bc.Msgworker.GetConversationQueueSize()), int(bc.Msgworker.GetConversationWorkers()))
	conversationQueue.SetMetrics(m)
	conversationQueue.Start(ctx)
	defer conversationQueue.Stop()
	groupMemberRepo := imdata.NewGroupMemberRepo(dataLayer.DB(), logger)
	groupRepo := imdata.NewGroupRepo(dataLayer.DB(), logger)
	groupMembers := imgroup.NewService(groupMemberRepo, redisClient, logger)
	botIndex := imgroup.NewBotIndexWithQuery(dataLayer.ListBotUserIDs, dataLayer.IsBotUser, logger)
	botIndex.SetQueryMany(dataLayer.BotUserIDsAmong)

	messages := &app.MessageService{
		Writer: storage, IDs: ids, Seqs: seqGen, Conversations: conversations,
		ConversationQueue: conversationQueue,
		GroupMembers:      groupMembers, MemberChecker: groupRepo, Bots: botIndex, AgentEvents: true,
		Metrics: m, Log: log.NewHelper(logger),
	}
	retryQueue := impush.NewRetryQueue(redisClient, pusher, logger)
	push := &app.PushService{
		Pusher: pusher, RetryQueue: retryQueue, GroupMembers: groupMembers, Bots: botIndex,
		Metrics: m, Log: log.NewHelper(logger),
	}
	if bc.Msgworker != nil {
		push.ConfigureReceipts(int(bc.Msgworker.ReceiptBatchSize), bc.Msgworker.GetReceiptBatchTimeout().AsDuration())
		push.ConfigureGroupFanout(int(bc.Msgworker.GetGroupFanoutLanes()), int(bc.Msgworker.GetGroupFanoutMinUsers()))
	}

	eventBrokers := kafkaBrokers(bc.Data)
	agentPublisher := messagingkafka.NewPublisher(eventBrokers, os.Getenv("AGENT_EVENTS_TOPIC"))
	defer agentPublisher.Close()
	outbox := &app.OutboxService{Repo: storage, Publisher: agentPublisher, Metrics: m, Log: log.NewHelper(logger)}
	if url := strings.TrimSpace(os.Getenv("AGENT_OUTBOX_ALERT_WEBHOOK")); url != "" {
		outbox.Notifier = alert.NewWebhook(url)
	}
	if raw := strings.TrimSpace(os.Getenv("AGENT_OUTBOX_ALERT_MIN_INTERVAL")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			outbox.AlertMinInterval = d
		}
	}
	if raw := strings.TrimSpace(os.Getenv("AGENT_OUTBOX_ALERT_MAX_AGE")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			outbox.AlertMaxAge = d
		}
	}

	consumerCfg := kafkaConsumerConfig(bc.Data.Kafka)
	if bc.Msgworker != nil {
		if workers := int(bc.Msgworker.GetConsumerWorkers()); workers > 0 {
			consumerCfg.WorkerCount = workers
		}
		if mailbox := int(bc.Msgworker.GetConsumerInflightPerWorker()); mailbox > 0 && consumerCfg.WorkerCount > 0 {
			consumerCfg.MaxInflight = consumerCfg.WorkerCount * mailbox
		}
	}
	if bc.Data.Kafka != nil && bc.Data.Kafka.Partitions > 0 {
		expected := int(bc.Data.Kafka.Partitions)
		strict := truthyEnv("KAFKA_STRICT_PARTITIONS")
		ensure := truthyEnv("KAFKA_ENSURE_TOPICS")
		if ensure || strict {
			replication := 1
			if raw := strings.TrimSpace(os.Getenv("KAFKA_REPLICATION_FACTOR")); raw != "" {
				if parsed, parseErr := strconv.Atoi(raw); parseErr == nil && parsed > 0 {
					replication = parsed
				}
			}
			topics := []string{consumerCfg.Topic}
			dlq := consumerCfg.DLQTopic
			if dlq == "" {
				dlq = consumerCfg.Topic + "-dlq"
			}
			topics = append(topics, dlq)
			if bc.Data.Kafka.GetDlqReplayEnabled() {
				park := bc.Data.Kafka.GetDlqParkTopic()
				if park == "" {
					park = dlq + "-parked"
				}
				topics = append(topics, park)
			}
			ensureCtx, ensureCancel := context.WithTimeout(ctx, 15*time.Second)
			for i, topic := range topics {
				if topic == "" {
					continue
				}
				spec := kafkax.TopicSpec{
					Topic: topic, Partitions: expected, ReplicationFactor: replication,
					Configs: map[string]string{"cleanup.policy": "delete"},
				}
				var err error
				if i == 0 {
					err = kafkax.EnsureTopic(ensureCtx, consumerCfg.Brokers, spec)
				} else {
					// A pre-existing DLQ may legitimately have a different
					// shape; create it if missing but do not fail startup.
					err = kafkax.EnsureTopicBestEffort(ensureCtx, consumerCfg.Brokers, spec)
				}
				if err != nil {
					if i == 0 {
						ensureCancel()
						logger.Log(log.LevelFatal, "msg", fmt.Sprintf("kafka topic shape check failed for %s: %v", topic, err))
						os.Exit(1)
					}
					logger.Log(log.LevelWarn, "msg", fmt.Sprintf("kafka dlq ensure skipped for %s: %v", topic, err))
				}
			}
			ensureCancel()
		} else {
			checkCtx, checkCancel := context.WithTimeout(ctx, 5*time.Second)
			partitions, checkErr := kafkax.TopicPartitionCount(checkCtx, consumerCfg.Brokers, consumerCfg.Topic)
			checkCancel()
			if checkErr != nil {
				logger.Log(log.LevelWarn, "msg", fmt.Sprintf("kafka partition validation skipped for %s: %v", consumerCfg.Topic, checkErr))
			} else if partitions != expected {
				logger.Log(log.LevelError, "msg", fmt.Sprintf(
					"kafka topic %s has %d partitions but config expects %d",
					consumerCfg.Topic, partitions, expected))
			}
		}
	}
	consumer := kafkax.NewConsumer(consumerCfg, nil, logger)
	consumer.SetMetrics(m)
	worker := imconsumer.NewWorker(consumer, messages, push, outbox, logger, m)
	if bc.Msgworker != nil {
		// Same-key batching amortizes the Mongo round trip for a hot group.
		// SetBatchHandler treats values below 2 as disabled.
		consumer.SetBatchHandler(worker.HandleBatch, int(bc.Msgworker.GetGroupBatchSize()))
	}
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.SetKafkaLag(consumer.Lag())
			}
		}
	}()
	var dlqReplayer *kafkax.DLQReplayer
	if bc.Data.Kafka.GetDlqReplayEnabled() {
		dlqReplayer = kafkax.NewDLQReplayer(kafkax.DLQReplayerConfig{
			Brokers:     bc.Data.Kafka.Brokers,
			SourceTopic: consumerCfg.Topic,
			DLQTopic:    consumerCfg.DLQTopic,
			ParkTopic:   bc.Data.Kafka.GetDlqParkTopic(),
			MaxReplays:  int(bc.Data.Kafka.GetDlqMaxReplays()),
			Interval:    durationOrZeroKafka(bc.Data.Kafka.DlqReplayInterval),
			ReadTimeout: durationOrZeroKafka(bc.Data.Kafka.GetReadTimeout()),
			Metrics:     m,
		}, logger)
	}
	var searchRelay *search.Relay
	if searchClient != nil && searchClient.Enabled() {
		searchRelay = &search.Relay{
			Repo: storage, Index: searchClient, Log: log.NewHelper(logger),
			BatchSize: search.RelayBatchSize(bc.Search),
			Stats: func(pending, failed int64, age time.Duration) {
				m.SetSearchIndexStats(pending, failed, age.Seconds())
			},
			OnError: m.IncSearchIndexApplyFailure,
		}
	}
	worker.Background = []func(context.Context){
		func(runCtx context.Context) { botIndex.Start(runCtx, 30*time.Second) },
		func(runCtx context.Context) { groupMembers.StartInvalidationSubscriber(runCtx) },
		func(runCtx context.Context) { retryQueue.Start(runCtx) },
	}
	if searchRelay != nil {
		worker.Background = append(worker.Background, func(runCtx context.Context) {
			searchRelay.Run(runCtx, search.RelayInterval(bc.Search))
		})
	}
	probeAddr := os.Getenv("METRICS_ADDR")
	if probeAddr == "" && bc.Observability != nil {
		probeAddr = bc.Observability.MetricsAddr
	}
	if probeAddr == "" {
		probeAddr = "0.0.0.0:18001"
	}
	probe := server.NewProbeServer("msgworker", probeAddr, m.Handler(), func(ctx context.Context) error {
		if lease != nil {
			select {
			case <-lease.Lost():
				return fmt.Errorf("snowflake node lease lost")
			default:
			}
		}
		if !worker.Ready() {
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
	}, logger)

	application := kratos.New(
		kratos.Name("msgworker"),
		kratos.Logger(logger),
		kratos.StopTimeout(30*time.Second),
		kratos.Server(worker, probe, &dlqReplayerServer{replayer: dlqReplayer}),
	)
	if lease != nil {
		// A lost lease means another process may reuse this node ID. Stop
		// generating IDs immediately instead of risking silent collisions.
		go func() {
			select {
			case <-lease.Lost():
				logger.Log(log.LevelError, "msg", "snowflake node lease lost; stopping msgworker")
				_ = application.Stop()
			case <-ctx.Done():
			}
		}()
	}
	if err := application.Run(); err != nil {
		logger.Log(log.LevelFatal, "msg", fmt.Sprintf("msgworker error: %v", err))
		os.Exit(1)
	}
}

func connectMongo(ctx context.Context, c *conf.Data) (*mongo.Client, error) {
	if c == nil || c.Mongodb == nil || c.Mongodb.Uri == "" {
		return nil, fmt.Errorf("mongodb config is required")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(c.Mongodb.Uri))
	if err != nil {
		return nil, fmt.Errorf("connect mongodb: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, fmt.Errorf("ping mongodb: %w", err)
	}
	return client, nil
}

func kafkaBrokers(c *conf.Data) []string {
	if raw := os.Getenv("KAFKA_BROKERS"); raw != "" {
		if parsed := parseBrokerList(raw); len(parsed) > 0 {
			return parsed
		}
	}
	if c != nil && c.Kafka != nil && len(c.Kafka.Brokers) > 0 {
		return c.Kafka.Brokers
	}
	return []string{"127.0.0.1:9092"}
}

func parseBrokerList(raw string) []string {
	var out []string
	for _, broker := range strings.Split(raw, ",") {
		if broker = strings.TrimSpace(broker); broker != "" {
			out = append(out, broker)
		}
	}
	return out
}

// dlqReplayerServer makes the optional replayer a Kratos lifecycle participant
// so Stop cancels its fetch/write loop before the process exits.
type dlqReplayerServer struct {
	replayer *kafkax.DLQReplayer
}

func (s *dlqReplayerServer) Start(ctx context.Context) error {
	if s == nil || s.replayer == nil {
		// Kratos blocks on every server's Start until Stop. A nil optional
		// server must return instead of waiting on a context Kratos does not
		// cancel for server Start.
		return nil
	}
	return s.replayer.Start(ctx)
}

func (s *dlqReplayerServer) Stop(context.Context) error {
	if s == nil || s.replayer == nil {
		return nil
	}
	return s.replayer.Stop()
}

func durationOrZeroKafka(d *durationpb.Duration) time.Duration {
	if d == nil {
		return 0
	}
	return d.AsDuration()
}

func kafkaConsumerConfig(kc *conf.Data_Kafka) kafkax.ConsumerConfig {
	if kc == nil {
		return kafkax.ConsumerConfig{}
	}
	cfg := kafkax.ConsumerConfig{
		Brokers: kc.GetBrokers(), Topic: kc.GetTopic(), GroupID: kc.GetConsumerGroup(),
		WorkerCount: int(kc.GetWorkerCount()), MinBytes: int(kc.GetMinBytes()), MaxBytes: int(kc.GetMaxBytes()),
		MaxRetries: int(kc.GetMaxRetries()), DLQTopic: kc.GetDlqTopic(),
		TransientMaxRetries: int(kc.GetTransientMaxRetries()),
		TransientBackoff:    durationOrZeroKafka(kc.GetTransientBackoff()),
	}
	if kc.GetMaxWait() != nil {
		cfg.MaxWait = kc.GetMaxWait().AsDuration()
	}
	if kc.GetReadTimeout() != nil {
		cfg.ReadTimeout = kc.GetReadTimeout().AsDuration()
	}
	if kc.GetCommitInterval() != nil {
		cfg.CommitInterval = kc.GetCommitInterval().AsDuration()
	}
	if so := kc.GetStartOffset(); so != 0 {
		cfg.StartOffset = so
	}
	if kc.GetCommitBatchSize() != 0 {
		cfg.CommitBatchSize = int(kc.GetCommitBatchSize())
	}
	if kc.GetCommitFlushInterval() != nil {
		cfg.CommitFlushInterval = kc.GetCommitFlushInterval().AsDuration()
	}
	if cfg.Topic == "" {
		cfg.Topic = "im-messages"
	}
	if cfg.GroupID == "" {
		cfg.GroupID = "msgworker-group"
	}
	return cfg
}

func truthyEnv(key string) bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(key))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func mustHostname() string {
	h, _ := os.Hostname()
	if h == "" {
		return "msgworker-0"
	}
	return h
}

// normalizePushAddr turns a server listen address into a dialable one. The
// configured grpc.addr is 0.0.0.0:9002 for the gateway, which cannot be used
// as a dial target by a co-located worker.
func normalizePushAddr(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		return net.JoinHostPort("127.0.0.1", port)
	}
	return addr
}
