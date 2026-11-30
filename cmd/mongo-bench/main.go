// Command mongo-bench measures the write path used by P2P message persistence:
// one message becomes two inbox documents inserted with a single unordered
// InsertMany, against the same indexes the IM inbox uses.
//
// The tool creates a throwaway database (nonoka_mongo_bench_*), writes synthetic
// users/topics/messages, prints a JSON report on stdout and drops the database
// when it finishes. It never touches deployment databases unless an explicit
// -db name is supplied; in that case cleanup is refused unless the name carries
// the benchmark prefix or -force-cleanup is set.
//
// Examples:
//
//	go run ./cmd/mongo-bench -writers 48 -duration 30s -write-concern majority
//	go run ./cmd/mongo-bench -writers 96 -duration 60s -out /tmp/mongo-bench.json
//	MONGO_URI='mongodb://mongo-1:27017,mongo-2:27017,mongo-3:27017/?replicaSet=rs0' \
//	  go run ./cmd/mongo-bench -writers 96 -write-concern majority
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	tempDBPrefix      = "nonoka_mongo_bench_"
	defaultCollection = "inboxes"
	defaultUserBase   = int64(1_000_000_000)
)

type config struct {
	uri          string
	database     string
	collection   string
	writers      int
	duration     time.Duration
	warmup       time.Duration
	writeConcern string
	msgSize      int
	userBase     int64
	cleanup      bool
	forceCleanup bool
	searchIndex  bool
	maxPoolSize  uint64
	opTimeout    time.Duration
	outPath      string
}

type report struct {
	Scenario            string        `json:"scenario"`
	Status              string        `json:"status"`
	StartedAt           time.Time     `json:"started_at"`
	DurationSec         float64       `json:"duration_sec"`
	TargetDurationSec   float64       `json:"target_duration_sec"`
	WarmupSec           float64       `json:"warmup_sec"`
	Writers             int           `json:"writers"`
	WriteConcern        string        `json:"write_concern"`
	Database            string        `json:"database"`
	Collection          string        `json:"collection"`
	DocumentsPerMessage int           `json:"documents_per_message"`
	MessageSizeBytes    int           `json:"message_size_bytes"`
	Indexes             []string      `json:"indexes"`
	MaxPoolSize         uint64        `json:"max_pool_size"`
	Messages            int64         `json:"messages"`
	Documents           int64         `json:"documents"`
	MessagesPerSec      float64       `json:"messages_per_sec"`
	DocumentsPerSec     float64       `json:"documents_per_sec"`
	Errors              int64         `json:"errors"`
	ErrorRatePct        float64       `json:"error_rate_pct"`
	ErrorSamples        []string      `json:"error_samples,omitempty"`
	LatencyMS           latencyReport `json:"latency_ms"`
	Cleanup             bool          `json:"cleanup"`
	DatabasePreserved   bool          `json:"database_preserved"`
	CleanupError        string        `json:"cleanup_error,omitempty"`
	Interrupted         bool          `json:"interrupted"`
	Notes               []string      `json:"notes"`
}

type latencyReport struct {
	Count               uint64  `json:"count"`
	MeanMS              float64 `json:"mean_ms"`
	P50MS               float64 `json:"p50_ms"`
	P95MS               float64 `json:"p95_ms"`
	P99MS               float64 `json:"p99_ms"`
	P999MS              float64 `json:"p99_9_ms"`
	MaxMS               float64 `json:"max_ms"`
	BucketRelativeError float64 `json:"bucket_relative_error"`
}

// inboxDoc mirrors internal/im/storage/mongo.inboxMessageRow. Keep the BSON
// names in sync with the production row so the benchmark exercises the same
// index entries and document sizes.
type inboxDoc struct {
	ID          bson.ObjectID `bson:"_id,omitempty"`
	UserID      int64         `bson:"user_id"`
	MsgID       int64         `bson:"msg_id"`
	Topic       string        `bson:"topic"`
	SenderID    int64         `bson:"sender_id"`
	MsgType     int32         `bson:"msg_type"`
	Content     []byte        `bson:"content"`
	ContentText string        `bson:"content_text,omitempty"`
	Timestamp   int64         `bson:"timestamp"`
	TopicSeq    uint64        `bson:"topic_seq"`
	ClientMsgID string        `bson:"client_msg_id,omitempty"`
	Recalled    bool          `bson:"recalled,omitempty"`
	Read        bool          `bson:"read"`
	DeliveredAt *time.Time    `bson:"delivered_at,omitempty"`
	CreatedAt   time.Time     `bson:"created_at"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "mongo-bench: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := parseFlags()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.uri == "" {
		return fmt.Errorf("mongo URI is required (set MONGO_URI or -uri)")
	}
	if cfg.writers < 1 {
		return fmt.Errorf("-writers must be >= 1")
	}
	if cfg.duration <= 0 {
		return fmt.Errorf("-duration must be > 0")
	}
	if cfg.warmup < 0 {
		return fmt.Errorf("-warmup must be >= 0")
	}
	if cfg.msgSize < 1 {
		return fmt.Errorf("-msg-size must be >= 1")
	}
	if cfg.userBase < 1 {
		return fmt.Errorf("-user-base must be >= 1")
	}
	if cfg.maxPoolSize == 0 {
		cfg.maxPoolSize = uint64(max(100, cfg.writers+16))
	}

	dbName := cfg.database
	generatedDB := false
	if dbName == "" {
		dbName = fmt.Sprintf("%s%d", tempDBPrefix, time.Now().UTC().UnixNano())
		generatedDB = true
	}
	if cfg.cleanup && !strings.HasPrefix(dbName, tempDBPrefix) && !cfg.forceCleanup {
		return fmt.Errorf("refusing to drop explicit database %q; use -cleanup=false or -force-cleanup", dbName)
	}
	if cfg.collection == "" {
		return fmt.Errorf("-collection must not be empty")
	}

	wc, err := parseWriteConcern(cfg.writeConcern)
	if err != nil {
		return err
	}

	clientOpts := options.Client().
		ApplyURI(cfg.uri).
		SetWriteConcern(wc).
		SetMaxPoolSize(cfg.maxPoolSize).
		SetConnectTimeout(10 * time.Second).
		SetServerSelectionTimeout(15 * time.Second).
		SetTimeout(cfg.opTimeout)
	client, err := mongo.Connect(clientOpts)
	if err != nil {
		return fmt.Errorf("connect mongodb: %w", err)
	}
	defer func() {
		disconnectCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = client.Disconnect(disconnectCtx)
	}()

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = client.Ping(pingCtx, nil)
	cancel()
	if err != nil {
		return fmt.Errorf("ping mongodb: %w", err)
	}

	db := client.Database(dbName)
	coll := db.Collection(cfg.collection, options.Collection().SetWriteConcern(wc))

	fmt.Fprintf(os.Stderr,
		"mongo-bench: db=%s collection=%s writers=%d duration=%s warmup=%s write_concern=%s\n",
		dbName, cfg.collection, cfg.writers, cfg.duration, cfg.warmup, cfg.writeConcern)
	if generatedDB {
		fmt.Fprintf(os.Stderr, "mongo-bench: using temporary database %s\n", dbName)
	}

	indexNames, err := ensureIndexes(ctx, coll, cfg.searchIndex)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "mongo-bench: indexes ready: %s\n", strings.Join(indexNames, ", "))

	histograms := make([]*latencyHistogram, cfg.writers)
	for i := range histograms {
		histograms[i] = newLatencyHistogram()
	}

	var (
		messages   atomic.Int64
		errCount   atomic.Int64
		msgID      atomic.Int64
		errMu      sync.Mutex
		errSamples []string
		wg         sync.WaitGroup
	)
	recordError := func(err error) {
		errCount.Add(1)
		errMu.Lock()
		if len(errSamples) < 8 {
			errSamples = append(errSamples, err.Error())
		}
		errMu.Unlock()
	}

	start := time.Now()
	measureStart := start.Add(cfg.warmup)
	measureEnd := measureStart.Add(cfg.duration)
	content := bytes.Repeat([]byte{'x'}, cfg.msgSize)
	contentText := strings.Repeat("x", cfg.msgSize)
	runID := fmt.Sprintf("%d-%d", start.UnixNano(), os.Getpid())

	for writer := 0; writer < cfg.writers; writer++ {
		wg.Add(1)
		go func(writer int, hist *latencyHistogram) {
			defer wg.Done()
			var seq uint64
			senderID := cfg.userBase + int64(writer*2)
			receiverID := senderID + 1
			topic := fmt.Sprintf("p2p_%d_%d", senderID, receiverID)

			for {
				select {
				case <-ctx.Done():
					return
				default:
				}

				now := time.Now()
				if !now.Before(measureEnd) {
					return
				}
				measured := !now.Before(measureStart)
				seq++

				msgIDValue := msgID.Add(1)
				nowMS := now.UnixMilli()
				docs := []any{
					&inboxDoc{
						UserID:      senderID,
						MsgID:       msgIDValue,
						Topic:       topic,
						SenderID:    senderID,
						MsgType:     1,
						Content:     content,
						ContentText: contentText,
						Timestamp:   nowMS,
						TopicSeq:    seq,
						ClientMsgID: fmt.Sprintf("bench-%s-%d-%d", runID, writer, seq),
						Read:        true,
						CreatedAt:   now,
					},
					&inboxDoc{
						UserID:      receiverID,
						MsgID:       msgIDValue,
						Topic:       topic,
						SenderID:    senderID,
						MsgType:     1,
						Content:     content,
						ContentText: contentText,
						Timestamp:   nowMS,
						TopicSeq:    seq,
						ClientMsgID: fmt.Sprintf("bench-%s-%d-%d", runID, writer, seq),
						Read:        false,
						CreatedAt:   now,
					},
				}

				opStart := time.Now()
				_, err := coll.InsertMany(ctx, docs, options.InsertMany().SetOrdered(false))
				elapsed := time.Since(opStart)
				if !measured {
					continue
				}
				if err != nil {
					recordError(err)
					continue
				}
				messages.Add(1)
				hist.observe(elapsed)
			}
		}(writer, histograms[writer])
	}

	wg.Wait()
	measuredEnd := time.Now()
	interrupted := ctx.Err() != nil

	durationSec := measuredEnd.Sub(measureStart).Seconds()
	if durationSec <= 0 {
		durationSec = cfg.duration.Seconds()
	}
	totalMessages := messages.Load()
	totalErrors := errCount.Load()
	latency := mergeLatencies(histograms)

	rep := report{
		Scenario:            "mongo-p2p-inbox-write",
		Status:              "pass",
		StartedAt:           start.UTC(),
		DurationSec:         round3(durationSec),
		TargetDurationSec:   cfg.duration.Seconds(),
		WarmupSec:           cfg.warmup.Seconds(),
		Writers:             cfg.writers,
		WriteConcern:        cfg.writeConcern,
		Database:            dbName,
		Collection:          cfg.collection,
		DocumentsPerMessage: 2,
		MessageSizeBytes:    cfg.msgSize,
		Indexes:             indexNames,
		MaxPoolSize:         cfg.maxPoolSize,
		Messages:            totalMessages,
		Documents:           totalMessages * 2,
		MessagesPerSec:      round3(float64(totalMessages) / durationSec),
		DocumentsPerSec:     round3(float64(totalMessages*2) / durationSec),
		Errors:              totalErrors,
		ErrorRatePct:        round3(percent(totalErrors, totalMessages+totalErrors)),
		ErrorSamples:        errSamples,
		LatencyMS:           latency,
		Cleanup:             cfg.cleanup,
		DatabasePreserved:   !cfg.cleanup,
		Interrupted:         interrupted,
		Notes: []string{
			"One message is one unordered InsertMany of two inbox documents (sender + receiver), matching saveP2P.",
			"Indexes match inbox_unique, inbox_topic_seq and inbox_client_msg_id_dedup; timestamps/IDs are synthetic.",
			"Percentiles are the upper bound of 2%-wide latency buckets, not exact per-operation samples.",
		},
	}

	if cfg.cleanup {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 60*time.Second)
		if err := db.Drop(dropCtx); err != nil {
			rep.CleanupError = err.Error()
			rep.Status = "fail"
		}
		dropCancel()
	}

	if totalMessages == 0 || totalErrors > 0 || interrupted || rep.CleanupError != "" {
		rep.Status = "fail"
	}

	encoded, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return fmt.Errorf("encode report: %w", err)
	}
	encoded = append(encoded, '\n')
	if cfg.outPath != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.outPath), 0o755); err != nil && filepath.Dir(cfg.outPath) != "." {
			return fmt.Errorf("create report directory: %w", err)
		}
		if err := os.WriteFile(cfg.outPath, encoded, 0o644); err != nil {
			return fmt.Errorf("write report: %w", err)
		}
	}
	if _, err := os.Stdout.Write(encoded); err != nil {
		return fmt.Errorf("write stdout report: %w", err)
	}

	switch {
	case interrupted:
		return fmt.Errorf("interrupted before the measured window completed")
	case rep.CleanupError != "":
		return fmt.Errorf("drop temporary database %s: %s", dbName, rep.CleanupError)
	case totalErrors > 0:
		return fmt.Errorf("%d write operation(s) failed; see error_samples", totalErrors)
	case totalMessages == 0:
		return fmt.Errorf("no writes completed in the measured window")
	default:
		return nil
	}
}

func parseFlags() config {
	var cfg config
	flag.StringVar(&cfg.uri, "uri", os.Getenv("MONGO_URI"), "MongoDB connection URI (default $MONGO_URI)")
	flag.StringVar(&cfg.database, "db", "", "database name (default: generated "+tempDBPrefix+"<timestamp>; explicit names require -force-cleanup to drop)")
	flag.StringVar(&cfg.collection, "collection", defaultCollection, "inbox collection name")
	flag.IntVar(&cfg.writers, "writers", 48, "concurrent writer goroutines (48/96 are the reference points)")
	flag.DurationVar(&cfg.duration, "duration", 30*time.Second, "measured write window")
	flag.DurationVar(&cfg.warmup, "warmup", 3*time.Second, "unmeasured warmup before the measured window")
	flag.StringVar(&cfg.writeConcern, "write-concern", "majority", "majority, majority_jfalse or w1")
	flag.IntVar(&cfg.msgSize, "msg-size", 128, "synthetic message payload bytes")
	flag.Int64Var(&cfg.userBase, "user-base", defaultUserBase, "first synthetic user ID")
	flag.BoolVar(&cfg.cleanup, "cleanup", true, "drop the temporary database when the run ends")
	flag.BoolVar(&cfg.forceCleanup, "force-cleanup", false, "allow dropping an explicit -db name without the benchmark prefix")
	flag.BoolVar(&cfg.searchIndex, "search-index", false, "also create the MongoDB search index inbox_topic_time")
	flag.Uint64Var(&cfg.maxPoolSize, "max-pool-size", 0, "MongoDB client pool size (0 = max(100, writers+16))")
	flag.DurationVar(&cfg.opTimeout, "op-timeout", 30*time.Second, "per-operation driver timeout")
	flag.StringVar(&cfg.outPath, "out", "", "optional JSON report path (stdout always receives the report)")
	flag.Parse()
	return cfg
}

func parseWriteConcern(label string) (*writeconcern.WriteConcern, error) {
	switch strings.ToLower(strings.TrimSpace(label)) {
	case "majority":
		return writeconcern.Majority(), nil
	case "majority_jfalse":
		journal := false
		return &writeconcern.WriteConcern{W: writeconcern.WCMajority, Journal: &journal}, nil
	case "w1":
		return writeconcern.W1(), nil
	default:
		return nil, fmt.Errorf("unsupported -write-concern %q (want majority, majority_jfalse or w1)", label)
	}
}

func ensureIndexes(ctx context.Context, coll *mongo.Collection, withSearchIndex bool) ([]string, error) {
	models := []mongo.IndexModel{
		{
			Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "topic", Value: 1}, {Key: "topic_seq", Value: 1}},
			Options: options.Index().
				SetName("inbox_unique").
				SetUnique(true),
		},
		{
			Keys:    bson.D{{Key: "topic", Value: 1}, {Key: "topic_seq", Value: -1}},
			Options: options.Index().SetName("inbox_topic_seq"),
		},
		{
			Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "client_msg_id", Value: 1}},
			Options: options.Index().
				SetName("inbox_client_msg_id_dedup").
				SetUnique(true).
				SetPartialFilterExpression(bson.M{"client_msg_id": bson.M{"$exists": true}}),
		},
	}
	if withSearchIndex {
		models = append(models, mongo.IndexModel{
			Keys:    bson.D{{Key: "topic", Value: 1}, {Key: "timestamp", Value: -1}},
			Options: options.Index().SetName("inbox_topic_time"),
		})
	}

	createCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	names, err := coll.Indexes().CreateMany(createCtx, models)
	if err != nil {
		return nil, fmt.Errorf("create inbox indexes: %w", err)
	}
	return names, nil
}

// latencyHistogram uses 2%-wide buckets from 50us to 10min. Percentiles report
// the bucket upper bound; that keeps memory bounded even for long runs while
// staying within 2% of the exact value.
type latencyHistogram struct {
	bounds []float64
	counts []uint64
	total  uint64
	sumMS  float64
	maxMS  float64
}

func newLatencyHistogram() *latencyHistogram {
	bounds := make([]float64, 0, 820)
	for v := 0.05; v <= 600_000; v *= 1.02 {
		bounds = append(bounds, v)
	}
	// Open-ended final bucket: an operation slower than 10 minutes must still
	// land somewhere, and its percentile is reported from the exact max.
	bounds = append(bounds, math.MaxFloat64)
	return &latencyHistogram{
		bounds: bounds,
		counts: make([]uint64, len(bounds)),
	}
}

func (h *latencyHistogram) observe(d time.Duration) {
	ms := float64(d) / float64(time.Millisecond)
	idx := sort.SearchFloat64s(h.bounds, ms)
	if idx >= len(h.bounds) {
		idx = len(h.bounds) - 1
	}
	h.counts[idx]++
	h.total++
	h.sumMS += ms
	if ms > h.maxMS {
		h.maxMS = ms
	}
}

func mergeLatencies(histograms []*latencyHistogram) latencyReport {
	if len(histograms) == 0 {
		return latencyReport{BucketRelativeError: 0.02}
	}
	merged := newLatencyHistogram()
	for _, h := range histograms {
		for i, count := range h.counts {
			merged.counts[i] += count
		}
		merged.total += h.total
		merged.sumMS += h.sumMS
		if h.maxMS > merged.maxMS {
			merged.maxMS = h.maxMS
		}
	}
	if merged.total == 0 {
		return latencyReport{BucketRelativeError: 0.02}
	}
	return latencyReport{
		Count:               merged.total,
		MeanMS:              round3(merged.sumMS / float64(merged.total)),
		P50MS:               round3(merged.percentile(0.50)),
		P95MS:               round3(merged.percentile(0.95)),
		P99MS:               round3(merged.percentile(0.99)),
		P999MS:              round3(merged.percentile(0.999)),
		MaxMS:               round3(merged.maxMS),
		BucketRelativeError: 0.02,
	}
}

func (h *latencyHistogram) percentile(p float64) float64 {
	if h.total == 0 {
		return 0
	}
	target := uint64(math.Ceil(float64(h.total) * p))
	if target == 0 {
		target = 1
	}
	var cumulative uint64
	for i, count := range h.counts {
		cumulative += count
		if cumulative >= target {
			if i == len(h.bounds)-1 {
				return h.maxMS
			}
			return h.bounds[i]
		}
	}
	return h.maxMS
}

func percent(part, total int64) float64 {
	if total <= 0 {
		return 0
	}
	return float64(part) / float64(total) * 100
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}
