// Command agent-bench measures the PostgreSQL queue, claim and usage write
// paths used by agent-worker. It does not start a worker, call a model or
// touch Kafka/Redis: the numbers isolate the database work that admits, scans,
// claims and settles agent runs.
//
// Four modes are available:
//
//	enqueue  create synthetic users/agents/sessions and measure Store.EnqueueRun
//	claim    bulk-seed queued runs, then claim them concurrently with ClaimRun
//	         (or ClaimRunWithQuota with -quota) and verify each run wins once
//	poll     bulk-seed queued runs and measure Store.QueuedRuns(ctx, 64)
//	usage    bulk-seed users/agents/queued runs, then record one
//	         Store.RecordUsageEvent per run step (idempotency insert, user and
//	         agent daily upserts and the agent_runs totals update) and verify
//	         the seeded runs received their tokens
//
// Every row it writes carries an event_id/topic prefix unique to the process,
// so -cleanup can remove exactly those rows (including usage events and daily
// aggregates via the seeded users/agents) without dropping tables or touching
// unrelated data.
//
// Examples:
//
//	go run ./cmd/agent-bench -mode enqueue -runs 200 -concurrency 8 -cleanup -json
//	go run ./cmd/agent-bench -mode claim -runs 200 -concurrency 8 -cleanup -json
//	go run ./cmd/agent-bench -mode claim -runs 200 -concurrency 32 -hot-agent -quota -cleanup -json
//	go run ./cmd/agent-bench -mode poll -runs 100000 -polls 20 -concurrency 1 -cleanup -json
//	go run ./cmd/agent-bench -mode usage -runs 200 -concurrency 8 -cleanup -json
//	go run ./cmd/agent-bench -mode usage -runs 200 -concurrency 8 -steps 4 -hot-agent -cleanup -json
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/data"
	agentdata "github.com/fyerfyer/nonoka-im/internal/data/agent"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

const defaultDSN = "host=127.0.0.1 user=postgres password=root dbname=nonoka_im_test port=5433 sslmode=disable"

type config struct {
	dsn             string
	mode            string
	runs            int
	concurrency     int
	polls           int
	steps           int
	hotAgent        bool
	quota           bool
	batchClaim      bool
	batchSize       int
	buffer          bool
	cleanup         bool
	jsonOut         bool
	fairOtherAgents int
	fairHeads       int
	fairPerAgent    int
}

func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "agent-bench: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rep, runErr := execute(ctx, cfg)
	if cfg.jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(rep); err != nil {
			fmt.Fprintf(os.Stderr, "agent-bench: encode report: %v\n", err)
			os.Exit(1)
		}
	} else {
		printHumanReport(os.Stdout, rep)
	}

	if runErr != nil {
		fmt.Fprintf(os.Stderr, "agent-bench: %v\n", runErr)
	}
	if rep.Interrupted {
		os.Exit(130)
	}
	if runErr != nil || !rep.OK {
		os.Exit(1)
	}
}

func parseFlags(args []string) (config, error) {
	var cfg config
	fs := flag.NewFlagSet("agent-bench", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.StringVar(&cfg.dsn, "dsn", defaultDSN, "PostgreSQL DSN (default is the docker-compose.test.yml database)")
	fs.StringVar(&cfg.mode, "mode", "enqueue", "scenario: enqueue, claim, poll or usage")
	fs.IntVar(&cfg.runs, "runs", 1000, "rows to enqueue/seed/record; poll mode seeds this queue depth")
	fs.IntVar(&cfg.concurrency, "concurrency", 16, "concurrent operators for enqueue/claim/poll/usage")
	fs.IntVar(&cfg.polls, "polls", 50, "poll mode: total QueuedRuns calls")
	fs.IntVar(&cfg.steps, "steps", 1, "usage mode: model-call usage events recorded per run")
	fs.BoolVar(&cfg.hotAgent, "hot-agent", false, "use one agent for every run (many users) instead of one agent per run")
	fs.BoolVar(&cfg.quota, "quota", false, "claim mode: use ClaimRunWithQuota (production advisory-lock admission path)")
	fs.BoolVar(&cfg.batchClaim, "batch", false, "claim mode: claim in batches with ClaimRunsWithQuota")
	fs.IntVar(&cfg.batchSize, "batch-size", 16, "batch claim size when -batch is set")
	fs.BoolVar(&cfg.buffer, "buffer", false, "usage mode: buffer daily aggregates and flush once")
	fs.BoolVar(&cfg.cleanup, "cleanup", false, "delete this run's rows before exiting (never drops tables)")
	fs.BoolVar(&cfg.jsonOut, "json", false, "print the report as one compact JSON object on stdout")
	fs.IntVar(&cfg.fairOtherAgents, "fair-other-agents", 20, "fair mode: number of non-hot agents with one queued run each")
	fs.IntVar(&cfg.fairHeads, "fair-heads", 64, "fair mode: head limit passed to QueuedRunsFair")
	fs.IntVar(&cfg.fairPerAgent, "fair-per-agent", 4, "fair mode: per-agent candidate limit passed to QueuedRunsFair")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if fs.NArg() != 0 {
		return cfg, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	switch cfg.mode {
	case "enqueue", "claim", "poll", "usage", "fair":
	default:
		return cfg, fmt.Errorf("-mode must be enqueue, claim, poll, usage or fair (got %q)", cfg.mode)
	}
	if cfg.runs < 1 {
		return cfg, fmt.Errorf("-runs must be >= 1")
	}
	if cfg.concurrency < 1 {
		return cfg, fmt.Errorf("-concurrency must be >= 1")
	}
	if cfg.polls < 1 {
		return cfg, fmt.Errorf("-polls must be >= 1")
	}
	if cfg.steps < 1 {
		return cfg, fmt.Errorf("-steps must be >= 1")
	}
	if cfg.batchClaim && cfg.batchSize < 1 {
		return cfg, fmt.Errorf("-batch-size must be >= 1")
	}
	if cfg.dsn == "" {
		return cfg, fmt.Errorf("-dsn must not be empty")
	}
	return cfg, nil
}

func execute(ctx context.Context, cfg config) (*report, error) {
	rep := newReport(cfg)
	db, store, closeDB, err := openStore(ctx, cfg.dsn, cfg.concurrency)
	if err != nil {
		rep.ErrorSamples = []string{err.Error()}
		rep.FinishedAt = time.Now().UTC()
		return rep, err
	}
	defer closeDB()

	bench := newBenchIdentity()
	rep.BenchID = bench.id
	rep.Scenario = scenarioName(cfg)

	switch cfg.mode {
	case "enqueue":
		err = runEnqueue(ctx, cfg, db, store, bench, rep)
	case "claim":
		err = runClaim(ctx, cfg, db, store, bench, rep)
	case "poll":
		err = runPoll(ctx, cfg, db, store, bench, rep)
	case "usage":
		err = runUsage(ctx, cfg, db, store, bench, rep)
	case "fair":
		err = runFair(ctx, cfg, db, store, bench, rep)
	}

	rep.Interrupted = ctx.Err() != nil
	if cfg.cleanup {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
		counts, cleanupErr := cleanupBench(cleanupCtx, db, bench)
		cancel()
		rep.Cleanup = true
		rep.CleanupRows = counts
		if cleanupErr != nil {
			rep.CleanupError = cleanupErr.Error()
			if err == nil {
				err = fmt.Errorf("cleanup: %w", cleanupErr)
			} else {
				err = errors.Join(err, fmt.Errorf("cleanup: %w", cleanupErr))
			}
		}
	}

	rep.FinishedAt = time.Now().UTC()
	rep.OK = err == nil && !rep.Interrupted && rep.Errors == 0 && rep.CleanupError == ""
	return rep, err
}

func openStore(ctx context.Context, dsn string, concurrency int) (*gorm.DB, *agentdata.Store, func(), error) {
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger:               gormlogger.Discard,
		DisableAutomaticPing: true,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("connect PostgreSQL: %w (try `make test-deps-up` or pass -dsn)", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("get PostgreSQL handle: %w", err)
	}
	maxOpen := concurrency * 2
	if maxOpen < 32 {
		maxOpen = 32
	}
	if maxOpen > 128 {
		maxOpen = 128
	}
	sqlDB.SetMaxOpenConns(maxOpen)
	sqlDB.SetMaxIdleConns(min(maxOpen, 32))
	sqlDB.SetConnMaxLifetime(30 * time.Minute)
	closeDB := func() { _ = sqlDB.Close() }

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(pingCtx); err != nil {
		closeDB()
		return nil, nil, nil, fmt.Errorf("ping PostgreSQL: %w (try `make test-deps-up` or pass -dsn)", err)
	}
	if err := data.Migrate(ctx, sqlDB); err != nil {
		closeDB()
		return nil, nil, nil, fmt.Errorf("apply PostgreSQL migrations: %w", err)
	}
	return db, agentdata.NewStore(db), closeDB, nil
}

func scenarioName(cfg config) string {
	shape := "distinct"
	if cfg.hotAgent {
		shape = "hot"
	}
	switch cfg.mode {
	case "enqueue":
		return "enqueue-" + shape
	case "claim":
		name := "claim-" + shape
		if cfg.quota {
			name += "-quota"
		}
		if cfg.batchClaim {
			name += "-batch"
		}
		return name
	case "poll":
		return fmt.Sprintf("poll-64-%d-%s", cfg.runs, shape)
	case "usage":
		return fmt.Sprintf("usage-%s-steps%d", shape, cfg.steps)
	case "fair":
		return fmt.Sprintf("fair-%d-hot-%d-other", cfg.runs, cfg.fairOtherAgents)
	default:
		return cfg.mode
	}
}
