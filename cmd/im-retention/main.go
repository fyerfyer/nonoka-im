// Command im-retention removes IM messages, inbox rows and mention inbox rows
// older than a configurable cutoff. It is an explicit maintenance task: the
// default is disabled so normal deployments never delete message history.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/conf"
	"github.com/fyerfyer/nonoka-im/internal/im/search"
	mongostore "github.com/fyerfyer/nonoka-im/internal/im/storage/mongo"

	"github.com/go-kratos/kratos/v2/config"
	"github.com/go-kratos/kratos/v2/config/file"
	"github.com/go-kratos/kratos/v2/log"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func main() {
	var (
		flagconf   string
		days       int
		batch      int
		maxBatches int
		dryRun     bool
	)
	flag.StringVar(&flagconf, "conf", "./configs/config.yaml", "config path")
	flag.IntVar(&days, "days", 0, "delete messages older than N days (required; 0 disables)")
	flag.IntVar(&batch, "batch", 5000, "rows per collection per batch")
	flag.IntVar(&maxBatches, "max-batches", 1000, "stop after N batches (0 = unlimited)")
	flag.BoolVar(&dryRun, "dry-run", false, "report what would be deleted without writing")
	flag.Parse()

	if days <= 0 {
		fmt.Fprintln(os.Stderr, "retention is disabled: pass -days N (for example -days 180)")
		os.Exit(2)
	}
	if batch <= 0 || maxBatches < 0 {
		fmt.Fprintln(os.Stderr, "-batch must be positive and -max-batches must be >= 0")
		os.Exit(2)
	}

	c := config.New(config.WithSource(file.NewSource(flagconf)))
	defer c.Close()
	if err := c.Load(); err != nil {
		panic(err)
	}
	var bc conf.Bootstrap
	if err := c.Scan(&bc); err != nil {
		panic(err)
	}
	if bc.Data == nil || bc.Data.Mongodb == nil {
		panic("mongodb config is required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(bc.Data.Mongodb.Uri))
	if err != nil {
		panic(err)
	}
	defer func() { _ = client.Disconnect(context.Background()) }()
	store := mongostore.NewStore(client.Database(bc.Data.Mongodb.Database), log.DefaultLogger)
	store.SetSearchEnabled(search.Backend(bc.Search) == search.BackendMeilisearch)
	if !dryRun {
		// Creating indexes mutates the database, so a dry-run stays read-only.
		if err := store.EnsureRetentionIndexes(ctx); err != nil {
			panic(err)
		}
	}

	cutoff := time.Now().AddDate(0, 0, -days)
	var totals mongostore.RetentionPurgeResult
	for pass := 0; maxBatches == 0 || pass < maxBatches; pass++ {
		result, err := store.PurgeMessagesBefore(ctx, cutoff, batch, dryRun)
		if err != nil {
			panic(err)
		}
		totals.Messages += result.Messages
		totals.Inboxes += result.Inboxes
		totals.MentionInboxes += result.MentionInboxes
		totals.SearchDeletes += result.SearchDeletes
		if dryRun {
			fmt.Printf("dry-run pass %d: messages=%d inboxes=%d mentions=%d more=%v\n",
				pass+1, result.Messages, result.Inboxes, result.MentionInboxes, result.More)
		} else if result.Messages > 0 || result.Inboxes > 0 || result.MentionInboxes > 0 {
			fmt.Printf("pass %d: messages=%d inboxes=%d mentions=%d search_deletes=%d more=%v\n",
				pass+1, result.Messages, result.Inboxes, result.MentionInboxes, result.SearchDeletes, result.More)
		}
		if !result.More {
			break
		}
	}
	fmt.Printf("retention cutoff=%s dry_run=%v messages=%d inboxes=%d mentions=%d search_deletes=%d\n",
		cutoff.UTC().Format(time.RFC3339), dryRun, totals.Messages, totals.Inboxes, totals.MentionInboxes, totals.SearchDeletes)
}
