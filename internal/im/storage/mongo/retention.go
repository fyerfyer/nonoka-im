package mongostore

import (
	"context"
	"fmt"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// RetentionPurgeResult reports one bounded retention batch.
type RetentionPurgeResult struct {
	Messages       int64
	Inboxes        int64
	MentionInboxes int64
	SearchDeletes  int64
	// More is true when at least one collection filled the batch; the caller
	// should run another pass until it is false.
	More bool
}

// EnsureRetentionIndexes creates the indexes used by PurgeMessagesBefore.
// They are separate from startup indexes so deployments that never enable
// retention do not pay the write amplification.
func (s *Store) EnsureRetentionIndexes(ctx context.Context) error {
	specs := []struct {
		collection string
		name       string
	}{
		{CollectionMessages, "messages_retention_created_at"},
		{CollectionInboxes, "inbox_retention_created_at"},
		{CollectionMentionInboxes, "mention_retention_created_at"},
	}
	for _, spec := range specs {
		if err := s.createIndex(ctx, spec.collection, spec.name, mongoIndexCreatedAt()); err != nil {
			return fmt.Errorf("create %s: %w", spec.name, err)
		}
	}
	return nil
}

func mongoIndexCreatedAt() mongo.IndexModel {
	return mongo.IndexModel{Keys: bson.D{{Key: "created_at", Value: 1}}}
}

type retentionID struct {
	ID    any   `bson:"_id"`
	MsgID int64 `bson:"msg_id"`
}

// PurgeMessagesBefore deletes at most batch messages older than cutoff from
// messages, inboxes and mention_inboxes. Message deletion is idempotent and
// leaves topic_seq/conversation summaries intact. When the Meilisearch outbox
// is enabled, one delete task per message is enqueued before the message rows
// are removed so the index relay can clean up asynchronously.
func (s *Store) PurgeMessagesBefore(ctx context.Context, cutoff time.Time, batch int, dryRun bool) (RetentionPurgeResult, error) {
	if cutoff.IsZero() {
		return RetentionPurgeResult{}, fmt.Errorf("retention cutoff is required")
	}
	if batch <= 0 {
		return RetentionPurgeResult{}, fmt.Errorf("retention batch must be positive")
	}
	var out RetentionPurgeResult
	filter := bson.M{"created_at": bson.M{"$lt": cutoff}}
	findOpts := func() *options.FindOptionsBuilder {
		return options.Find().SetLimit(int64(batch))
	}

	msgIDs, err := s.findRetentionIDs(ctx, CollectionMessages, filter, findOpts().SetProjection(bson.M{"_id": 1, "msg_id": 1}))
	if err != nil {
		return out, err
	}
	inboxIDs, err := s.findRetentionIDs(ctx, CollectionInboxes, filter, findOpts().SetProjection(bson.M{"_id": 1}))
	if err != nil {
		return out, err
	}
	mentionIDs, err := s.findRetentionIDs(ctx, CollectionMentionInboxes, filter, findOpts().SetProjection(bson.M{"_id": 1}))
	if err != nil {
		return out, err
	}

	out.More = len(msgIDs) == batch || len(inboxIDs) == batch || len(mentionIDs) == batch
	if dryRun {
		out.Messages = int64(len(msgIDs))
		out.Inboxes = int64(len(inboxIDs))
		out.MentionInboxes = int64(len(mentionIDs))
		return out, nil
	}

	if s.searchEnabled && len(msgIDs) > 0 {
		rows := make([]searchIndexRow, 0, len(msgIDs))
		now := time.Now()
		for _, row := range msgIDs {
			if row.MsgID <= 0 {
				continue
			}
			rows = append(rows, searchIndexRow{
				Op: domain.SearchIndexDelete, DocID: fmt.Sprintf("%d", row.MsgID),
				Status: domain.SearchIndexPending, NextAttemptAt: now, CreatedAt: now,
			})
		}
		if len(rows) > 0 {
			if err := s.insertSearchTasks(ctx, rows); err != nil {
				return out, fmt.Errorf("enqueue retention search deletes: %w", err)
			}
			out.SearchDeletes = int64(len(rows))
		}
	}

	deleted, err := s.deleteRetentionIDs(ctx, CollectionMessages, msgIDs)
	if err != nil {
		return out, err
	}
	out.Messages = deleted
	deleted, err = s.deleteRetentionIDs(ctx, CollectionInboxes, inboxIDs)
	if err != nil {
		return out, err
	}
	out.Inboxes = deleted
	deleted, err = s.deleteRetentionIDs(ctx, CollectionMentionInboxes, mentionIDs)
	if err != nil {
		return out, err
	}
	out.MentionInboxes = deleted
	return out, nil
}

func (s *Store) findRetentionIDs(ctx context.Context, collection string, filter bson.M, opts *options.FindOptionsBuilder) ([]retentionID, error) {
	cursor, err := s.collection(collection).Find(ctx, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("find %s retention rows: %w", collection, err)
	}
	defer cursor.Close(ctx)
	var rows []retentionID
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, fmt.Errorf("decode %s retention rows: %w", collection, err)
	}
	return rows, nil
}

func (s *Store) deleteRetentionIDs(ctx context.Context, collection string, rows []retentionID) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	ids := make([]any, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	res, err := s.collection(collection).DeleteMany(ctx, bson.M{"_id": bson.M{"$in": ids}})
	if err != nil {
		return 0, fmt.Errorf("delete %s retention rows: %w", collection, err)
	}
	return res.DeletedCount, nil
}
