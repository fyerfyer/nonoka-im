package mongostore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/go-kratos/kratos/v2/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// EnsureIndexesWithRetry retries startup index creation while a Mongo replica
// set is electing a primary or DNS/metadata is still settling. Index creation
// is idempotent, so a retry after a partial failure is safe.
func (s *Store) EnsureIndexesWithRetry(ctx context.Context, logger log.Logger, attempts int, delay time.Duration) error {
	if attempts <= 0 {
		attempts = 6
	}
	if delay <= 0 {
		delay = 5 * time.Second
	}
	helper := log.NewHelper(logger)
	var err error
	for attempt := 1; attempt <= attempts; attempt++ {
		err = s.EnsureIndexes(ctx)
		if err == nil {
			return nil
		}
		helper.Warnf("ensure mongodb indexes (attempt %d/%d): %v", attempt, attempts, err)
		if attempt == attempts {
			break
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
	}
	return err
}

// EnsureIndexes creates necessary indexes. It skips indexes that already exist
// and does NOT drop existing indexes, making it safe for production use.
// Search-only indexes are created when the Store was configured for the
// MongoDB search backend (see SetSearchIndexes).
func (s *Store) EnsureIndexes(ctx context.Context) error {
	// Index for group messages: topic + topic_seq
	if err := s.createIndex(ctx, CollectionMessages, "topic_seq_unique", mongo.IndexModel{
		Keys:    bson.D{{Key: "topic", Value: 1}, {Key: "topic_seq", Value: 1}},
		Options: options.Index().SetUnique(true),
	}); err != nil {
		return fmt.Errorf("create messages index: %w", err)
	}

	// Unique index on topic + sender_id + client_msg_id. Including the topic
	// keeps the index compatible with a future `{topic: "hashed"}` shard key;
	// a unique (sender_id, client_msg_id) index cannot be created on a sharded
	// messages collection. Client IDs are still unique per sender and topic.
	if err := s.createIndex(ctx, CollectionMessages, "client_msg_id_topic_dedup", mongo.IndexModel{
		Keys: bson.D{
			{Key: "topic", Value: 1},
			{Key: "sender_id", Value: 1},
			{Key: "client_msg_id", Value: 1},
		},
		Options: options.Index().SetUnique(true).SetPartialFilterExpression(
			bson.M{"client_msg_id": bson.M{"$exists": true}},
		),
	}); err != nil {
		return fmt.Errorf("create messages dedup index: %w", err)
	}
	// Remove the old global dedup index after the replacement exists. Ignore
	// IndexNotFound for fresh databases.
	if err := s.dropIndexIfExists(ctx, CollectionMessages, "client_msg_id_dedup"); err != nil {
		return fmt.Errorf("drop legacy messages dedup index: %w", err)
	}

	// Index for inbox: user_id + topic + topic_seq
	if err := s.createIndex(ctx, CollectionInboxes, "inbox_unique", mongo.IndexModel{
		Keys:    bson.D{{Key: "user_id", Value: 1}, {Key: "topic", Value: 1}, {Key: "topic_seq", Value: 1}},
		Options: options.Index().SetUnique(true),
	}); err != nil {
		return fmt.Errorf("create inbox index: %w", err)
	}

	// Recovery reads the highest persisted seq for a topic without a user
	// prefix. The inbox unique index starts with user_id, so it cannot serve
	// this topic-only lookup.
	if err := s.createIndex(ctx, CollectionInboxes, "inbox_topic_seq", mongo.IndexModel{
		Keys: bson.D{{Key: "topic", Value: 1}, {Key: "topic_seq", Value: -1}},
	}); err != nil {
		return fmt.Errorf("create inbox topic/seq index: %w", err)
	}

	// Unique index on user_id + topic + client_msg_id for inbox deduplication.
	// The topic is part of the key: a client id is only idempotent within one
	// conversation, and the same id may legitimately be reused in a different
	// P2P/group topic. Uses user_id (not sender_id) because both sender and
	// receiver have separate inbox entries for the same message, and they must
	// not conflict with each other.
	//
	// Existing deployments have the same index name with the old
	// (user_id, client_msg_id) key spec; createIndex detects the conflict,
	// drops the old index and rebuilds it with the topic included.
	if err := s.createIndex(ctx, CollectionInboxes, "inbox_client_msg_id_dedup", mongo.IndexModel{
		Keys: bson.D{
			{Key: "user_id", Value: 1},
			{Key: "topic", Value: 1},
			{Key: "client_msg_id", Value: 1},
		},
		Options: options.Index().SetUnique(true).SetPartialFilterExpression(
			bson.M{"client_msg_id": bson.M{"$exists": true}},
		),
	}); err != nil {
		return fmt.Errorf("create inbox dedup index: %w", err)
	}

	// Index for topic_seqs
	if err := s.createIndex(ctx, CollectionTopicSeqs, "topic_unique", mongo.IndexModel{
		Keys:    bson.D{{Key: "topic", Value: 1}},
		Options: options.Index().SetUnique(true),
	}); err != nil {
		return fmt.Errorf("create topic_seq index: %w", err)
	}

	// Index for mention_inboxes: user_id + topic + topic_seq
	if err := s.createIndex(ctx, CollectionMentionInboxes, "mention_inbox_unique", mongo.IndexModel{
		Keys:    bson.D{{Key: "user_id", Value: 1}, {Key: "topic", Value: 1}, {Key: "topic_seq", Value: 1}},
		Options: options.Index().SetUnique(true),
	}); err != nil {
		return fmt.Errorf("create mention_inbox index: %w", err)
	}

	// Unique index on user_id + topic + client_msg_id for mention inbox
	// deduplication. As with the main inbox, a client id is only idempotent
	// within one conversation.
	if err := s.createIndex(ctx, CollectionMentionInboxes, "mention_client_msg_id_dedup", mongo.IndexModel{
		Keys: bson.D{
			{Key: "user_id", Value: 1},
			{Key: "topic", Value: 1},
			{Key: "client_msg_id", Value: 1},
		},
		Options: options.Index().SetUnique(true).SetPartialFilterExpression(
			bson.M{"client_msg_id": bson.M{"$exists": true}},
		),
	}); err != nil {
		return fmt.Errorf("create mention_inbox dedup index: %w", err)
	}

	if err := s.createIndex(ctx, CollectionAgentOutbox, "agent_outbox_event_unique", mongo.IndexModel{
		Keys:    bson.D{{Key: "event_id", Value: 1}},
		Options: options.Index().SetUnique(true),
	}); err != nil {
		return fmt.Errorf("create agent outbox event index: %w", err)
	}
	if err := s.createIndex(ctx, CollectionAgentOutbox, "agent_outbox_due", mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}, {Key: "next_attempt_at", Value: 1}, {Key: "locked_until", Value: 1}},
	}); err != nil {
		return fmt.Errorf("create agent outbox due index: %w", err)
	}
	if err := s.createIndex(ctx, CollectionAgentOutbox, "agent_outbox_topic_order", mongo.IndexModel{Keys: bson.D{{Key: "topic", Value: 1}, {Key: "topic_seq", Value: 1}, {Key: "status", Value: 1}}}); err != nil {
		return fmt.Errorf("create agent outbox topic index: %w", err)
	}
	// ClaimOutbox filters on head=true only. The partial index keeps every
	// non-head backlog row out of the index, so claim cost tracks the number of
	// active topics instead of the outbox size.
	if err := s.createIndex(ctx, CollectionAgentOutbox, "agent_outbox_head_due", mongo.IndexModel{
		Keys: bson.D{
			{Key: "head", Value: 1},
			{Key: "status", Value: 1},
			{Key: "next_attempt_at", Value: 1},
			{Key: "locked_until", Value: 1},
		},
		Options: options.Index().SetPartialFilterExpression(bson.M{"head": true}),
	}); err != nil {
		return fmt.Errorf("create agent outbox head index: %w", err)
	}
	// Claim sorts due heads by created_at. Without this index a large set of
	// active topics would force an in-memory sort of every head document.
	if err := s.createIndex(ctx, CollectionAgentOutbox, "agent_outbox_head_created", mongo.IndexModel{
		Keys:    bson.D{{Key: "head", Value: 1}, {Key: "created_at", Value: 1}},
		Options: options.Index().SetPartialFilterExpression(bson.M{"head": true}),
	}); err != nil {
		return fmt.Errorf("create agent outbox head created index: %w", err)
	}
	// Head transitions clear/set flags by topic. Without a topic-prefixed head
	// index this update would scan the topic's retained backlog.
	if err := s.createIndex(ctx, CollectionAgentOutbox, "agent_outbox_head_topic", mongo.IndexModel{
		Keys:    bson.D{{Key: "topic", Value: 1}, {Key: "head", Value: 1}},
		Options: options.Index().SetPartialFilterExpression(bson.M{"head": true}),
	}); err != nil {
		return fmt.Errorf("create agent outbox head/topic index: %w", err)
	}
	if err := s.createIndex(ctx, CollectionAgentOutbox, "agent_outbox_topic_status_seq", mongo.IndexModel{
		Keys: bson.D{{Key: "topic", Value: 1}, {Key: "status", Value: 1}, {Key: "topic_seq", Value: 1}},
	}); err != nil {
		return fmt.Errorf("create agent outbox topic/status/seq index: %w", err)
	}
	if err := s.createIndex(ctx, CollectionAgentOutbox, "agent_outbox_status_created", mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}, {Key: "created_at", Value: 1}},
	}); err != nil {
		return fmt.Errorf("create agent outbox status/created index: %w", err)
	}
	if err := s.createIndex(ctx, CollectionAgentOutbox, "agent_outbox_status_published", mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}, {Key: "published_at", Value: 1}},
	}); err != nil {
		return fmt.Errorf("create agent outbox status/published index: %w", err)
	}
	if err := s.createIndex(ctx, CollectionAgentOutboxTopics, "agent_outbox_topics_state", mongo.IndexModel{
		Keys: bson.D{{Key: "state", Value: 1}, {Key: "updated_at", Value: 1}},
	}); err != nil {
		return fmt.Errorf("create agent outbox topics state index: %w", err)
	}

	if err := s.createIndex(ctx, CollectionSearchOutbox, "search_outbox_due", mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}, {Key: "next_attempt_at", Value: 1}, {Key: "locked_until", Value: 1}},
	}); err != nil {
		return fmt.Errorf("create search outbox due index: %w", err)
	}
	if err := s.createIndex(ctx, CollectionSearchOutbox, "search_outbox_status_created", mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}, {Key: "created_at", Value: 1}},
	}); err != nil {
		return fmt.Errorf("create search outbox status/created index: %w", err)
	}
	if err := s.createIndex(ctx, CollectionSearchOutbox, "search_outbox_status_published", mongo.IndexModel{
		Keys: bson.D{{Key: "status", Value: 1}, {Key: "published_at", Value: 1}},
	}); err != nil {
		return fmt.Errorf("create search outbox status/published index: %w", err)
	}
	if err := s.ensureSearchOutboxDedupIndex(ctx); err != nil {
		return err
	}

	for _, spec := range searchIndexPlan(s.searchIndexes) {
		if err := s.createIndex(ctx, spec.collection, spec.name, mongo.IndexModel{Keys: spec.keys}); err != nil {
			return fmt.Errorf("create %s index: %w", spec.name, err)
		}
	}

	return nil
}

const searchOutboxDedupIndexName = "search_outbox_op_doc_unique"

// ensureSearchOutboxDedupIndex makes an outstanding (op, doc_id) task unique so
// retries and batch enqueue are idempotent at the storage layer. Published and
// failed rows are outside the partial index, so a later legitimate re-enqueue
// of the same document is not blocked forever.
func (s *Store) ensureSearchOutboxDedupIndex(ctx context.Context) error {
	model := mongo.IndexModel{
		Keys: bson.D{{Key: "op", Value: 1}, {Key: "doc_id", Value: 1}},
		Options: options.Index().SetUnique(true).SetPartialFilterExpression(
			bson.M{"status": bson.M{"$in": []string{domain.SearchIndexPending, domain.SearchIndexProcessing}}},
		),
	}
	err := s.createIndex(ctx, CollectionSearchOutbox, searchOutboxDedupIndexName, model)
	if err == nil || !IsDuplicateError(err) {
		return err
	}
	// Legacy deployments may already contain duplicate pending tasks (the
	// index did not exist). Collapse them before retrying the build; the
	// operations are idempotent, so dropping an extra copy is safe.
	s.log.Warnf("search outbox contains duplicate outstanding tasks; deduplicating before building %s", searchOutboxDedupIndexName)
	if dedupeErr := s.dedupeSearchOutboxTasks(ctx); dedupeErr != nil {
		return fmt.Errorf("dedupe search outbox before unique index: %w", dedupeErr)
	}
	if err := s.createIndex(ctx, CollectionSearchOutbox, searchOutboxDedupIndexName, model); err != nil {
		return fmt.Errorf("create search outbox dedup index: %w", err)
	}
	return nil
}

// dedupeSearchOutboxTasks keeps the oldest outstanding row per (op, doc_id)
// and deletes the rest. It only runs when the unique index is being introduced
// for the first time.
func (s *Store) dedupeSearchOutboxTasks(ctx context.Context) error {
	coll := s.collection(CollectionSearchOutbox)
	cursor, err := coll.Aggregate(ctx, mongo.Pipeline{
		bson.D{{Key: "$match", Value: bson.M{"status": bson.M{"$in": []string{domain.SearchIndexPending, domain.SearchIndexProcessing}}}}},
		bson.D{{Key: "$sort", Value: bson.D{{Key: "created_at", Value: 1}, {Key: "_id", Value: 1}}}},
		bson.D{{Key: "$group", Value: bson.M{
			"_id":   bson.M{"op": "$op", "doc_id": "$doc_id"},
			"ids":   bson.M{"$push": "$_id"},
			"count": bson.M{"$sum": 1},
		}}},
		bson.D{{Key: "$match", Value: bson.M{"count": bson.M{"$gt": 1}}}},
	}, options.Aggregate().SetAllowDiskUse(true))
	if err != nil {
		return err
	}
	defer cursor.Close(ctx)

	var stale []any
	for cursor.Next(ctx) {
		var group struct {
			IDs []bson.ObjectID `bson:"ids"`
		}
		if err := cursor.Decode(&group); err != nil {
			return err
		}
		for _, id := range group.IDs[1:] {
			stale = append(stale, id)
		}
		if len(stale) >= 1000 {
			if _, err := coll.DeleteMany(ctx, bson.M{"_id": bson.M{"$in": stale}}); err != nil {
				return err
			}
			stale = stale[:0]
		}
	}
	if err := cursor.Err(); err != nil {
		return err
	}
	if len(stale) > 0 {
		if _, err := coll.DeleteMany(ctx, bson.M{"_id": bson.M{"$in": stale}}); err != nil {
			return err
		}
	}
	return nil
}

// searchIndexSpec describes an index that only the MongoDB search backend
// uses. internal/im/search/mongo.go filters by topic and sorts/range-filters
// by timestamp on both the messages and inboxes collections.
type searchIndexSpec struct {
	collection string
	name       string
	keys       bson.D
}

// searchIndexPlan returns the search-only indexes to create. It returns nil
// when the MongoDB search backend is not active, so deployments using
// Meilisearch or no search at all do not pay the write amplification. Existing
// indexes are never dropped; operators must drop them manually after switching
// backends.
func searchIndexPlan(mongoSearchEnabled bool) []searchIndexSpec {
	if !mongoSearchEnabled {
		return nil
	}
	return []searchIndexSpec{
		{
			collection: CollectionMessages,
			name:       "messages_topic_time",
			keys:       bson.D{{Key: "topic", Value: 1}, {Key: "timestamp", Value: -1}},
		},
		{
			collection: CollectionInboxes,
			name:       "inbox_topic_time",
			keys:       bson.D{{Key: "topic", Value: 1}, {Key: "timestamp", Value: -1}},
		},
	}
}

// createIndex creates an index if it does not already exist. It ignores
// "already exists" errors to make startup idempotent and safe in production.
// If an index with the same name but different key spec exists (e.g., after
// a schema migration), it drops only that conflicting index and recreates it.
func (s *Store) createIndex(ctx context.Context, collection, indexName string, model mongo.IndexModel) error {
	// Set the index name so we can detect if it already exists.
	if model.Options == nil {
		model.Options = options.Index()
	}
	model.Options.SetName(indexName)

	_, err := s.collection(collection).Indexes().CreateOne(ctx, model)
	if err == nil {
		return nil
	}
	// Ignore "already exists" errors for idempotent index creation.
	if isIndexAlreadyExistsError(err) {
		s.log.Debugf("index %s on %s already exists, skipping", indexName, collection)
		return nil
	}
	// Handle key spec conflict: same name but different keys. Drop only
	// the conflicting index (never drop all) and recreate.
	if isIndexKeySpecsConflictError(err) {
		s.log.Warnf("index %s on %s has key spec conflict, dropping and recreating", indexName, collection)
		dropErr := s.collection(collection).Indexes().DropOne(ctx, indexName)
		if dropErr != nil {
			return fmt.Errorf("drop conflicting index %s on %s: %w", indexName, collection, dropErr)
		}
		_, err = s.collection(collection).Indexes().CreateOne(ctx, model)
		if err != nil {
			return fmt.Errorf("recreate index %s on %s after drop: %w", indexName, collection, err)
		}
		return nil
	}
	return err
}

func (s *Store) dropIndexIfExists(ctx context.Context, collection, indexName string) error {
	err := s.collection(collection).Indexes().DropOne(ctx, indexName)
	if err == nil {
		return nil
	}
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) && cmdErr.Code == 27 { // IndexNotFound
		return nil
	}
	if strings.Contains(err.Error(), "index not found") {
		return nil
	}
	return err
}

// isIndexAlreadyExistsError checks if the error indicates the index already exists.
func isIndexAlreadyExistsError(err error) bool {
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) {
		// 68 = IndexAlreadyExists. A duplicate-key error while building a
		// unique index (11000) is NOT "already exists": the index was not
		// created and callers must see the failure.
		return cmdErr.Code == 68
	}
	return strings.Contains(err.Error(), "IndexAlreadyExists")
}

// isIndexKeySpecsConflictError checks if the error indicates an index name
// conflict where the existing index has a different key specification.
func isIndexKeySpecsConflictError(err error) bool {
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) {
		return cmdErr.Code == 85 || cmdErr.Code == 86
	}
	return strings.Contains(err.Error(), "IndexKeySpecsConflict")
}
