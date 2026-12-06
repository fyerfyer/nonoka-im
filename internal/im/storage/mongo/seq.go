package mongostore

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// AllocateRange atomically reserves [first,last] from the durable
// topic sequence document. The document is the single source of truth for
// production range allocation; Redis is only a cache and cannot be allowed to
// hand the same range to two live workers after a restart.
func (s *Store) AllocateRange(ctx context.Context, topic string, size int, floor uint64) (uint64, uint64, error) {
	if size <= 0 {
		return 0, 0, fmt.Errorf("topic seq range size must be positive")
	}
	coll := s.collection(CollectionTopicSeqs)
	now := time.Now()
	// One atomic pipeline update: max_seq = max(existing max_seq, floor) + size.
	// This replaces the old initialize-then-increment pair, which paid two Mongo
	// round-trips per P2P message.
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$set", Value: bson.D{
			{Key: "topic", Value: topic},
			{Key: "updated_at", Value: now},
			{Key: "max_seq", Value: bson.D{{Key: "$add", Value: bson.A{
				bson.D{{Key: "$max", Value: bson.A{
					bson.D{{Key: "$ifNull", Value: bson.A{"$max_seq", int64(0)}}},
					int64(floor),
				}}},
				int64(size),
			}}}},
		}}},
	}
	var row topicSeqBackupRow
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		err = coll.FindOneAndUpdate(ctx, bson.M{"topic": topic}, pipeline,
			options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)).Decode(&row)
		if err == nil {
			break
		}
		if !IsDuplicateError(err) {
			return 0, 0, markTransient(fmt.Errorf("allocate topic seq range: %w", err))
		}
		// First-message bursts for a new topic make concurrent upserts pay a
		// duplicate-key race. Back off briefly and retry; the pipeline itself is
		// idempotent under the unique topic index.
		select {
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 5 * time.Millisecond):
		}
	}
	if err != nil {
		return 0, 0, markTransient(fmt.Errorf("allocate topic seq range: %w", err))
	}
	if row.MaxSeq < uint64(size) {
		return 0, 0, fmt.Errorf("topic seq allocator returned invalid max %d for size %d", row.MaxSeq, size)
	}
	last := row.MaxSeq
	first := last - uint64(size) + 1
	return first, last, nil
}

// BackfillTopicSeqFloors raises every topic_seqs.max_seq to the highest seq
// already present in messages, inboxes, or mention_inboxes. Before the durable
// allocator existed the backup was only advanced at seq 1 and every 100
// messages, so a topic with persisted seqs 1..50 could have max_seq == 1. On
// upgrade the allocator would then hand out 2 and collide with the unique
// (topic, topic_seq) indexes. This must run before the Kafka consumer starts.
func (s *Store) BackfillTopicSeqFloors(ctx context.Context) error {
	for _, collName := range []string{CollectionMessages, CollectionInboxes, CollectionMentionInboxes} {
		pipeline := mongo.Pipeline{
			bson.D{{Key: "$match", Value: bson.D{
				{Key: "topic", Value: bson.D{{Key: "$ne", Value: ""}}},
				{Key: "topic_seq", Value: bson.D{{Key: "$gt", Value: uint64(0)}}},
			}}},
			bson.D{{Key: "$group", Value: bson.D{
				{Key: "_id", Value: "$topic"},
				{Key: "max_seq", Value: bson.D{{Key: "$max", Value: "$topic_seq"}}},
			}}},
			bson.D{{Key: "$project", Value: bson.D{
				{Key: "_id", Value: 0}, {Key: "topic", Value: "$_id"}, {Key: "max_seq", Value: 1},
			}}},
			// $merge performs the upsert on the unique topic index server-side,
			// so a live allocator creating the same new topic cannot hit a
			// client-side duplicate-key batch failure.
			bson.D{{Key: "$merge", Value: bson.D{
				{Key: "into", Value: CollectionTopicSeqs},
				{Key: "on", Value: "topic"},
				{Key: "whenMatched", Value: bson.A{
					bson.D{{Key: "$set", Value: bson.D{
						{Key: "max_seq", Value: bson.D{{Key: "$cond", Value: bson.A{
							bson.D{{Key: "$gt", Value: bson.A{"$$new.max_seq", "$max_seq"}}},
							"$$new.max_seq",
							"$max_seq",
						}}}},
						{Key: "updated_at", Value: "$$NOW"},
					}}},
				}},
				{Key: "whenNotMatched", Value: "insert"},
			}}},
		}
		var err error
		for attempt := 0; attempt < 5; attempt++ {
			_, err = s.collection(collName).Aggregate(ctx, pipeline, options.Aggregate().SetAllowDiskUse(true))
			if err == nil || !IsDuplicateError(err) {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt+1) * 25 * time.Millisecond):
			}
		}
		if err != nil {
			return fmt.Errorf("backfill %s topic seq floors: %w", collName, err)
		}
	}
	return nil
}
