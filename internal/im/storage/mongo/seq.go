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
	for attempt := 0; attempt < 2; attempt++ {
		err = coll.FindOneAndUpdate(ctx, bson.M{"topic": topic}, pipeline,
			options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)).Decode(&row)
		if err == nil {
			break
		}
		if !IsDuplicateError(err) {
			return 0, 0, fmt.Errorf("allocate topic seq range: %w", err)
		}
	}
	if err != nil {
		return 0, 0, fmt.Errorf("allocate topic seq range: %w", err)
	}
	if row.MaxSeq < uint64(size) {
		return 0, 0, fmt.Errorf("topic seq allocator returned invalid max %d for size %d", row.MaxSeq, size)
	}
	last := row.MaxSeq
	first := last - uint64(size) + 1
	return first, last, nil
}
