package mongostore

import (
	"context"
	"errors"
	"fmt"
	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"strings"
	"time"
)

// SaveP2P persists a P2P message using write fan-out. The agent trigger
// outbox is transactional with the message because a lost trigger is a
// correctness bug. The search outbox is derived data and is enqueued after the
// message commits: a lost index task is recoverable with cmd/search-index,
// while a Mongo transaction on every message is not affordable at high write
// rates.
func (s *Store) SaveP2P(ctx context.Context, msg *domain.Message, outbox *domain.OutboxEvent) ([]int64, bool, error) {
	if outbox == nil {
		// Two inbox copies are written with one unordered InsertMany. The
		// unique (user_id, topic, client_msg_id) index plus the read-repair
		// path in saveP2P make a retry idempotent without paying for a
		// transaction on every human-to-human message.
		recipients, duplicate, err := s.saveP2P(ctx, msg)
		if err != nil {
			return nil, false, markTransient(fmt.Errorf("persist p2p inbox messages: %w", err))
		}
		if !duplicate {
			s.enqueueSearchBestEffort(ctx, msg)
		}
		return recipients, duplicate, nil
	}
	sess, err := s.db.Client().StartSession()
	if err != nil {
		return nil, false, markTransient(fmt.Errorf("start mongo transaction session: %w", err))
	}
	defer sess.EndSession(ctx)
	var recipients []int64
	var duplicate bool
	_, err = sess.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		recipients, duplicate, err = s.saveP2PPrechecked(txCtx, msg)
		if err != nil {
			return nil, err
		}
		if duplicate {
			return nil, errTransactionalDuplicate
		}
		return nil, s.enqueueOutbox(txCtx, outbox)
	})
	if errors.Is(err, errTransactionalDuplicate) || errors.Is(err, errAgentEventDuplicate) {
		return recipients, true, nil
	}
	if err != nil {
		return nil, false, markTransient(fmt.Errorf("persist p2p message and agent event: %w", err))
	}
	s.enqueueSearchBestEffort(ctx, msg)
	return recipients, duplicate, nil
}

func (s *Store) enqueueSearchBestEffort(ctx context.Context, msg *domain.Message) {
	if !s.searchEnabled {
		return
	}
	enqueueCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := s.enqueueSearchTask(enqueueCtx, msg); err != nil {
		s.log.Warnf("enqueue search index task failed: topic=%s msg_id=%d err=%v", msg.Topic, msg.ID, err)
	}
}

// SaveGroup persists a group message using read fan-out. Agent triggers remain
// transactional; the search outbox is best-effort derived data.
func (s *Store) SaveGroup(ctx context.Context, msg *domain.Message, outbox *domain.OutboxEvent) (bool, error) {
	if outbox == nil {
		duplicate, err := s.saveGroup(ctx, msg)
		if err != nil || duplicate {
			return duplicate, markTransient(err)
		}
		s.enqueueSearchBestEffort(ctx, msg)
		return false, nil
	}
	sess, err := s.db.Client().StartSession()
	if err != nil {
		return false, markTransient(fmt.Errorf("start mongo transaction session: %w", err))
	}
	defer sess.EndSession(ctx)
	var duplicate bool
	_, err = sess.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		duplicate, err = s.saveGroupPrechecked(txCtx, msg)
		if err != nil {
			return nil, err
		}
		if duplicate {
			return nil, errTransactionalDuplicate
		}
		return nil, s.enqueueOutbox(txCtx, outbox)
	})
	if errors.Is(err, errTransactionalDuplicate) || errors.Is(err, errAgentEventDuplicate) {
		return true, nil
	}
	if err != nil {
		return false, markTransient(fmt.Errorf("persist group message and agent event: %w", err))
	}
	s.enqueueSearchBestEffort(ctx, msg)
	return duplicate, nil
}

func (s *Store) enqueueOutbox(ctx context.Context, outbox *domain.OutboxEvent) error {
	if outbox == nil {
		return nil
	}
	if strings.TrimSpace(outbox.EventID) == "" {
		return fmt.Errorf("agent event id is required")
	}
	coll := s.collection(CollectionAgentOutbox)
	var existing outboxRow
	err := coll.FindOne(ctx, bson.M{"event_id": outbox.EventID}).Decode(&existing)
	switch {
	case err == nil:
		if existing.MsgID != outbox.MsgID {
			s.log.Warnf("agent outbox event %s belongs to message %d, got %d; treating as duplicate", outbox.EventID, existing.MsgID, outbox.MsgID)
		}
		s.incAgentOutboxDuplicate()
		return errAgentEventDuplicate
	case errors.Is(err, mongo.ErrNoDocuments):
	default:
		return err
	}
	now := time.Now()
	rowID := bson.NewObjectID()
	headID, err := s.enqueueOutboxTopicState(ctx, outbox.Topic, rowID, outbox.TopicSeq, now)
	if err != nil {
		return fmt.Errorf("update outbox topic state: %w", err)
	}
	_, err = coll.InsertOne(ctx, outboxRow{
		ID: rowID, EventID: outbox.EventID, MsgID: outbox.MsgID, Topic: outbox.Topic, TopicSeq: outbox.TopicSeq,
		Payload: outbox.Payload, Status: domain.OutboxPending, Head: headID == rowID,
		NextAttemptAt: now, CreatedAt: now,
	})
	if mongo.IsDuplicateKeyError(err) {
		s.incAgentOutboxDuplicate()
		return errAgentEventDuplicate
	}
	return err
}

// enqueueOutboxTopicState appends a row to its topic queue and returns the
// head id that the state points at after the write. An idle (or absent) state
// makes the new row the head; a ready state only advances tail_seq. The
// pipeline runs as one atomic document update, so concurrent enqueues for the
// same topic serialize on the state row and cannot create two heads.
func (s *Store) enqueueOutboxTopicState(ctx context.Context, topic string, rowID bson.ObjectID, seq uint64, now time.Time) (bson.ObjectID, error) {
	idle := bson.M{"$eq": bson.A{bson.M{"$ifNull": bson.A{"$state", outboxTopicIdle}}, outboxTopicIdle}}
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$set", Value: bson.M{
			"topic": topic,
			"state": outboxTopicReady,
			"head_id": bson.M{"$cond": bson.A{
				idle, rowID, "$head_id",
			}},
			"head_seq": bson.M{"$cond": bson.A{
				idle, seq, "$head_seq",
			}},
			"tail_seq": bson.M{"$max": bson.A{
				bson.M{"$ifNull": bson.A{"$tail_seq", uint64(0)}}, seq,
			}},
			"updated_at": now,
		}}},
	}
	var state outboxTopicRow
	err := s.collection(CollectionAgentOutboxTopics).FindOneAndUpdate(ctx,
		bson.M{"_id": topic}, pipeline,
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&state)
	if err != nil {
		return bson.NilObjectID, err
	}
	return state.HeadID, nil
}

func (s *Store) incAgentOutboxDuplicate() {
	if s.metrics != nil {
		s.metrics.IncAgentOutboxDuplicate()
	}
}

// ClaimOutbox leases the oldest due head row. The head flag is the only
// ordering gate: enqueue and the publish/abandon transitions maintain it, so a
// claim never scans the topic backlog or filters older siblings. A short lease
// makes rows recoverable after a relay crash.
func (s *Store) ClaimOutbox(ctx context.Context) (*domain.OutboxEvent, error) {
	now := time.Now()
	due := bson.M{"$or": []bson.M{
		{"status": domain.OutboxPending, "next_attempt_at": bson.M{"$lte": now}},
		{"status": domain.OutboxProcessing, "locked_until": bson.M{"$lt": now}},
	}}
	update := bson.M{"$set": bson.M{"status": domain.OutboxProcessing, "locked_until": now.Add(time.Minute)}, "$inc": bson.M{"attempts": 1}}
	var row outboxRow
	err := s.collection(CollectionAgentOutbox).FindOneAndUpdate(ctx,
		bson.M{"head": true, "$or": due["$or"]},
		update,
		options.FindOneAndUpdate().
			SetSort(bson.D{{Key: "created_at", Value: 1}}).
			SetReturnDocument(options.After),
	).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	out := toDomainOutbox(&row)
	return &out, nil
}

func (s *Store) MarkOutboxPublished(ctx context.Context, id string) error {
	objectID, err := bson.ObjectIDFromHex(id)
	if err != nil {
		return err
	}
	now := time.Now()
	return s.withOutboxTransaction(ctx, func(txCtx context.Context) error {
		var prev outboxRow
		err := s.collection(CollectionAgentOutbox).FindOneAndUpdate(txCtx,
			bson.M{"_id": objectID, "status": domain.OutboxProcessing},
			bson.M{
				"$set":   bson.M{"status": domain.OutboxPublished, "published_at": now, "head": false},
				"$unset": bson.M{"locked_until": "", "last_error": ""},
			},
			options.FindOneAndUpdate().SetReturnDocument(options.Before),
		).Decode(&prev)
		if errors.Is(err, mongo.ErrNoDocuments) {
			// Already terminal or superseded by a concurrent relay.
			return nil
		}
		if err != nil {
			return err
		}
		if !prev.Head {
			return nil
		}
		return s.advanceOutboxHead(txCtx, prev.Topic, prev.TopicSeq)
	})
}

func (s *Store) FailOutbox(ctx context.Context, id string, eventErr error, backoff time.Duration) error {
	objectID, err := bson.ObjectIDFromHex(id)
	if err != nil {
		return err
	}
	// The row stays head so the next attempt is still ordered ahead of newer
	// rows in the same topic.
	_, err = s.collection(CollectionAgentOutbox).UpdateOne(ctx,
		bson.M{"_id": objectID, "status": domain.OutboxProcessing},
		bson.M{
			"$set":   bson.M{"status": domain.OutboxPending, "next_attempt_at": time.Now().Add(backoff), "last_error": eventErr.Error()},
			"$unset": bson.M{"locked_until": ""},
		},
	)
	return err
}

func (s *Store) AbandonOutbox(ctx context.Context, id string) error {
	objectID, err := bson.ObjectIDFromHex(id)
	if err != nil {
		return err
	}
	return s.withOutboxTransaction(ctx, func(txCtx context.Context) error {
		var prev outboxRow
		err := s.collection(CollectionAgentOutbox).FindOneAndUpdate(txCtx,
			bson.M{"_id": objectID, "status": domain.OutboxProcessing},
			bson.M{
				"$set":   bson.M{"status": domain.OutboxFailed, "last_error": "attempts exceeded", "head": false},
				"$unset": bson.M{"locked_until": ""},
			},
			options.FindOneAndUpdate().SetReturnDocument(options.Before),
		).Decode(&prev)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil
		}
		if err != nil {
			return err
		}
		if !prev.Head {
			return nil
		}
		return s.advanceOutboxHead(txCtx, prev.Topic, prev.TopicSeq)
	})
}

// advanceOutboxHead moves the topic pointer to the next non-terminal row with
// a larger topic_seq, or marks the topic idle when the queue is drained.
// Enqueue is serialized per topic by the Kafka key, so the larger-seq lookup is
// the normal path. The fallback lookup only matters if writes ever commit out
// of sequence (for example across a rebalance); without it those rows would be
// stranded behind a larger seq and never published.
func (s *Store) advanceOutboxHead(ctx context.Context, topic string, currentSeq uint64) error {
	coll := s.collection(CollectionAgentOutbox)
	nonTerminal := bson.M{"$in": []string{domain.OutboxPending, domain.OutboxProcessing}}
	var next outboxRow
	err := coll.FindOne(ctx, bson.M{
		"topic":     topic,
		"topic_seq": bson.M{"$gt": currentSeq},
		"status":    nonTerminal,
	}, options.FindOne().SetSort(bson.D{{Key: "topic_seq", Value: 1}, {Key: "created_at", Value: 1}})).Decode(&next)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = coll.FindOne(ctx, bson.M{
			"topic":     topic,
			"status":    nonTerminal,
			"topic_seq": bson.M{"$lte": currentSeq},
		}, options.FindOne().SetSort(bson.D{{Key: "topic_seq", Value: 1}, {Key: "created_at", Value: 1}})).Decode(&next)
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		if err := s.clearOutboxTopicHeads(ctx, topic); err != nil {
			return err
		}
		return s.setOutboxTopicIdle(ctx, topic)
	}
	if err != nil {
		return err
	}
	if err := s.clearOutboxTopicHeads(ctx, topic, next.ID); err != nil {
		return err
	}
	if _, err := coll.UpdateOne(ctx, bson.M{"_id": next.ID}, bson.M{"$set": bson.M{"head": true}}); err != nil {
		return err
	}
	return s.setOutboxTopicReady(ctx, topic, next.ID, next.TopicSeq)
}

// clearOutboxTopicHeads clears every head flag for a topic except keep (when
// keep is a valid id). It makes head maintenance self-healing if a crash left
// more than one row flagged.
func (s *Store) clearOutboxTopicHeads(ctx context.Context, topic string, keep ...bson.ObjectID) error {
	filter := bson.M{"topic": topic, "head": true}
	if len(keep) > 0 {
		filter["_id"] = bson.M{"$ne": keep[0]}
	}
	_, err := s.collection(CollectionAgentOutbox).UpdateMany(ctx, filter, bson.M{"$set": bson.M{"head": false}})
	return err
}

func (s *Store) setOutboxTopicReady(ctx context.Context, topic string, headID bson.ObjectID, headSeq uint64) error {
	_, err := s.collection(CollectionAgentOutboxTopics).UpdateOne(ctx,
		bson.M{"_id": topic},
		bson.M{"$set": bson.M{
			"topic": topic, "state": outboxTopicReady, "head_id": headID,
			"head_seq": headSeq, "updated_at": time.Now(),
		}},
		options.UpdateOne().SetUpsert(true),
	)
	return err
}

func (s *Store) setOutboxTopicIdle(ctx context.Context, topic string) error {
	_, err := s.collection(CollectionAgentOutboxTopics).UpdateOne(ctx,
		bson.M{"_id": topic},
		bson.M{
			"$set":   bson.M{"topic": topic, "state": outboxTopicIdle, "updated_at": time.Now()},
			"$unset": bson.M{"head_id": "", "head_seq": ""},
		},
		options.UpdateOne().SetUpsert(true),
	)
	return err
}

// withOutboxTransaction runs fn in a MongoDB transaction. The relay's state
// transition and the head advance must be atomic: a crash between them would
// otherwise leave a topic stuck with no claimable head.
func (s *Store) withOutboxTransaction(ctx context.Context, fn func(context.Context) error) error {
	sess, err := s.db.Client().StartSession()
	if err != nil {
		return fmt.Errorf("start mongo transaction session: %w", err)
	}
	defer sess.EndSession(ctx)
	_, err = sess.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		return nil, fn(txCtx)
	})
	return err
}

func (s *Store) PrunePublishedOutbox(ctx context.Context) error {
	cutoff := time.Now().Add(-agentEventPublishedRetention)
	coll := s.collection(CollectionAgentOutbox)
	cursor, err := coll.Find(ctx, bson.M{"status": domain.OutboxPublished, "published_at": bson.M{"$lt": cutoff}}, options.Find().SetProjection(bson.M{"_id": 1}).SetLimit(agentEventPruneLimit))
	if err != nil {
		return err
	}
	var rows []outboxRow
	err = cursor.All(ctx, &rows)
	_ = cursor.Close(ctx)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	ids := make([]any, 0, len(rows))
	for i := range rows {
		ids = append(ids, rows[i].ID)
	}
	_, err = coll.DeleteMany(ctx, bson.M{"_id": bson.M{"$in": ids}})
	return err
}

func (s *Store) OutboxStats(ctx context.Context) (pending, failed int64, oldestAge time.Duration, err error) {
	coll := s.collection(CollectionAgentOutbox)
	pending, err = coll.CountDocuments(ctx, bson.M{"status": bson.M{"$in": []string{domain.OutboxPending, domain.OutboxProcessing}}})
	if err != nil {
		return 0, 0, 0, err
	}
	failed, err = coll.CountDocuments(ctx, bson.M{"status": domain.OutboxFailed})
	if err != nil {
		return 0, 0, 0, err
	}
	var oldest outboxRow
	err = coll.FindOne(ctx, bson.M{"status": bson.M{"$in": []string{domain.OutboxPending, domain.OutboxProcessing}}}, options.FindOne().SetSort(bson.D{{Key: "created_at", Value: 1}})).Decode(&oldest)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return pending, failed, 0, nil
	}
	if err != nil {
		return 0, 0, 0, err
	}
	return pending, failed, time.Since(oldest.CreatedAt), nil
}

func (s *Store) ListFailedOutbox(ctx context.Context, limit int) ([]domain.OutboxEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	cursor, err := s.collection(CollectionAgentOutbox).Find(ctx, bson.M{"status": domain.OutboxFailed}, options.Find().SetSort(bson.D{{Key: "created_at", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	var rows []outboxRow
	if err := cursor.All(ctx, &rows); err != nil {
		_ = cursor.Close(ctx)
		return nil, err
	}
	_ = cursor.Close(ctx)
	out := make([]domain.OutboxEvent, 0, len(rows))
	for i := range rows {
		out = append(out, toDomainOutbox(&rows[i]))
	}
	return out, nil
}

func (s *Store) ReplayOutbox(ctx context.Context, id string) error {
	objectID, err := bson.ObjectIDFromHex(id)
	if err != nil {
		return err
	}
	return s.withOutboxTransaction(ctx, func(txCtx context.Context) error {
		var row outboxRow
		err := s.collection(CollectionAgentOutbox).FindOne(txCtx, bson.M{"_id": objectID}).Decode(&row)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return fmt.Errorf("failed agent outbox row %s not found", id)
		}
		if err != nil {
			return err
		}
		if row.Status == domain.OutboxFailed {
			if _, err := s.collection(CollectionAgentOutbox).UpdateOne(txCtx,
				bson.M{"_id": objectID, "status": domain.OutboxFailed},
				bson.M{
					"$set": bson.M{
						"status": domain.OutboxPending, "attempts": 0,
						"next_attempt_at": time.Now(), "last_error": "",
					},
					"$unset": bson.M{"locked_until": ""},
				},
			); err != nil {
				return err
			}
		}
		// A replayed row may sit before the current head; recompute from the
		// earliest non-terminal row so replay is idempotent and immediately
		// claimable.
		return s.rebuildOutboxTopicHeadTx(txCtx, row.Topic)
	})
}

// ReplayOutboxMany atomically moves the selected failed rows back to pending
// and recomputes each affected topic head. Rows that are no longer failed are
// ignored; the returned count is the number actually requeued.
func (s *Store) ReplayOutboxMany(ctx context.Context, ids []string) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	objectIDs := make([]bson.ObjectID, 0, len(ids))
	for _, id := range ids {
		objectID, err := bson.ObjectIDFromHex(id)
		if err != nil {
			return 0, fmt.Errorf("invalid outbox id %q", id)
		}
		objectIDs = append(objectIDs, objectID)
	}
	var requeued int
	err := s.withOutboxTransaction(ctx, func(txCtx context.Context) error {
		cursor, err := s.collection(CollectionAgentOutbox).Find(txCtx,
			bson.M{"_id": bson.M{"$in": objectIDs}},
			options.Find().SetProjection(bson.M{"topic": 1}),
		)
		if err != nil {
			return err
		}
		var rows []struct {
			Topic string `bson:"topic"`
		}
		if err := cursor.All(txCtx, &rows); err != nil {
			_ = cursor.Close(txCtx)
			return err
		}
		_ = cursor.Close(txCtx)

		topics := make([]string, 0, len(rows))
		seen := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			if _, ok := seen[row.Topic]; ok {
				continue
			}
			seen[row.Topic] = struct{}{}
			topics = append(topics, row.Topic)
		}
		result, err := s.collection(CollectionAgentOutbox).UpdateMany(txCtx,
			bson.M{"_id": bson.M{"$in": objectIDs}, "status": domain.OutboxFailed},
			bson.M{
				"$set": bson.M{
					"status": domain.OutboxPending, "attempts": 0,
					"next_attempt_at": time.Now(), "last_error": "",
				},
				"$unset": bson.M{"locked_until": ""},
			},
		)
		if err != nil {
			return err
		}
		requeued = int(result.ModifiedCount)
		for _, topic := range topics {
			if err := s.rebuildOutboxTopicHeadTx(txCtx, topic); err != nil {
				return err
			}
		}
		return nil
	})
	return requeued, err
}

// RebuildOutboxHeads backfills head pointers for rows written before the
// per-topic queue existed, or before a crash interrupted the backfill. It is
// idempotent and guarded by a marker document so normal restarts skip the full
// scan. Topics are paged by (topic, topic_seq) to keep memory bounded.
func (s *Store) RebuildOutboxHeads(ctx context.Context) error {
	coll := s.collection(CollectionAgentOutboxTopics)
	var marker outboxHeadsRebuildMarker
	err := coll.FindOne(ctx, bson.M{"_id": outboxHeadsRebuildMarkerID}).Decode(&marker)
	if err == nil && marker.Completed {
		return nil
	}
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return fmt.Errorf("read outbox heads rebuild marker: %w", err)
	}

	if err := s.rebuildOutboxTopicHeads(ctx); err != nil {
		return err
	}

	_, err = coll.UpdateOne(ctx,
		bson.M{"_id": outboxHeadsRebuildMarkerID},
		bson.M{"$set": bson.M{
			"kind": "outbox_heads", "version": 1, "completed": true, "updated_at": time.Now(),
		}},
		options.UpdateOne().SetUpsert(true),
	)
	if mongo.IsDuplicateKeyError(err) {
		// Another relay completed the same marker concurrently.
		return nil
	}
	if err != nil {
		return fmt.Errorf("write outbox heads rebuild marker: %w", err)
	}
	return nil
}

const outboxHeadScanLimit = 1000

func (s *Store) rebuildOutboxTopicHeads(ctx context.Context) error {
	last := ""
	for {
		filter := bson.M{"status": bson.M{"$in": []string{domain.OutboxPending, domain.OutboxProcessing}}}
		if last != "" {
			filter["topic"] = bson.M{"$gt": last}
		}
		cursor, err := s.collection(CollectionAgentOutbox).Find(ctx, filter,
			options.Find().
				SetProjection(bson.M{"topic": 1}).
				SetSort(bson.D{{Key: "topic", Value: 1}, {Key: "topic_seq", Value: 1}}).
				SetLimit(outboxHeadScanLimit),
		)
		if err != nil {
			return fmt.Errorf("scan outbox topics: %w", err)
		}
		topics := make([]string, 0, outboxHeadScanLimit)
		seen := last
		var row struct {
			Topic string `bson:"topic"`
		}
		for cursor.Next(ctx) {
			if err := cursor.Decode(&row); err != nil {
				_ = cursor.Close(ctx)
				return fmt.Errorf("decode outbox topic: %w", err)
			}
			if row.Topic != seen {
				topics = append(topics, row.Topic)
				seen = row.Topic
			}
		}
		if err := cursor.Err(); err != nil {
			_ = cursor.Close(ctx)
			return fmt.Errorf("scan outbox topics: %w", err)
		}
		_ = cursor.Close(ctx)
		if len(topics) == 0 {
			return nil
		}
		for _, topic := range topics {
			if err := s.rebuildOutboxTopicHead(ctx, topic); err != nil {
				return fmt.Errorf("rebuild outbox head for %s: %w", topic, err)
			}
		}
		last = topics[len(topics)-1]
	}
}

func (s *Store) rebuildOutboxTopicHead(ctx context.Context, topic string) error {
	return s.withOutboxTransaction(ctx, func(txCtx context.Context) error {
		return s.rebuildOutboxTopicHeadTx(txCtx, topic)
	})
}

// rebuildOutboxTopicHeadTx makes the earliest non-terminal row the head and
// clears any stale head flags for the topic.
func (s *Store) rebuildOutboxTopicHeadTx(ctx context.Context, topic string) error {
	coll := s.collection(CollectionAgentOutbox)
	var earliest outboxRow
	err := coll.FindOne(ctx, bson.M{
		"topic":  topic,
		"status": bson.M{"$in": []string{domain.OutboxPending, domain.OutboxProcessing}},
	}, options.FindOne().SetSort(bson.D{{Key: "topic_seq", Value: 1}, {Key: "created_at", Value: 1}})).Decode(&earliest)
	if errors.Is(err, mongo.ErrNoDocuments) {
		if err := s.clearOutboxTopicHeads(ctx, topic); err != nil {
			return err
		}
		return s.setOutboxTopicIdle(ctx, topic)
	}
	if err != nil {
		return err
	}
	if err := s.clearOutboxTopicHeads(ctx, topic, earliest.ID); err != nil {
		return err
	}
	if _, err := coll.UpdateOne(ctx, bson.M{"_id": earliest.ID}, bson.M{"$set": bson.M{"head": true}}); err != nil {
		return err
	}
	return s.setOutboxTopicReady(ctx, topic, earliest.ID, earliest.TopicSeq)
}

func toDomainOutbox(row *outboxRow) domain.OutboxEvent {
	return domain.OutboxEvent{
		ID: row.ID.Hex(), EventID: row.EventID, MsgID: row.MsgID, Topic: row.Topic,
		TopicSeq: row.TopicSeq, Payload: row.Payload, Status: row.Status, Attempts: row.Attempts,
		NextAttemptAt: row.NextAttemptAt, LockedUntil: row.LockedUntil, LastError: row.LastError,
		CreatedAt: row.CreatedAt, PublishedAt: row.PublishedAt,
	}
}
