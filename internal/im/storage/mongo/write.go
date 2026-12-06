package mongostore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/im/search"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"strings"
	"time"
)

// sameMentionSet compares mention lists as sets: duplicates and ordering do
// not change the logical payload.
func sameMentionSet(a, b []int64) bool {
	set := make(map[int64]struct{}, len(a))
	for _, id := range a {
		set[id] = struct{}{}
	}
	for _, id := range b {
		if _, ok := set[id]; !ok {
			return false
		}
		delete(set, id)
	}
	return len(set) == 0
}

func payloadMatches(msg *domain.Message, senderID int64, msgType int32, content []byte, mentions []int64, mentionsTracked bool) bool {
	if msg.SenderID != senderID || msg.GetMsgType() != msgType || !bytes.Equal(msg.Content, content) {
		return false
	}
	// Rows written before mentions were persisted have no trustworthy mention
	// payload; only new rows participate in the set comparison.
	return !mentionsTracked || sameMentionSet(msg.MentionedUserIDs, mentions)
}

// normalizeFromInbox rewrites msg to the canonical inbox row. A reused
// client_msg_id with a different payload is not idempotent and must be
// rejected instead of silently accepting a second logical message.
func normalizeFromInbox(msg *domain.Message, row *inboxMessageRow) error {
	if !payloadMatches(msg, row.SenderID, row.MsgType, row.Content, row.MentionedUserIDs, row.MentionsTracked) {
		return fmt.Errorf("client_msg_id=%s topic=%s: %w", msg.GetClientMsgId(), msg.GetTopic(), domain.ErrIdempotencyConflict)
	}
	msg.ID = row.MsgID
	msg.TopicSeq = row.TopicSeq
	msg.Timestamp = row.Timestamp
	msg.Type = domain.MessageType(row.MsgType)
	msg.Content = row.Content
	if row.MentionsTracked {
		msg.MentionedUserIDs = append([]int64(nil), row.MentionedUserIDs...)
	}
	msg.Recalled = row.Recalled
	return nil
}

// normalizeFromStored rewrites msg to the canonical group-message row.
func normalizeFromStored(msg *domain.Message, row *storedMessageRow) error {
	if !payloadMatches(msg, row.SenderID, row.MsgType, row.Content, row.MentionedUserIDs, row.MentionsTracked) {
		return fmt.Errorf("client_msg_id=%s topic=%s: %w", msg.GetClientMsgId(), msg.GetTopic(), domain.ErrIdempotencyConflict)
	}
	msg.ID = row.MsgID
	msg.TopicSeq = row.TopicSeq
	msg.Timestamp = row.Timestamp
	msg.Type = domain.MessageType(row.MsgType)
	msg.Content = row.Content
	if row.MentionsTracked {
		msg.MentionedUserIDs = append([]int64(nil), row.MentionedUserIDs...)
	}
	msg.Recalled = row.Recalled
	return nil
}

// saveP2P persists both participant copies of a P2P message.
//
// The happy path is one unordered InsertMany: no pre-read and no Mongo
// transaction. The unique (user_id, topic, client_msg_id) index makes retries
// safe. Only a duplicate/partial-write path does the read-repair work and
// reuses the canonical msg_id/topic_seq.
func (s *Store) saveP2P(ctx context.Context, msg *domain.Message) ([]int64, bool, error) {
	return s.saveP2PWithPrecheck(ctx, msg, false)
}

// saveP2PPrechecked is used inside a transaction. Mongo aborts a transaction
// as soon as an insert hits a duplicate key, so the idempotency read must run
// before the insert on that path.
func (s *Store) saveP2PPrechecked(ctx context.Context, msg *domain.Message) ([]int64, bool, error) {
	return s.saveP2PWithPrecheck(ctx, msg, true)
}

func (s *Store) saveP2PWithPrecheck(ctx context.Context, msg *domain.Message, precheck bool) ([]int64, bool, error) {
	s.incMongoOp(CollectionInboxes, "insert")
	uid1, uid2, err := domain.ExtractUserIDsFromP2PTopic(msg.GetTopic())
	if err != nil {
		return nil, false, err
	}

	var receiverID int64
	if msg.GetSenderId() == uid1 {
		receiverID = uid2
	} else {
		receiverID = uid1
	}
	recipients := []int64{receiverID, msg.GetSenderId()}
	if receiverID == msg.GetSenderId() {
		// Note-to-self: one inbox row, not two identical docs that always
		// collide on the unique index and take the repair path.
		recipients = []int64{msg.GetSenderId()}
	}

	now := time.Now()
	if precheck {
		existing, findErr := s.findP2PExisting(ctx, msg.GetTopic(), msg.GetClientMsgId(), uid1, uid2)
		if findErr != nil {
			return nil, false, findErr
		}
		if len(existing) > 0 {
			dup, repairErr := s.repairP2P(ctx, msg, recipients, existing, now)
			return recipients, dup, repairErr
		}
	}

	docs := make([]interface{}, 0, len(recipients))
	for _, userID := range recipients {
		docs = append(docs, s.p2pInboxRow(msg, userID, now))
	}
	if _, err := s.collection(CollectionInboxes).InsertMany(ctx, docs, options.InsertMany().SetOrdered(false)); err == nil {
		s.log.Debugf("p2p message saved: msg_id=%d, topic=%s, receiver=%d, sender=%d", msg.ID, msg.GetTopic(), receiverID, msg.GetSenderId())
		return recipients, false, nil
	} else if !IsDuplicateError(err) {
		return nil, false, fmt.Errorf("insert p2p inbox messages: %w", err)
	}

	existing, err := s.findP2PExisting(ctx, msg.GetTopic(), msg.GetClientMsgId(), uid1, uid2)
	if err != nil {
		return nil, false, err
	}
	if len(existing) == 0 {
		return nil, false, fmt.Errorf("p2p insert hit duplicate key but no existing client_msg_id row: topic=%s client_msg_id=%s", msg.GetTopic(), msg.GetClientMsgId())
	}
	dup, repairErr := s.repairP2P(ctx, msg, recipients, existing, now)
	return recipients, dup, repairErr
}

// repairP2P normalizes both participant rows to one canonical msg_id/seq. It
// returns duplicate=true only when both rows already matched the canonical
// values; a repaired partial/mismatched write must still be pushed.
func (s *Store) repairP2P(ctx context.Context, msg *domain.Message, recipients []int64, existing map[int64]*inboxMessageRow, now time.Time) (bool, error) {
	// Pick the canonical row deterministically by participant order. A map
	// iteration would make retries disagree about which seq is canonical.
	// Only a row written by the same sender can be the canonical copy of this
	// client_msg_id; both P2P participants may independently choose the same
	// client id.
	var canonical *inboxMessageRow
	for _, userID := range recipients {
		row, ok := existing[userID]
		if !ok || row.MsgID == 0 {
			continue
		}
		if row.SenderID != msg.SenderID {
			// Both participants can independently pick the same client id;
			// that is a different logical message, not a retry.
			return false, fmt.Errorf("client_msg_id=%s topic=%s belongs to another sender: %w",
				msg.GetClientMsgId(), msg.GetTopic(), domain.ErrIdempotencyConflict)
		}
		if canonical == nil {
			canonical = row
		}
	}
	if canonical == nil {
		if len(existing) > 0 {
			return false, fmt.Errorf("p2p duplicate without canonical row: topic=%s client_msg_id=%s",
				msg.GetTopic(), msg.GetClientMsgId())
		}
		return false, fmt.Errorf("p2p duplicate without existing rows: topic=%s client_msg_id=%s",
			msg.GetTopic(), msg.GetClientMsgId())
	}
	if err := normalizeFromInbox(msg, canonical); err != nil {
		return false, err
	}
	canonicalID, canonicalSeq := msg.ID, msg.TopicSeq

	allCanonical := len(existing) == len(recipients)
	if allCanonical {
		for _, userID := range recipients {
			row, ok := existing[userID]
			if !ok || row.MsgID != canonicalID || row.TopicSeq != canonicalSeq ||
				!payloadMatches(msg, row.SenderID, row.MsgType, row.Content, row.MentionedUserIDs, row.MentionsTracked) {
				allCanonical = false
				break
			}
		}
	}
	if allCanonical {
		s.log.Debugf("duplicate p2p message ignored: client_msg_id=%s, sender=%d",
			msg.GetClientMsgId(), msg.GetSenderId())
		return true, nil
	}

	for _, userID := range recipients {
		if row, ok := existing[userID]; ok && row.MsgID == canonicalID && row.TopicSeq == canonicalSeq {
			continue
		}
		// Remove any copy for this client id that is not the canonical
		// (msg_id, topic_seq) pair (including a mismatched participant left by
		// a partial write that reused the canonical seq with a newer msg_id).
		if _, delErr := s.collection(CollectionInboxes).DeleteOne(ctx, bson.M{
			"user_id": userID, "topic": msg.GetTopic(), "client_msg_id": msg.GetClientMsgId(),
			"$or": []bson.M{
				{"topic_seq": bson.M{"$ne": canonicalSeq}},
				{"msg_id": bson.M{"$ne": canonicalID}},
			},
		}); delErr != nil {
			return false, fmt.Errorf("repair p2p inbox stray copy: %w", delErr)
		}
		if _, insErr := s.collection(CollectionInboxes).InsertOne(ctx, s.p2pInboxRow(msg, userID, now)); insErr != nil {
			if !IsDuplicateError(insErr) {
				return false, fmt.Errorf("repair p2p inbox copy: %w", insErr)
			}
			// A duplicate here is only safe when the existing row is the same
			// logical message (a concurrent repair won the race).
			var row inboxMessageRow
			if findErr := s.collection(CollectionInboxes).FindOne(ctx, bson.M{
				"user_id": userID, "topic": msg.GetTopic(), "topic_seq": canonicalSeq,
			}).Decode(&row); findErr != nil {
				return false, fmt.Errorf("verify repaired p2p inbox copy: %w", findErr)
			}
			if row.ClientMsgID != msg.GetClientMsgId() || row.MsgID != canonicalID {
				return false, fmt.Errorf("p2p inbox seq collision: topic=%s seq=%d existing_msg=%d existing_client=%s",
					msg.GetTopic(), canonicalSeq, row.MsgID, row.ClientMsgID)
			}
		}
	}
	s.log.Debugf("repaired p2p message: msg_id=%d, topic=%s, seq=%d", msg.ID, msg.GetTopic(), msg.TopicSeq)
	return false, nil
}

func (s *Store) p2pInboxRow(msg *domain.Message, userID int64, now time.Time) *inboxMessageRow {
	return &inboxMessageRow{
		UserID:           userID,
		MsgID:            msg.ID,
		Topic:            msg.GetTopic(),
		SenderID:         msg.GetSenderId(),
		MsgType:          msg.GetMsgType(),
		Content:          msg.GetContent(),
		ContentText:      search.ContentText(msg.GetMsgType(), msg.GetContent()),
		Timestamp:        msg.GetTimestamp(),
		TopicSeq:         msg.TopicSeq,
		ClientMsgID:      msg.GetClientMsgId(),
		MentionedUserIDs: append([]int64(nil), msg.MentionedUserIDs...),
		MentionsTracked:  true,
		Read:             userID == msg.GetSenderId(), // sender's own copy is considered read
		CreatedAt:        now,
	}
}

// findP2PExisting returns the participant inbox rows that already exist for a
// client idempotency key. It is only called on the duplicate/repair path; the
// normal write is a single unordered InsertMany.
func (s *Store) findP2PExisting(ctx context.Context, topic, clientMsgID string, userIDs ...int64) (map[int64]*inboxMessageRow, error) {
	out := make(map[int64]*inboxMessageRow, len(userIDs))
	if clientMsgID == "" || len(userIDs) == 0 {
		return out, nil
	}
	cursor, err := s.collection(CollectionInboxes).Find(ctx, bson.M{
		"user_id": bson.M{"$in": userIDs}, "topic": topic, "client_msg_id": clientMsgID,
	})
	if err != nil {
		return nil, fmt.Errorf("find existing p2p inbox messages: %w", err)
	}
	defer cursor.Close(ctx)
	for cursor.Next(ctx) {
		var row inboxMessageRow
		if err := cursor.Decode(&row); err != nil {
			return nil, fmt.Errorf("decode existing p2p inbox message: %w", err)
		}
		out[row.UserID] = &row
	}
	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("iterate existing p2p inbox messages: %w", err)
	}
	return out, nil
}

// findGroupCanonical returns the already persisted row for a client
// idempotency key, if any. Group messages are deduplicated per sender so one
// member cannot claim another member's client_msg_id.
func (s *Store) findGroupCanonical(ctx context.Context, topic string, senderID int64, clientMsgID string) (*storedMessageRow, error) {
	if clientMsgID == "" {
		return nil, nil
	}
	var row storedMessageRow
	err := s.collection(CollectionMessages).FindOne(ctx, bson.M{
		"topic": topic, "sender_id": senderID, "client_msg_id": clientMsgID,
	}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find canonical group message: %w", err)
	}
	return &row, nil
}

// saveGroupPrechecked is the transactional-path variant. Mongo aborts a
// transaction on a duplicate-key insert, so the client_msg_id lookup must run
// before the insert.
func (s *Store) saveGroupPrechecked(ctx context.Context, msg *domain.Message) (bool, error) {
	if canonical, err := s.findGroupCanonical(ctx, msg.GetTopic(), msg.GetSenderId(), msg.GetClientMsgId()); err != nil {
		return false, err
	} else if canonical != nil {
		if err := normalizeFromStored(msg, canonical); err != nil {
			return false, err
		}
		return true, nil
	}
	return s.saveGroup(ctx, msg)
}

// SaveGroupMessage saves a group message using read扩散.
// Only stores one copy in the group messages collection.
// Returns isDuplicate=true if the message already exists (idempotent).
func (s *Store) saveGroup(ctx context.Context, msg *domain.Message) (bool, error) {
	msgID, topicSeq := msg.ID, msg.TopicSeq
	s.incMongoOp(CollectionMessages, "insert")
	now := time.Now()
	stored := &storedMessageRow{
		MsgID:            msgID,
		Topic:            msg.GetTopic(),
		SenderID:         msg.GetSenderId(),
		MsgType:          msg.GetMsgType(),
		Content:          msg.GetContent(),
		ContentText:      search.ContentText(msg.GetMsgType(), msg.GetContent()),
		Timestamp:        msg.GetTimestamp(),
		TopicSeq:         topicSeq,
		ClientMsgID:      msg.GetClientMsgId(),
		MentionedUserIDs: append([]int64(nil), msg.MentionedUserIDs...),
		MentionsTracked:  true,
		CreatedAt:        now,
	}

	_, err := s.collection(CollectionMessages).InsertOne(ctx, stored, options.InsertOne())
	if err != nil {
		if IsDuplicateError(err) {
			// A duplicate can be either the idempotent client_msg_id retry or
			// a colliding topic_seq from a lost Redis sequence. Only the
			// former is safe to swallow; otherwise the message was dropped and
			// must be surfaced/retried. Repair the caller's message to the
			// canonical id/seq so its send receipt points at the durable row.
			canonical, findErr := s.findGroupCanonical(ctx, msg.GetTopic(), msg.GetSenderId(), msg.GetClientMsgId())
			if findErr != nil {
				return false, findErr
			}
			if canonical != nil {
				if normErr := normalizeFromStored(msg, canonical); normErr != nil {
					return false, normErr
				}
				s.log.Debugf("duplicate group message repaired: client_msg_id=%s, sender=%d, msg_id=%d, seq=%d",
					msg.GetClientMsgId(), msg.GetSenderId(), msg.ID, msg.TopicSeq)
				return true, nil
			}
			// No client-id row means this was a topic_seq collision. A row with
			// the exact same msg_id is still the same logical write (for
			// messages persisted without a client id).
			var bySeq storedMessageRow
			seqErr := s.collection(CollectionMessages).FindOne(ctx, bson.M{
				"topic": msg.GetTopic(), "topic_seq": topicSeq,
			}).Decode(&bySeq)
			if seqErr == nil && bySeq.MsgID == msgID {
				if normErr := normalizeFromStored(msg, &bySeq); normErr != nil {
					return false, normErr
				}
				return true, nil
			}
			return false, fmt.Errorf("duplicate topic seq without matching client_msg_id: topic=%s seq=%d client_msg_id=%s",
				msg.GetTopic(), msg.TopicSeq, msg.GetClientMsgId())
		}
		return false, fmt.Errorf("insert group message: %w", err)
	}

	s.log.Debugf("group message saved: msg_id=%d, topic=%s", msgID, msg.GetTopic())
	return false, nil
}

// SaveGroupMessagesBatch inserts multiple group messages in one unordered
// InsertMany call. Duplicate key errors are ignored. This is used by the
// group message batcher to amortize MongoDB round-trip cost.
func (s *Store) SaveGroupBatch(ctx context.Context, msgs []*domain.Message) ([]int, bool, error) {
	inserted, duplicate, err := s.saveGroupBatch(ctx, msgs)
	if duplicate {
		return inserted, duplicate, markTransient(err)
	}
	if len(inserted) > 0 {
		batch := make([]*domain.Message, 0, len(inserted))
		for _, idx := range inserted {
			if idx >= 0 && idx < len(msgs) {
				batch = append(batch, msgs[idx])
			}
		}
		// One InsertMany for the whole committed subset instead of one
		// round-trip per message. Search remains best-effort derived data, so
		// it is safe to enqueue even when the batch reports a partial failure.
		s.enqueueSearchTasksBestEffort(ctx, batch)
	}
	return inserted, false, markTransient(err)
}

// canonicalizeGroupBatchDuplicates repairs every duplicate row in a mixed
// batch to its canonical id/seq/timestamp. One query resolves all duplicate
// indexes instead of one round-trip per row.
func (s *Store) canonicalizeGroupBatchDuplicates(ctx context.Context, msgs []*domain.Message, duplicateIndexes []int) error {
	if len(duplicateIndexes) == 0 {
		return nil
	}
	pairs := make([]bson.M, 0, len(duplicateIndexes))
	for _, idx := range duplicateIndexes {
		msg := msgs[idx]
		if msg.GetClientMsgId() == "" {
			return fmt.Errorf("duplicate group batch row without client_msg_id: topic=%s seq=%d msg_id=%d",
				msg.GetTopic(), msg.TopicSeq, msg.ID)
		}
		pairs = append(pairs, bson.M{
			"sender_id": msg.GetSenderId(), "client_msg_id": msg.GetClientMsgId(),
		})
	}
	cursor, err := s.collection(CollectionMessages).Find(ctx, bson.M{
		"topic": msgs[0].GetTopic(), "$or": pairs,
	})
	if err != nil {
		return fmt.Errorf("find canonical group batch rows: %w", err)
	}
	defer cursor.Close(ctx)
	canonical := make(map[string]*storedMessageRow, len(duplicateIndexes))
	for cursor.Next(ctx) {
		var row storedMessageRow
		if err := cursor.Decode(&row); err != nil {
			return fmt.Errorf("decode canonical group batch row: %w", err)
		}
		key := fmt.Sprintf("%d\x00%s", row.SenderID, row.ClientMsgID)
		canonical[key] = &row
	}
	if err := cursor.Err(); err != nil {
		return fmt.Errorf("iterate canonical group batch rows: %w", err)
	}
	for _, idx := range duplicateIndexes {
		msg := msgs[idx]
		row, ok := canonical[fmt.Sprintf("%d\x00%s", msg.GetSenderId(), msg.GetClientMsgId())]
		if !ok {
			return fmt.Errorf("duplicate group batch row without canonical message: topic=%s sender=%d client_msg_id=%s",
				msg.GetTopic(), msg.GetSenderId(), msg.GetClientMsgId())
		}
		if err := normalizeFromStored(msg, row); err != nil {
			return err
		}
	}
	return nil
}

// saveGroupBatch returns the indexes actually inserted. A mixed batch of
// duplicates and new rows is not "all duplicate": the caller must run side
// effects and push the inserted subset instead of falling back and silently
// dropping it. Duplicate indexes are normalized in place to their canonical
// rows so receipts and summaries use the durable id/seq.
func (s *Store) saveGroupBatch(ctx context.Context, msgs []*domain.Message) ([]int, bool, error) {
	if len(msgs) == 0 {
		return nil, false, nil
	}

	s.incMongoOp(CollectionMessages, "insertMany")
	now := time.Now()
	docs := make([]interface{}, len(msgs))
	for i, msg := range msgs {
		docs[i] = &storedMessageRow{
			MsgID:            msg.ID,
			Topic:            msg.GetTopic(),
			SenderID:         msg.GetSenderId(),
			MsgType:          msg.GetMsgType(),
			Content:          msg.GetContent(),
			ContentText:      search.ContentText(msg.GetMsgType(), msg.GetContent()),
			Timestamp:        msg.GetTimestamp(),
			TopicSeq:         msg.TopicSeq,
			ClientMsgID:      msg.GetClientMsgId(),
			MentionedUserIDs: append([]int64(nil), msg.MentionedUserIDs...),
			MentionsTracked:  true,
			CreatedAt:        now,
		}
	}

	_, err := s.collection(CollectionMessages).InsertMany(ctx, docs, options.InsertMany().SetOrdered(false))
	if err != nil {
		var bulkErr mongo.BulkWriteException
		if errors.As(err, &bulkErr) {
			failed := make(map[int]struct{}, len(bulkErr.WriteErrors))
			allDuplicate := len(bulkErr.WriteErrors) > 0
			duplicateIndexes := make([]int, 0, len(bulkErr.WriteErrors))
			for _, we := range bulkErr.WriteErrors {
				failed[we.Index] = struct{}{}
				if IsDuplicateError(we) {
					duplicateIndexes = append(duplicateIndexes, we.Index)
				} else {
					allDuplicate = false
				}
			}
			inserted := make([]int, 0, len(msgs)-len(failed))
			for i := range msgs {
				if _, bad := failed[i]; !bad {
					inserted = append(inserted, i)
				}
			}
			if err := s.canonicalizeGroupBatchDuplicates(ctx, msgs, duplicateIndexes); err != nil {
				// Rows before the duplicate failure were already inserted.
				// Return them so the caller can still fan out the committed
				// subset before retrying the rest.
				return inserted, false, err
			}
			if allDuplicate {
				s.log.Debugf("group message batch duplicates: count=%d inserted=%d", len(msgs), len(inserted))
				return inserted, len(inserted) == 0, nil
			}
			s.log.Warnf("partial group message batch write: count=%d inserted=%d err=%v", len(msgs), len(inserted), err)
			return inserted, false, err
		}
		return nil, false, fmt.Errorf("insert group message batch: %w", err)
	}

	inserted := make([]int, len(msgs))
	for i := range inserted {
		inserted[i] = i
	}
	s.log.Debugf("group message batch saved: count=%d", len(msgs))
	return inserted, false, nil
}

// SaveSystemMessage saves a system notification using write扩散.
// Returns isDuplicate=true if the message already exists (idempotent).
func (s *Store) SaveSystem(ctx context.Context, msg *domain.Message) ([]int64, bool, error) {
	msgID, topicSeq := msg.ID, msg.TopicSeq
	s.incMongoOp(CollectionInboxes, "insert")
	parts := strings.Split(msg.GetTopic(), "_")
	if len(parts) != 2 {
		return nil, false, fmt.Errorf("invalid system topic format: %s", msg.GetTopic())
	}
	var targetUID int64
	if _, err := fmt.Sscanf(parts[1], "%d", &targetUID); err != nil {
		return nil, false, fmt.Errorf("parse system topic user ID: %w", err)
	}

	now := time.Now()
	inbox := &inboxMessageRow{
		UserID:           targetUID,
		MsgID:            msgID,
		Topic:            msg.GetTopic(),
		SenderID:         msg.GetSenderId(),
		MsgType:          msg.GetMsgType(),
		Content:          msg.GetContent(),
		ContentText:      search.ContentText(msg.GetMsgType(), msg.GetContent()),
		Timestamp:        msg.GetTimestamp(),
		TopicSeq:         topicSeq,
		ClientMsgID:      msg.GetClientMsgId(),
		MentionedUserIDs: append([]int64(nil), msg.MentionedUserIDs...),
		MentionsTracked:  true,
		Read:             false,
		CreatedAt:        now,
	}

	if _, err := s.collection(CollectionInboxes).InsertOne(ctx, inbox, options.InsertOne()); err != nil {
		if IsDuplicateError(err) {
			// A duplicate can be the idempotent client_msg_id retry or a seq
			// collision. Only the former is safe to swallow; look up the
			// canonical row scoped to this user AND topic, then rewrite the
			// caller's message so its receipt points at the durable row.
			clientID := msg.GetClientMsgId()
			if clientID != "" {
				var canonical inboxMessageRow
				findErr := s.collection(CollectionInboxes).FindOne(ctx, bson.M{
					"user_id": targetUID, "topic": msg.GetTopic(), "client_msg_id": clientID,
				}).Decode(&canonical)
				if findErr == nil {
					if normErr := normalizeFromInbox(msg, &canonical); normErr != nil {
						return nil, false, normErr
					}
					s.log.Debugf("duplicate system message repaired: client_msg_id=%s, msg_id=%d, seq=%d",
						clientID, msg.ID, msg.TopicSeq)
					return []int64{targetUID}, true, nil
				}
				if !errors.Is(findErr, mongo.ErrNoDocuments) {
					return nil, false, markTransient(fmt.Errorf("find canonical system message: %w", findErr))
				}
			}
			// Messages persisted without a client id can still be identified by
			// the exact same (user_id, topic, topic_seq, msg_id) row.
			var bySeq inboxMessageRow
			check := s.collection(CollectionInboxes).FindOne(ctx, bson.M{
				"user_id": targetUID, "topic": msg.GetTopic(), "topic_seq": topicSeq,
			}).Decode(&bySeq)
			if check == nil && bySeq.MsgID == msgID {
				if normErr := normalizeFromInbox(msg, &bySeq); normErr != nil {
					return nil, false, normErr
				}
				return []int64{targetUID}, true, nil
			}
			return nil, false, fmt.Errorf("insert system inbox message: conflicting duplicate topic=%s seq=%d msg_id=%d: %w",
				msg.GetTopic(), topicSeq, msgID, err)
		}
		return nil, false, markTransient(fmt.Errorf("insert system inbox message: %w", err))
	}

	s.enqueueSearchBestEffort(ctx, msg)
	return []int64{targetUID}, false, nil
}

// BackupTopicSeq saves the current max seq for the Redis-fallback allocator.
// Production's Mongo allocator updates this document atomically and does not
// call this method.
func (s *Store) BackupTopicSeq(ctx context.Context, topic string, seq uint64) error {
	s.incMongoOp(CollectionTopicSeqs, "update")
	_, err := s.collection(CollectionTopicSeqs).UpdateOne(ctx,
		bson.M{"topic": topic},
		bson.M{
			"$max":         bson.M{"max_seq": seq},
			"$setOnInsert": bson.M{"topic": topic, "updated_at": time.Now()},
		},
		options.UpdateOne().SetUpsert(true))
	if err != nil {
		return markTransient(fmt.Errorf("backup topic seq: %w", err))
	}
	return nil
}

// SaveMentionInbox saves @mention notifications for specified users.
// This implements the special write扩散 for @mentions in large groups (read扩散).
// Returns ErrDuplicateKey if a mention already exists (idempotent).
func (s *Store) SaveMentionInbox(ctx context.Context, msg *domain.Message, mentionedUserIDs []int64) error {
	msgID, topicSeq := msg.ID, msg.TopicSeq
	if len(mentionedUserIDs) == 0 {
		return nil
	}
	unique := make([]int64, 0, len(mentionedUserIDs))
	seen := make(map[int64]struct{}, len(mentionedUserIDs))
	for _, uid := range mentionedUserIDs {
		if uid <= 0 {
			continue
		}
		if _, ok := seen[uid]; ok {
			continue
		}
		seen[uid] = struct{}{}
		unique = append(unique, uid)
	}
	if len(unique) == 0 {
		return nil
	}

	s.incMongoOp(CollectionMentionInboxes, "insert")
	now := time.Now()
	docs := make([]interface{}, 0, len(unique))
	for _, uid := range unique {
		docs = append(docs, &mentionMessageRow{
			UserID:      uid,
			MsgID:       msgID,
			Topic:       msg.GetTopic(),
			SenderID:    msg.GetSenderId(),
			MsgType:     msg.GetMsgType(),
			Content:     msg.GetContent(),
			Timestamp:   msg.GetTimestamp(),
			TopicSeq:    topicSeq,
			ClientMsgID: msg.GetClientMsgId(),
			Read:        false,
			CreatedAt:   now,
		})
	}

	_, err := s.collection(CollectionMentionInboxes).InsertMany(ctx, docs, options.InsertMany().SetOrdered(false))
	if err != nil {
		// With unordered inserts, duplicate errors are returned as BulkWriteException.
		// Every duplicate is only safe when all mentioned users already have the
		// same message; otherwise the missing rows must be repaired by retrying.
		if bulkErr, ok := err.(mongo.BulkWriteException); ok {
			allDuplicate := len(bulkErr.WriteErrors) > 0
			for _, we := range bulkErr.WriteErrors {
				if !IsDuplicateError(we) {
					allDuplicate = false
					break
				}
			}
			if allDuplicate {
				existing, countErr := s.collection(CollectionMentionInboxes).CountDocuments(ctx, bson.M{
					"user_id": bson.M{"$in": unique}, "topic": msg.GetTopic(), "client_msg_id": msg.GetClientMsgId(),
				})
				if countErr != nil {
					return markTransient(fmt.Errorf("verify duplicate mention inbox: %w", countErr))
				}
				if existing != int64(len(unique)) {
					return fmt.Errorf("duplicate mention inbox is incomplete: topic=%s seq=%d expected=%d existing=%d",
						msg.GetTopic(), topicSeq, len(unique), existing)
				}
				s.log.Debugf("duplicate mention inbox ignored: client_msg_id=%s",
					msg.GetClientMsgId())
				return nil
			}
		}
		return markTransient(fmt.Errorf("insert mention inbox: %w", err))
	}

	s.log.Debugf("mention inbox saved: msg_id=%d, topic=%s, users=%v", msgID, msg.GetTopic(), unique)
	return nil
}
