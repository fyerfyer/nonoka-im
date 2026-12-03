package imdata

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"

	"github.com/go-kratos/kratos/v2/log"
	"gorm.io/gorm"
)

// ConversationRow is the per-user conversation summary stored in PostgreSQL.
func (ConversationRow) TableName() string { return "conversations" }

type ConversationRow struct {
	ID             int64  `gorm:"primaryKey;autoIncrement"`
	UserID         int64  `gorm:"index:idx_conversations_user_updated,priority:1;index:idx_conversations_user_topic,unique,priority:1;not null"`
	Topic          string `gorm:"index:idx_conversations_user_topic,unique,priority:2;size:64;not null"`
	Type           string `gorm:"size:16;not null"`
	PeerID         int64  `gorm:"not null"`
	PeerUsername   string `gorm:"size:50"`
	LastMsgPreview string `gorm:"size:255"`
	LastMsgAt      int64
	LastSeq        uint64 `gorm:"default:0"`
	LastReadSeq    uint64 `gorm:"default:0"`
	UnreadCount    int32  `gorm:"default:0"`
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// ConversationRepo provides persistent conversation summary operations.
type ConversationRepo interface {
	UpsertConversations(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64) error
	ListConversations(ctx context.Context, userID int64, limit int32, offset int64) ([]*domain.Conversation, error)
	MarkRead(ctx context.Context, userID int64, topic string, upToSeq uint64) error
	ReadCursor(ctx context.Context, userID int64, topic string) (lastReadSeq uint64, err error)
	AdvanceRead(ctx context.Context, userID int64, topic string, expectedReadSeq, upToSeq uint64, marked int32) (bool, error)
}

type conversationRepo struct {
	db  *gorm.DB
	log *log.Helper
}

func NewConversationRepo(db *gorm.DB, logger log.Logger) ConversationRepo {
	return &conversationRepo{db: db, log: log.NewHelper(logger)}
}

// UpsertConversations updates every recipient's summary in one statement.
// It is the synchronous fallback when no coalescer is configured; one message
// means one unread for every non-sender. The statement itself is shared with
// the coalescer path, which supplies explicit per-user unread deltas.
func (r *conversationRepo) UpsertConversations(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64) error {
	return r.upsertConversations(ctx, userIDs, msg, topicSeq, nil, nil)
}

// UpsertConversationsWithUnread is the coalescer path. unread carries the
// number of genuinely new messages per recipient in this flush; because the
// sequence allocator can leave gaps, unread must not be derived from seq
// subtraction.
func (r *conversationRepo) UpsertConversationsWithUnread(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32) error {
	return r.upsertConversations(ctx, userIDs, msg, topicSeq, unread, nil)
}

// UpsertConversationsWithReadThrough is the batch-coalescer path. readThrough
// carries each sender's own highest seq in the flushed batch so multiple
// senders in one group batch all advance their read cursor.
func (r *conversationRepo) UpsertConversationsWithReadThrough(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32, readThrough map[int64]uint64) error {
	return r.upsertConversations(ctx, userIDs, msg, topicSeq, unread, readThrough)
}

func (r *conversationRepo) upsertConversations(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32, readThrough map[int64]uint64) error {
	if msg == nil || msg.Topic == "" || len(userIDs) == 0 {
		return nil
	}
	topicType := domain.ParseTopicType(msg.Topic)
	if topicType != domain.TopicTypeP2P && topicType != domain.TopicTypeGroup {
		return nil
	}

	preview := previewForMessage(msg)
	convType := topicTypeString(topicType)

	unique := make([]int64, 0, len(userIDs))
	seen := make(map[int64]struct{}, len(userIDs))
	for _, userID := range userIDs {
		if userID <= 0 {
			continue
		}
		if _, ok := seen[userID]; ok {
			continue
		}
		seen[userID] = struct{}{}
		unique = append(unique, userID)
	}
	if len(unique) == 0 {
		return nil
	}
	// Deterministic row order prevents concurrent flushes for the same group
	// from taking PostgreSQL row locks in opposite orders (deadlock 40P01).
	slices.Sort(unique)

	peerIDs := make(map[int64]int64, len(unique))
	if topicType == domain.TopicTypeP2P {
		uid1, uid2, err := domain.ExtractUserIDsFromP2PTopic(msg.Topic)
		if err != nil {
			return fmt.Errorf("extract p2p user ids: %w", err)
		}
		for _, userID := range unique {
			if userID == uid1 {
				peerIDs[userID] = uid2
			} else {
				peerIDs[userID] = uid1
			}
		}
		// Peer usernames are display-only. Loading them on every message adds
		// a PostgreSQL query to the hot path; ListConversations backfills them
		// lazily from one IN query when a row is actually rendered.
	}

	users := make([]int64, 0, len(unique))
	deltas := make([]int32, 0, len(unique))
	peerIDArray := make([]int64, 0, len(unique))
	lastReadSeqs := make([]int64, 0, len(unique))
	for _, userID := range unique {
		delta := int32(0)
		lastRead := uint64(0)
		if readThrough != nil {
			if unread != nil {
				// The batch coalescer computes exact deltas for every recipient,
				// including a sender who also received other members' messages.
				delta = unread[userID]
			}
			// A group batch can contain messages from several senders. Advance
			// a sender's cursor to their own highest message, but not past
			// other members' messages that are still unread in this flush.
			if delta == 0 {
				lastRead = readThrough[userID]
			}
		} else if userID == msg.SenderID {
			// Single-message/fallback path: the sender has read their own
			// message, so its seq is the cursor. Its unread delta is always 0.
			lastRead = topicSeq
		} else if unread != nil {
			delta = unread[userID]
		} else {
			// Direct/synchronous fallback: one message means one unread.
			delta = 1
		}
		lastReadSeqs = append(lastReadSeqs, int64(lastRead))
		users = append(users, userID)
		deltas = append(deltas, delta)
		peerIDArray = append(peerIDArray, peerIDs[userID])
	}

	// One statement updates the entire recipient set. unnest() turns the four
	// parallel arrays into rows, so the parameter count stays fixed at nine
	// regardless of group size. The previous multi-row VALUES/ON CONFLICT
	// statement needed twelve parameters per user, so its bind count and parse
	// size grew with the group and had to be chunked at 500 users; a
	// 1000-member group now flushes in one round trip.
	//
	// The statement bypasses gorm's Exec helper on purpose: it expands slice
	// arguments into one placeholder per element, which would turn a 1000-user
	// array into 1000 bind parameters. ConnPool.ExecContext (including an active
	// transaction) passes the slices through to pgx as native PostgreSQL arrays.
	//
	// The ON CONFLICT guards are unchanged and intentional:
	//   - last_seq is GREATEST(..., EXCLUDED.last_seq), so an out-of-order
	//     flush never regresses the cursor.
	//   - preview/last_msg_at/type/peer_id/updated_at only move when
	//     EXCLUDED.last_seq >= conversations.last_seq.
	//   - unread only increases when this flush is strictly newer than both the
	//     stored tail and the stored read cursor. A duplicate flush of the same
	//     seq therefore adds nothing, and a delayed coalescer write cannot
	//     resurrect unread after a read receipt. The delta is additionally
	//     clamped to the sequence range above the stored read cursor: a flush
	//     that spans seqs 41..51 after the user read through 50 contributes
	//     only seq 51, not all eleven messages in the coalesced batch.
	//   - last_read_seq never moves backwards: the read-through array carries
	//     each sender's own highest seq (0 for non-senders), and GREATEST keeps
	//     the current value. A sender with unread messages from other senders
	//     carries 0 so those messages are not marked read by this flush.
	const upsertConversationsSQL = `
		INSERT INTO conversations
			(user_id, topic, type, peer_id, peer_username, last_msg_preview, last_msg_at, last_seq, last_read_seq, unread_count, created_at, updated_at)
		SELECT
			u.user_id,
			$1,
			$2,
			u.peer_id,
			'',
			$3,
			$4,
			$5,
			u.last_read_seq,
			u.delta,
			NOW(),
			NOW()
		FROM unnest($6::bigint[], $7::int[], $8::bigint[], $9::bigint[]) AS u(user_id, delta, peer_id, last_read_seq)
		ON CONFLICT (user_id, topic) DO UPDATE SET
			type = CASE WHEN EXCLUDED.last_seq >= conversations.last_seq THEN EXCLUDED.type ELSE conversations.type END,
			peer_id = CASE WHEN EXCLUDED.last_seq >= conversations.last_seq THEN EXCLUDED.peer_id ELSE conversations.peer_id END,
			peer_username = CASE WHEN EXCLUDED.peer_username <> '' THEN EXCLUDED.peer_username ELSE conversations.peer_username END,
			last_msg_preview = CASE WHEN EXCLUDED.last_seq >= conversations.last_seq THEN EXCLUDED.last_msg_preview ELSE conversations.last_msg_preview END,
			last_msg_at = CASE WHEN EXCLUDED.last_seq >= conversations.last_seq THEN EXCLUDED.last_msg_at ELSE conversations.last_msg_at END,
			last_seq = GREATEST(conversations.last_seq, EXCLUDED.last_seq),
			last_read_seq = GREATEST(conversations.last_read_seq, EXCLUDED.last_read_seq),
			unread_count = GREATEST(0, conversations.unread_count +
				CASE WHEN EXCLUDED.last_seq > conversations.last_seq
				          AND EXCLUDED.last_seq > conversations.last_read_seq
				     THEN LEAST(
				          EXCLUDED.unread_count,
				          GREATEST(0, EXCLUDED.last_seq - conversations.last_read_seq))
				     ELSE 0 END),
			updated_at = CASE WHEN EXCLUDED.last_seq >= conversations.last_seq THEN EXCLUDED.updated_at ELSE conversations.updated_at END
	`
	if err := r.execRaw(ctx, upsertConversationsSQL,
		msg.Topic, convType, preview, msg.Timestamp, topicSeq,
		users, deltas, peerIDArray, lastReadSeqs,
	); err != nil {
		return fmt.Errorf("upsert conversations: %w", err)
	}
	return nil
}

// execRaw executes one parameterized statement through the active gorm
// connection (or transaction). It exists because gorm.Exec expands slice
// arguments into a parenthesized list, while PostgreSQL array parameters need
// the slice to stay a single bind value.
func (r *conversationRepo) execRaw(ctx context.Context, query string, args ...any) error {
	db := r.db.WithContext(ctx)
	if db.Statement == nil || db.Statement.ConnPool == nil {
		return errors.New("conversation repo: database connection unavailable")
	}
	_, err := db.Statement.ConnPool.ExecContext(ctx, query, args...)
	return err
}

// usernames loads all requested usernames in one query.
func (r *conversationRepo) usernames(ctx context.Context, ids []int64) (map[int64]string, error) {
	out := make(map[int64]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	var rows []User
	if err := r.db.WithContext(ctx).Select("id", "username").Where("id IN ?", ids).Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		out[row.ID] = row.Username
	}
	return out, nil
}

func (r *conversationRepo) ListConversations(ctx context.Context, userID int64, limit int32, offset int64) ([]*domain.Conversation, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	var rows []*ConversationRow
	result := r.db.WithContext(ctx).Where("user_id = ?", userID).Order("updated_at DESC").Limit(int(limit)).Offset(int(offset)).Find(&rows)
	if result.Error != nil {
		return nil, fmt.Errorf("list conversations: %w", result.Error)
	}
	// Backfill peer usernames for rows written before the batch upsert stored
	// them, in one query instead of one query per row.
	missing := make([]int64, 0)
	seen := make(map[int64]struct{})
	for _, row := range rows {
		if row.Type == "p2p" && row.PeerUsername == "" && row.PeerID > 0 {
			if _, ok := seen[row.PeerID]; ok {
				continue
			}
			seen[row.PeerID] = struct{}{}
			missing = append(missing, row.PeerID)
		}
	}
	if len(missing) > 0 {
		if names, err := r.usernames(ctx, missing); err == nil {
			for _, row := range rows {
				if row.PeerUsername == "" {
					row.PeerUsername = names[row.PeerID]
				}
			}
		}
	}
	out := make([]*domain.Conversation, 0, len(rows))
	for _, row := range rows {
		out = append(out, toDomainConversation(row))
	}
	return out, nil
}

// MarkRead advances the read cursor and decrements unread by the messages that
// the new cursor covers. It is the HTTP/legacy entry point and uses the same
// CAS update as the precise WS path; callers that can count unread messages
// should use AdvanceRead directly.
func (r *conversationRepo) MarkRead(ctx context.Context, userID int64, topic string, upToSeq uint64) error {
	const maxAttempts = 5
	for attempt := 0; attempt < maxAttempts; attempt++ {
		var row struct {
			LastReadSeq uint64
			LastSeq     uint64
			UnreadCount int32
		}
		err := r.db.WithContext(ctx).Model(&ConversationRow{}).
			Select("last_read_seq", "last_seq", "unread_count").
			Where("user_id = ? AND topic = ?", userID, topic).
			Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("mark conversation read: %w", err)
		}
		target := upToSeq
		if target == 0 {
			target = row.LastSeq
		}
		if target <= row.LastReadSeq {
			return nil
		}
		// Marking at or past the known tail consumes every currently counted
		// unread message, regardless of sequence gaps. A partial cursor can
		// only be apportioned by sequence; clamp so the counter never goes
		// negative.
		marked := row.UnreadCount
		if target < row.LastSeq {
			delta := target - row.LastReadSeq
			if delta < uint64(row.UnreadCount) {
				marked = int32(delta)
			}
		}
		if marked < 0 {
			marked = 0
		}
		advanced, err := r.AdvanceRead(ctx, userID, topic, row.LastReadSeq, target, marked)
		if err != nil {
			return err
		}
		if advanced {
			return nil
		}
	}
	return fmt.Errorf("mark conversation read: cursor changed after %d attempts", maxAttempts)
}

// ReadCursor returns the persisted read watermark. A missing summary means the
// user has not read anything yet, so it is not an error.
func (r *conversationRepo) ReadCursor(ctx context.Context, userID int64, topic string) (uint64, error) {
	var row struct {
		LastReadSeq uint64
	}
	err := r.db.WithContext(ctx).Model(&ConversationRow{}).
		Select("last_read_seq").
		Where("user_id = ? AND topic = ?", userID, topic).
		Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read conversation cursor: %w", err)
	}
	return row.LastReadSeq, nil
}

// AdvanceRead atomically advances last_read_seq and decrements unread_count.
// The predicate on last_read_seq makes concurrent coalescer/MarkRead writers
// safe: a false return tells the caller to re-read and recount. When the read
// receipt wins the race against the coalescer's first insert (expected cursor
// 0, no row yet), a placeholder row records the cursor so the later upsert
// does not resurrect already-read messages as unread.
func (r *conversationRepo) AdvanceRead(ctx context.Context, userID int64, topic string, expectedReadSeq, upToSeq uint64, marked int32) (bool, error) {
	if marked < 0 {
		marked = 0
	}
	result := r.db.WithContext(ctx).Exec(`
		UPDATE conversations
		SET last_read_seq = ?, unread_count = GREATEST(0, unread_count - ?)
		WHERE user_id = ? AND topic = ? AND last_read_seq = ? AND last_read_seq < ?`,
		upToSeq, marked, userID, topic, expectedReadSeq, upToSeq)
	if result.Error != nil {
		return false, fmt.Errorf("advance conversation read position: %w", result.Error)
	}
	if result.RowsAffected > 0 {
		return true, nil
	}
	if expectedReadSeq != 0 || upToSeq == 0 {
		return false, nil
	}

	topicType := domain.ParseTopicType(topic)
	if topicType != domain.TopicTypeP2P && topicType != domain.TopicTypeGroup {
		return false, nil
	}
	peerID := int64(0)
	if topicType == domain.TopicTypeP2P {
		uid1, uid2, err := domain.ExtractUserIDsFromP2PTopic(topic)
		if err != nil {
			return false, fmt.Errorf("extract p2p peer for conversation: %w", err)
		}
		if userID == uid1 {
			peerID = uid2
		} else {
			peerID = uid1
		}
	}
	now := time.Now()
	insert := r.db.WithContext(ctx).Exec(`
		INSERT INTO conversations
			(user_id, topic, type, peer_id, peer_username, last_msg_preview, last_msg_at, last_seq, last_read_seq, unread_count, created_at, updated_at)
		VALUES (?, ?, ?, ?, '', '', 0, 0, ?, 0, ?, ?)
		ON CONFLICT (user_id, topic) DO NOTHING`,
		userID, topic, topicTypeString(topicType), peerID, upToSeq, now, now)
	if insert.Error != nil {
		return false, fmt.Errorf("record conversation read cursor: %w", insert.Error)
	}
	return insert.RowsAffected > 0, nil
}

func toDomainConversation(row *ConversationRow) *domain.Conversation {
	return &domain.Conversation{
		ID: row.ID, UserID: row.UserID, Topic: row.Topic, Type: row.Type, PeerID: row.PeerID,
		PeerUsername: row.PeerUsername, LastMsgPreview: row.LastMsgPreview, LastMsgAt: row.LastMsgAt,
		LastSeq: row.LastSeq, LastReadSeq: row.LastReadSeq, UnreadCount: row.UnreadCount,
		CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}
}

func topicTypeString(t domain.TopicType) string {
	switch t {
	case domain.TopicTypeP2P:
		return "p2p"
	case domain.TopicTypeGroup:
		return "group"
	default:
		return "unknown"
	}
}

func truncatePreview(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

func previewForMessage(msg *domain.Message) string {
	switch msg.Type {
	case domain.MessageTypeImage:
		return "[图片]"
	case domain.MessageTypeFile:
		return "[文件]"
	default:
		return truncatePreview(string(msg.Content), 120)
	}
}

var _ ConversationRepo = (*conversationRepo)(nil)
