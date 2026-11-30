package mongostore

import (
	"errors"
	"strings"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"nonoka-im/internal/metrics"
)

var (
	ErrRecallNotFound         = errors.New("message not found or already recalled")
	ErrRecallExpired          = errors.New("message recall window expired")
	errTransactionalDuplicate = errors.New("message already persisted")
)

const (
	// Collection names
	CollectionMessages       = "messages"            // group messages (read扩散)
	CollectionInboxes        = "inboxes"             // user inboxes (write扩散 for P2P)
	CollectionTopicSeqs      = "topic_seqs"          // topic max seq backup
	CollectionMentionInboxes = "mention_inboxes"     // group @mention inbox (for large groups)
	CollectionDeliveryStatus = "delivery_status"     // message delivery tracking per user
	CollectionAgentOutbox    = "agent_event_outbox"  // transactional Agent trigger events
	CollectionSearchOutbox   = "search_index_outbox" // durable Meilisearch index tasks
	// CollectionAgentOutboxTopics stores one head/tail pointer per outbox
	// topic. ClaimOutbox uses it as the only ordering gate, so a backlog only
	// pays for the per-topic head row instead of a per-row $lookup.
	CollectionAgentOutboxTopics = "agent_outbox_topics"

	// agentEventMaxAttempts caps per-row publish attempts in the outbox relay.
	// Rows exceeding it are parked with status "failed" (never deleted) so an
	// operator can inspect and replay them manually.
	agentEventMaxAttempts = 50
	// agentEventPublishedRetention bounds how long published outbox rows are
	// kept before the relay prunes them during normal operation.
	agentEventPublishedRetention = 24 * time.Hour
	// agentEventPruneLimit bounds a single prune pass so cleanup cannot stall
	// the relay when a large backlog of published rows accumulates.
	agentEventPruneLimit = 500

	// outboxTopicReady means head_id points at the next row to publish.
	// outboxTopicIdle means the topic has no non-terminal row.
	outboxTopicReady = "ready"
	outboxTopicIdle  = "idle"

	// outboxHeadsRebuildMarkerID is a marker document in
	// CollectionAgentOutboxTopics. Its presence means the one-off head backfill
	// for legacy rows completed, so relays can skip the full scan on restart.
	outboxHeadsRebuildMarkerID = "__outbox_heads_rebuild_v1"
)

// storedMessageRow represents a message stored in MongoDB (read扩散 for groups).
type storedMessageRow struct {
	MsgID            int64     `bson:"msg_id"`
	Topic            string    `bson:"topic"`
	SenderID         int64     `bson:"sender_id"`
	MsgType          int32     `bson:"msg_type"`
	Content          []byte    `bson:"content"`
	ContentText      string    `bson:"content_text,omitempty"`
	Timestamp        int64     `bson:"timestamp"`
	TopicSeq         uint64    `bson:"topic_seq"`
	ClientMsgID      string    `bson:"client_msg_id,omitempty"`
	MentionedUserIDs []int64   `bson:"mentioned_user_ids,omitempty"`
	MentionsTracked  bool      `bson:"mentions_tracked,omitempty"`
	Recalled         bool      `bson:"recalled,omitempty"`
	CreatedAt        time.Time `bson:"created_at"`
}

// inboxMessageRow represents a message in user's inbox (write扩散).
type inboxMessageRow struct {
	UserID           int64     `bson:"user_id"`
	MsgID            int64     `bson:"msg_id"`
	Topic            string    `bson:"topic"`
	SenderID         int64     `bson:"sender_id"`
	MsgType          int32     `bson:"msg_type"`
	Content          []byte    `bson:"content"`
	ContentText      string    `bson:"content_text,omitempty"`
	Timestamp        int64     `bson:"timestamp"`
	TopicSeq         uint64    `bson:"topic_seq"`
	ClientMsgID      string    `bson:"client_msg_id,omitempty"`
	MentionedUserIDs []int64   `bson:"mentioned_user_ids,omitempty"`
	MentionsTracked  bool      `bson:"mentions_tracked,omitempty"`
	Recalled         bool      `bson:"recalled,omitempty"`
	Read             bool      `bson:"read"`
	DeliveredAt      time.Time `bson:"delivered_at,omitempty"`
	CreatedAt        time.Time `bson:"created_at"`
}

// topicSeqBackupRow stores the max seq for a topic as a fallback.
type topicSeqBackupRow struct {
	Topic     string    `bson:"topic"`
	MaxSeq    uint64    `bson:"max_seq"`
	UpdatedAt time.Time `bson:"updated_at"`
}

// mentionMessageRow stores @mention notifications for users in large groups.
// This is a special write扩散 for @mentions in read扩散 groups.
type mentionMessageRow struct {
	UserID      int64     `bson:"user_id"`
	MsgID       int64     `bson:"msg_id"`
	Topic       string    `bson:"topic"`
	SenderID    int64     `bson:"sender_id"`
	MsgType     int32     `bson:"msg_type"`
	Content     []byte    `bson:"content"`
	ContentText string    `bson:"content_text,omitempty"`
	Timestamp   int64     `bson:"timestamp"`
	TopicSeq    uint64    `bson:"topic_seq"`
	ClientMsgID string    `bson:"client_msg_id,omitempty"`
	Recalled    bool      `bson:"recalled,omitempty"`
	Read        bool      `bson:"read"`
	DeliveredAt time.Time `bson:"delivered_at,omitempty"`
	CreatedAt   time.Time `bson:"created_at"`
}

// deliveryStatusRow tracks whether a message has been delivered to a specific user.
// Used for both write扩散 and read扩散 messages.
type deliveryStatusRow struct {
	UserID      int64     `bson:"user_id"`
	MsgID       int64     `bson:"msg_id"`
	Topic       string    `bson:"topic"`
	TopicSeq    uint64    `bson:"topic_seq"`
	DeliveredAt time.Time `bson:"delivered_at"`
}

// outboxRow is written in the same MongoDB transaction as the IM
// message. The relay publishes Payload to Kafka and then marks the row
// published. Rows are retained after publishing for audit and duplicate
// detection; event_id is the idempotency boundary.
type outboxRow struct {
	ID       bson.ObjectID `bson:"_id,omitempty"`
	EventID  string        `bson:"event_id"`
	MsgID    int64         `bson:"msg_id"`
	Topic    string        `bson:"topic"`
	TopicSeq uint64        `bson:"topic_seq"`
	Payload  []byte        `bson:"payload"`
	Status   string        `bson:"status"`
	// Head marks the only claimable row for a topic. The topic state document
	// in CollectionAgentOutboxTopics owns the authoritative pointer; this flag
	// exists so ClaimOutbox can use a single indexed equality match.
	Head          bool      `bson:"head,omitempty"`
	Attempts      int       `bson:"attempts"`
	NextAttemptAt time.Time `bson:"next_attempt_at"`
	LockedUntil   time.Time `bson:"locked_until,omitempty"`
	LastError     string    `bson:"last_error,omitempty"`
	CreatedAt     time.Time `bson:"created_at"`
	PublishedAt   time.Time `bson:"published_at,omitempty"`
}

// outboxTopicRow is the per-topic queue head. _id is the topic name so the
// document is unique by construction and can be updated with a single
// document-level write conflict boundary.
type outboxTopicRow struct {
	ID        string        `bson:"_id"`
	Topic     string        `bson:"topic"`
	HeadID    bson.ObjectID `bson:"head_id,omitempty"`
	HeadSeq   uint64        `bson:"head_seq,omitempty"`
	TailSeq   uint64        `bson:"tail_seq,omitempty"`
	State     string        `bson:"state"`
	UpdatedAt time.Time     `bson:"updated_at"`
}

// outboxHeadsRebuildMarker records that the one-off head backfill completed.
// It lives in CollectionAgentOutboxTopics next to the state rows; topic names
// never start with the reserved marker prefix.
type outboxHeadsRebuildMarker struct {
	ID        string    `bson:"_id"`
	Kind      string    `bson:"kind"`
	Version   int       `bson:"version"`
	Completed bool      `bson:"completed"`
	UpdatedAt time.Time `bson:"updated_at"`
}

// Sentinels used inside the message+outbox transaction. DuplicateKeyError from
// MongoDB aborts a transaction on the server; swallowing it makes the later
// commit fail with NoSuchTransaction and the driver retries the callback until
// its deadline. Returning this sentinel lets WithTransaction abort cleanly with
// a deterministic duplicate outcome.
var errAgentEventDuplicate = errors.New("agent event already recorded")

// Store handles MongoDB persistence for messages.
type Store struct {
	db            *mongo.Database
	metrics       *metrics.Metrics
	log           *log.Helper
	writeConcern  *writeconcern.WriteConcern
	searchEnabled bool
	// searchIndexes controls creation of the Mongo search-only indexes
	// (messages_topic_time / inbox_topic_time). It defaults to true and should
	// be set from the active search backend before EnsureIndexes runs.
	searchIndexes bool
}

// NewStore creates a new Store.
func NewStore(db *mongo.Database, logger log.Logger, m ...*metrics.Metrics) *Store {
	s := &Store{
		db:            db,
		log:           log.NewHelper(logger),
		writeConcern:  writeconcern.Majority(),
		searchIndexes: true,
	}
	if len(m) > 0 {
		s.metrics = m[0]
	}
	return s
}

// SetWriteConcern configures the MongoDB write concern from a string label.
// Supported labels:
//   - "majority"       : w="majority", journal follows the server default
//     (durable for a replica set; recommended for IM messages)
//   - "majority_jfalse": w="majority", j=false (lower latency, crash-loss window)
//   - "w1"             : w=1, j=false (fastest, not crash-safe; opt-in only)
//
// SetSearchEnabled makes message writes enqueue durable search-index tasks in
// the same MongoDB transaction. It must be set before the consumer starts.
func (s *Store) SetSearchEnabled(enabled bool) { s.searchEnabled = enabled }

// SetSearchIndexes controls whether EnsureIndexes creates the indexes used only
// by the MongoDB search backend (messages_topic_time / inbox_topic_time). Set
// it to false when search is disabled or another backend (for example
// Meilisearch) is active. It never drops existing indexes, so a deployment that
// switches backends keeps them until an operator drops them manually. It must
// be set before EnsureIndexes runs.
func (s *Store) SetSearchIndexes(enabled bool) { s.searchIndexes = enabled }

func (s *Store) SetWriteConcern(label string) {
	switch strings.ToLower(label) {
	case "majority":
		s.writeConcern = writeconcern.Majority()
	case "majority_jfalse":
		journal := false
		s.writeConcern = &writeconcern.WriteConcern{W: writeconcern.WCMajority, Journal: &journal}
	case "w1", "", "default":
		fallthrough
	default:
		s.writeConcern = writeconcern.W1()
	}
}

// collection returns a collection handle configured with the current write concern.
func (s *Store) collection(name string) *mongo.Collection {
	return s.db.Collection(name, options.Collection().SetWriteConcern(s.writeConcern))
}

// SetMetrics configures the metrics collector for storage operations.
func (s *Store) SetMetrics(m *metrics.Metrics) {
	s.metrics = m
}

// incMongoOp increments the MongoDB operation counter if metrics is configured.
func (s *Store) incMongoOp(collection, op string) {
	if s.metrics != nil {
		s.metrics.IncMongoOps(collection, op)
	}
}

// IsDuplicateError checks if a MongoDB error is a duplicate key error.
func IsDuplicateError(err error) bool {
	if err == nil {
		return false
	}
	return mongo.IsDuplicateKeyError(err)
}

// Public read methods map storage rows to domain types so the application
// layer never sees MongoDB structs.

// Exported row aliases are used by storage/adapters that need to decode the
// MongoDB document shape without exposing the private struct names.
type (
	StoredMessage  = storedMessageRow
	InboxMessage   = inboxMessageRow
	MentionMessage = mentionMessageRow
	TopicSeqBackup = topicSeqBackupRow
)
