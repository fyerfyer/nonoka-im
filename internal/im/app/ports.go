package app

import (
	"context"
	"errors"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/messaging"
)

// Typed usecase errors. Transport adapters map these to protocol error codes
// instead of parsing strings.
var (
	ErrAuthRequired           = errors.New("authentication required")
	ErrInvalidTopic           = errors.New("invalid topic")
	ErrTopicDenied            = errors.New("topic access denied")
	ErrMessageTooLarge        = errors.New("message too large")
	ErrUnsupportedMessageType = domain.ErrUnsupportedMessageType
	ErrInvalidMessageContent  = domain.ErrInvalidMessageContent
	ErrTooManyMentions        = errors.New("too many mentioned users")
	ErrClientMsgIDReq         = errors.New("client_msg_id is required")
	ErrDeliveryFailed         = errors.New("message delivery failed")
	ErrBatchPushUnsupported   = errors.New("batch push messages is not supported by the configured pusher")
	ErrInvalidCursor          = errors.New("invalid cursor")
	ErrGroupNotFound          = errors.New("group not found")
	ErrGroupForbidden         = errors.New("group access denied")
	ErrGroupOwnerCannotLeave  = errors.New("group owner cannot leave without transferring ownership")
	ErrInvalidGroupName       = errors.New("group name is required")
	ErrSearchUnavailable      = errors.New("search is not configured")
	ErrInvalidSearchQuery     = errors.New("search query or has_file filter is required")
	// ErrIdempotencyConflict is the transport-mappable alias of the domain
	// conflict returned when a client_msg_id is reused for a different payload.
	ErrIdempotencyConflict = domain.ErrIdempotencyConflict
)

// IDGenerator generates globally unique message IDs. A lease-backed
// implementation returns an error once its local validity window has elapsed,
// so the consumer can retry instead of persisting a potentially colliding ID.
type IDGenerator interface {
	NextID() (int64, error)
}

// SeqGenerator allocates per-topic sequence numbers.
type SeqGenerator interface {
	NextSeq(ctx context.Context, topic string) (uint64, error)
	NextSeqBatch(ctx context.Context, topic string, count int) ([]uint64, error)
}

// MessageWriter persists messages and, when provided, the agent outbox row in
// the same transaction.
type MessageWriter interface {
	SaveP2P(ctx context.Context, msg *domain.Message, outbox *domain.OutboxEvent) (recipients []int64, duplicate bool, err error)
	SaveGroup(ctx context.Context, msg *domain.Message, outbox *domain.OutboxEvent) (duplicate bool, err error)
	SaveGroupBatch(ctx context.Context, msgs []*domain.Message) (inserted []int, duplicate bool, err error)
	SaveSystem(ctx context.Context, msg *domain.Message) (recipients []int64, duplicate bool, err error)
	SaveMentionInbox(ctx context.Context, msg *domain.Message, mentionedUserIDs []int64) error
	BackupTopicSeq(ctx context.Context, topic string, seq uint64) error
}

// SearchIndex is the optional keyword-search backend. Implementations receive
// an already-authorized topic and must never widen the topic filter.
type SearchIndex interface {
	Search(ctx context.Context, topic, query string, filter domain.SearchFilter, limit, offset int) ([]domain.SearchHit, bool, error)
	Healthy(ctx context.Context) error
}

// SearchIndexRepository stores the durable index outbox and relay state.
type SearchIndexRepository interface {
	ClaimSearchIndexTask(ctx context.Context) (*domain.SearchIndexTask, error)
	ClaimSearchIndexTasks(ctx context.Context, limit int) ([]*domain.SearchIndexTask, error)
	CompleteSearchIndexTask(ctx context.Context, id string) error
	FailSearchIndexTask(ctx context.Context, id string, taskErr error, backoff time.Duration) error
	AbandonSearchIndexTask(ctx context.Context, id string) error
	SearchIndexStats(ctx context.Context) (pending, failed int64, oldestAge time.Duration, err error)
	PrunePublishedSearchTasks(ctx context.Context) error
}

// MessageReader is the authorized read surface used by pull/recall/receipts.
type MessageReader interface {
	GetOfflineMessages(ctx context.Context, userID int64, topic string, lastSeq uint64, limit int) ([]domain.InboxMessage, error)
	GetGroupMessages(ctx context.Context, topic string, lastSeq uint64, limit int) ([]domain.Message, error)
	GetHistoryMessages(ctx context.Context, userID int64, topic string, endSeq uint64, limit int) ([]domain.InboxMessage, bool, error)
	GetRecentMessages(ctx context.Context, userID int64, topic string, limit int) ([]domain.InboxMessage, error)
	GetMessageForUser(ctx context.Context, userID int64, topic string, msgID int64) (domain.InboxMessage, error)
	GetMessageByClientID(ctx context.Context, userID int64, topic, clientMsgID string) (domain.InboxMessage, error)
	GetMentionMessages(ctx context.Context, userID int64, topic string, lastSeq uint64, limit int) ([]domain.MentionMessage, error)
	GetTopicMaxSeq(ctx context.Context, topic string) (uint64, error)
	GetMessageSender(ctx context.Context, topic string, topicSeq uint64) (int64, error)
	CountUnreadMessages(ctx context.Context, userID int64, topic string, afterSeq, upToSeq uint64) (int32, error)
	UpdateDeliveryStatus(ctx context.Context, userID int64, topic string, topicSeq uint64) error
	UpdateReadStatus(ctx context.Context, userID int64, topic string, upToSeq uint64) error
	RecallMessage(ctx context.Context, topic string, topicSeq uint64, msgID int64, senderID int64, window time.Duration) error
}

// OutboxRepository contains the storage primitives used by OutboxService.
type OutboxRepository interface {
	ClaimOutbox(ctx context.Context) (*domain.OutboxEvent, error)
	MarkOutboxPublished(ctx context.Context, id string) error
	FailOutbox(ctx context.Context, id string, eventErr error, backoff time.Duration) error
	AbandonOutbox(ctx context.Context, id string) error
	PrunePublishedOutbox(ctx context.Context) error
	OutboxStats(ctx context.Context) (pending, failed int64, oldestAge time.Duration, err error)
	ListFailedOutbox(ctx context.Context, limit int) ([]domain.OutboxEvent, error)
	ReplayOutbox(ctx context.Context, id string) error
	ReplayOutboxMany(ctx context.Context, ids []string) (int, error)
}

// TopicAuthorizer is the consumer-owned authorization surface for topic
// access. Adapters (OpenFGA or the legacy topic authorizer) implement it; the
// application layer does not depend on the authz adapter package.
type TopicAuthorizer interface {
	CanAccessTopic(ctx context.Context, userID int64, topic string) error
}

// FileAuthorizer is the consumer-owned authorization surface for attachments.
type FileAuthorizer interface {
	CanReadFile(ctx context.Context, userID int64, fileID string) error
	SetFileOwner(ctx context.Context, fileID string, userID int64) error
	SetFileViewer(ctx context.Context, fileID string, userID int64, enabled bool) error
	SetFileSharedTopic(ctx context.Context, fileID, topic string, enabled bool) error
}

// GroupAuthorizer is the consumer-owned authorization surface for groups.
type GroupAuthorizer interface {
	CanAccessTopic(ctx context.Context, userID int64, topic string) error
	CanManageGroup(ctx context.Context, userID int64, groupID string) error
	SetGroupOwner(ctx context.Context, groupID string, userID int64) error
	SetGroupMember(ctx context.Context, groupID string, userID int64, enabled bool) error
	SetTopicGroup(ctx context.Context, topic, groupID string) error
}

// ConversationRepository persists per-user conversation summaries.
type ConversationRepository interface {
	UpsertConversations(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64) error
	ListConversations(ctx context.Context, userID int64, limit int32, offset int64) ([]*domain.Conversation, error)
	MarkRead(ctx context.Context, userID int64, topic string, upToSeq uint64) error
	// ReadCursor returns the persisted read watermark (0 when no row exists).
	ReadCursor(ctx context.Context, userID int64, topic string) (lastReadSeq uint64, err error)
	// AdvanceRead compares-and-swaps last_read_seq from expectedReadSeq to
	// upToSeq and decrements unread_count by marked. It returns false when the
	// cursor changed concurrently so the caller can recount and retry.
	AdvanceRead(ctx context.Context, userID int64, topic string, expectedReadSeq, upToSeq uint64, marked int32) (bool, error)
}

// ConversationUpdate is one persisted message that should be reflected in the
// per-user conversation summaries. It is queued asynchronously so the Kafka
// consume path does not wait for PostgreSQL.
type ConversationUpdate struct {
	Message      domain.Message
	RecipientIDs []int64
	IsGroup      bool
	GroupMembers []int64
	// Duplicate is true for a replayed client_msg_id. The summary cursor and
	// preview may still be repaired, but unread must not be incremented twice.
	Duplicate bool
}

// ConversationBatchUpdate is one persisted group batch for a single topic.
// Membership is resolved once by the consumer instead of once per message, and
// the queue folds the whole batch into one pending summary entry.
type ConversationBatchUpdate struct {
	Messages     []domain.Message
	RecipientIDs []int64
	IsGroup      bool
	GroupMembers []int64
	// Inserted is parallel to Messages: true only for messages actually
	// inserted by this batch. Duplicates are canonicalized in storage and still
	// repair the summary cursor/recipients, but they must not increment unread.
	// A nil slice means every message in Messages is new.
	Inserted []bool
}

// ConversationUnreadRepository is an optional extension used by the
// coalescer. It carries the number of genuinely new messages per user, so
// unread does not depend on sequence density (the sequence allocator can leave
// gaps when a worker restarts).
type ConversationUnreadRepository interface {
	UpsertConversationsWithUnread(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32) error
}

// ConversationReadThroughRepository is the batch-aware extension. A group
// batch can contain messages from several senders; each sender's own read
// cursor must advance to that sender's highest message in the batch, not just
// the latest message's sender. Implementations that do not support it fall back
// to the single-sender behavior in ConversationUnreadRepository.
type ConversationReadThroughRepository interface {
	UpsertConversationsWithReadThrough(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32, readThrough map[int64]uint64) error
}

// ConversationQueue accepts summary updates. Implementations coalesce updates
// per topic; the no-op/absent implementation falls back to a synchronous write.
type ConversationQueue interface {
	Enqueue(update ConversationUpdate)
	EnqueueBatch(update ConversationBatchUpdate)
}

// GroupRepository persists groups and membership.
type GroupRepository interface {
	CreateGroup(ctx context.Context, name string, ownerID int64, memberIDs []int64) (*domain.Group, error)
	DeleteGroup(ctx context.Context, groupID string) error
	ListMyGroups(ctx context.Context, userID int64) ([]*domain.Group, error)
	GetGroup(ctx context.Context, groupID string) (*domain.Group, error)
	AddMember(ctx context.Context, groupID string, userID int64) error
	RemoveMember(ctx context.Context, groupID string, userID int64) error
	ListMembers(ctx context.Context, groupID string) ([]domain.GroupMember, error)
	IsGroupMember(ctx context.Context, groupID string, userID int64) (bool, error)
}

// GroupMemberReader resolves group members for delivery and conversation
// fan-out. Implementations may cache.
type GroupMemberReader interface {
	GetGroupMembers(ctx context.Context, groupID string) ([]int64, error)
}

// GroupMemberCacheInvalidator drops any cached group member set after a
// membership mutation. Implementations must invalidate both local and shared
// caches.
type GroupMemberCacheInvalidator interface {
	InvalidateGroupMembers(ctx context.Context, groupID string) error
}

// GroupMembershipChecker verifies durable group membership. It is the fallback
// after an authorizer grants access, so a failed OpenFGA revoke cannot leave a
// removed member with read access indefinitely.
type GroupMembershipChecker interface {
	IsGroupMember(ctx context.Context, groupID string, userID int64) (bool, error)
}

// BotDirectory reports which users are bot accounts so push delivery and
// agent triggers do not treat bots as online humans.
type BotDirectory interface {
	Ready() bool
	IsBot(ctx context.Context, userID int64) (bool, error)
	AnyBot(ctx context.Context, userIDs []int64) (bool, error)
}

// MessageProducer forwards a new client message to Kafka.
type MessageProducer interface {
	Produce(ctx context.Context, msg *domain.Message) error
}

// AttachmentSharer grants topic-wide read access to attachments referenced by
// a message. Implementations are best-effort; failures must not block sending.
type AttachmentSharer interface {
	ShareToTopic(ctx context.Context, userID int64, msgType domain.MessageType, content []byte, topic string)
}

// ShareClaimer deduplicates repeated (file, topic) attachment shares before an
// OpenFGA write. ClaimShare returns true for the caller that owns the write;
// concurrent or repeated sends for the same pair return false. The claim is a
// short lease so a crash before the tuple write cannot suppress sharing for
// long; ConfirmShare extends it after a successful write. ReleaseShare removes
// a claim when the authorization write failed so a retry can try again.
type ShareClaimer interface {
	ClaimShare(ctx context.Context, fileID, topic string) (bool, error)
	ConfirmShare(ctx context.Context, fileID, topic string)
	ReleaseShare(ctx context.Context, fileID, topic string)
}

// Pusher delivers messages and receipts to realtime gateway sessions.
type Pusher interface {
	BatchPushToUsers(ctx context.Context, userIDs []int64, msg *domain.PushMessage) (delivered int32, failed []int64, err error)
	PushReceiptToUser(ctx context.Context, userID int64, receipt *domain.SendReceipt) (delivered int32, err error)
	BatchPushReceiptsToUsers(ctx context.Context, items []domain.ReceiptBatchItem) (delivered int32, failed []domain.ReceiptFailure, err error)
	Close() error
}

// BatchMessagePusher is an optional extension of Pusher. It carries multiple
// messages for one topic and a shared recipient set in one internal call, so a
// hot group does not pay one gRPC/routing round-trip per message. Pushers that
// cannot batch return ErrBatchPushUnsupported and the caller falls back to
// per-message BatchPushToUsers.
type BatchMessagePusher interface {
	BatchPushMessages(ctx context.Context, topic string, msgs []*domain.PushMessage, userIDs []int64) (delivered int32, failed []int64, err error)
}

// RetryQueue schedules a failed push for later delivery.
type RetryQueue interface {
	ScheduleRetry(ctx context.Context, userID int64, msg *domain.PushMessage) error
	ScheduleRetries(ctx context.Context, userIDs []int64, msg *domain.PushMessage) error
}

// FileStore persists attachments.
type FileStore interface {
	Put(ctx context.Context, file FileObject) error
	Get(ctx context.Context, fileID string) (FileObject, error)
	// GetMeta loads metadata only (no attachment body).
	GetMeta(ctx context.Context, fileID string) (FileObject, error)
}

// FileObject is one attachment document.
type FileObject struct {
	ID        string
	Name      string
	Mime      string
	Size      int64
	OwnerID   int64
	Data      []byte
	CreatedAt time.Time
}

// EventPublisher is an alias of the shared messaging contract so im/app only
// depends on a DTO/port package.
type EventPublisher = messaging.EventPublisher
