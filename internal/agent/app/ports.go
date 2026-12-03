package app

import (
	"context"
	"errors"
)

// ErrMessageNotFound marks a trigger message that no longer exists or is not
// visible to the actor. The executor treats it as a permanent configuration
// error instead of a transient storage outage.
var ErrMessageNotFound = errors.New("message not found")

// Authorizer is the consumer-owned authorization surface used by the harness
// and built-in tools. The authz adapter implements it; the application layer
// does not import the adapter package.
type Authorizer interface {
	CanAccessTopic(ctx context.Context, userID int64, topic string) error
	CanReadFile(ctx context.Context, userID int64, fileID string) error
}

// TopicFileAuthorizer is optional. Adapters that can scope a file read to the
// current conversation implement it; the tool backend and attachment loader
// then refuse files merely shared with a different conversation. Adapters
// without this method keep the legacy global CanReadFile behavior (test
// doubles only; the production OpenFGA adapter implements it).
type TopicFileAuthorizer interface {
	CanReadFileInTopic(ctx context.Context, userID int64, fileID, topic string) error
}

// CanReadFileForTopic performs the strongest available file check for one run
// topic.
func CanReadFileForTopic(ctx context.Context, a Authorizer, userID int64, fileID, topic string) error {
	if scoped, ok := a.(TopicFileAuthorizer); ok {
		return scoped.CanReadFileInTopic(ctx, userID, fileID, topic)
	}
	return a.CanReadFile(ctx, userID, fileID)
}

// DeniedClassifier is optional. Adapters that can distinguish a policy denial
// from a transient authz outage implement it so the harness can choose between
// a terminal and retryable failure.
type DeniedClassifier interface {
	IsDenied(error) bool
}

// IsDenied reports whether an authorizer error is a policy denial.
func IsDenied(a Authorizer, err error) bool {
	if classifier, ok := a.(DeniedClassifier); ok {
		return classifier.IsDenied(err)
	}
	return false
}

// Message is the read-model view of one persisted IM message. The agent layer
// never sees MongoDB documents or the msgworker storage type.
type Message struct {
	ID        int64
	SenderID  int64
	Timestamp int64
	Type      int32
	Content   []byte
	FileID    string
	FileName  string
	Mime      string
	Size      int64
}

// SearchFilter is the structured filter for a topic-scoped tool search.
type SearchFilter struct {
	SenderID int64
	Since    int64
	Until    int64
	HasFile  bool
}

// SearchHit is one authorized message search result.
type SearchHit struct {
	MsgID     int64
	Topic     string
	TopicSeq  uint64
	SenderID  int64
	Timestamp int64
	MsgType   int32
	HasFile   bool
	Snippet   string
}

// CitationRecorder persists the message refs consulted by a run. Implementations
// must deduplicate by (run_id, topic, msg_id).
type CitationRecorder interface {
	RecordRunCitations(ctx context.Context, runID uint64, hits []SearchHit) error
}

// MessageReader is the authorized IM read surface used by the agent tools.
type MessageReader interface {
	RecentMessages(ctx context.Context, userID int64, topic string, limit int) ([]Message, error)
	MessageForUser(ctx context.Context, userID int64, topic string, msgID int64) (Message, error)
	SearchMessages(ctx context.Context, userID int64, topic, query string, filter SearchFilter, limit, offset int) ([]SearchHit, bool, error)
}

// File is the read-model view of one attachment.
type File struct {
	Name string
	Mime string
	Data []byte
}

// FileReader loads attachments after the caller has checked authorization.
type FileReader interface {
	ReadFile(ctx context.Context, fileID string) (File, error)
}

// ReplySender posts agent output and approval cards into an IM topic. It is
// implemented over the internal HTTP API so the harness has no transport
// dependency. SendReply is non-blocking: it may return msgID 0 when the
// gateway accepted the message but has not assigned the durable ID yet.
type ReplySender interface {
	Send(ctx context.Context, topic, content, clientID string) error
	SendReply(ctx context.Context, topic, content, clientID string) (int64, error)
	SendCard(ctx context.Context, topic, content, clientID string) (int64, error)
}
