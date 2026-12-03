package app

import (
	"context"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
)

// ConversationService provides conversation summary usecases.
type ConversationService struct {
	Repo ConversationRepository
	// Query, when set, is the shared read-state path. HTTP mark-read must use
	// the same exact unread accounting as WS receipts; the repo-only fallback
	// exists for tests and simple embedders.
	Query *QueryService
}

func (s *ConversationService) List(ctx context.Context, userID int64, limit int32, offset int64) ([]*domain.Conversation, error) {
	if userID <= 0 {
		return nil, ErrAuthRequired
	}
	return s.Repo.ListConversations(ctx, userID, limit, offset)
}

func (s *ConversationService) MarkRead(ctx context.Context, userID int64, topic string, upToSeq uint64) error {
	if userID <= 0 {
		return ErrAuthRequired
	}
	normalized, err := domain.NormalizeTopic(topic)
	if err != nil {
		return ErrInvalidTopic
	}
	if err := validateTopicBounds(normalized); err != nil {
		return err
	}
	if s.Query != nil {
		return s.Query.MarkRead(ctx, userID, normalized, upToSeq)
	}
	return s.Repo.MarkRead(ctx, userID, normalized, upToSeq)
}
