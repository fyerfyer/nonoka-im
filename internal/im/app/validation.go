package app

import (
	"fmt"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
)

const (
	// MaxClientMsgIDLength bounds the client idempotency key. Existing SDKs
	// generate UUIDs (36 bytes), so 128 leaves room for prefixed ids without
	// letting an unbounded string reach Kafka headers, Mongo indexes or logs.
	MaxClientMsgIDLength = 128
	// MaxTopicLength matches the conversations.topic/groups.topic columns.
	// P2P and system topics are naturally shorter.
	MaxTopicLength = 64
	// maxGroupIDLength keeps "grp_"+id within MaxTopicLength.
	maxGroupIDLength = MaxTopicLength - len("grp_")
)

// validateClientMsgID rejects values that cannot safely become a Kafka header
// or a Mongo idempotency key. Control characters are never useful in an id and
// can corrupt line-oriented logs/headers.
func validateClientMsgID(clientMsgID string) error {
	if len(clientMsgID) > MaxClientMsgIDLength {
		return fmt.Errorf("%w: client_msg_id exceeds %d bytes", ErrInvalidMessageContent, MaxClientMsgIDLength)
	}
	for i := 0; i < len(clientMsgID); i++ {
		if clientMsgID[i] < 0x20 || clientMsgID[i] == 0x7f {
			return fmt.Errorf("%w: client_msg_id contains control characters", ErrInvalidMessageContent)
		}
	}
	return nil
}

// validateTopicBounds rejects oversized or malformed storage keys after topic
// normalization. Group ids are also used directly in Redis cache keys and
// OpenFGA object ids, so only the characters produced by the ULID generator
// (plus '-'/'_' for operational ids) are accepted.
func validateTopicBounds(normalized string) error {
	if len(normalized) > MaxTopicLength {
		return ErrInvalidTopic
	}
	if domain.ParseTopicType(normalized) != domain.TopicTypeGroup {
		return nil
	}
	groupID, err := domain.ExtractGroupID(normalized)
	if err != nil || !validGroupID(groupID) {
		return ErrInvalidTopic
	}
	return nil
}

func validGroupID(groupID string) bool {
	if groupID == "" || len(groupID) > maxGroupIDLength {
		return false
	}
	for i := 0; i < len(groupID); i++ {
		c := groupID[i]
		switch {
		case c >= 'a' && c <= 'z':
		case c >= 'A' && c <= 'Z':
		case c >= '0' && c <= '9':
		case c == '-' || c == '_':
		default:
			return false
		}
	}
	return true
}
