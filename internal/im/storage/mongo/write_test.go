package mongostore

import (
	"errors"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
)

func TestSameMentionSetIgnoresOrderAndDuplicates(t *testing.T) {
	if !sameMentionSet([]int64{3, 1, 1, 2}, []int64{1, 2, 3}) {
		t.Fatal("equivalent mention sets reported as different")
	}
	if sameMentionSet([]int64{1, 2}, []int64{1, 3}) {
		t.Fatal("different mention sets reported as equal")
	}
	if sameMentionSet([]int64{1}, nil) {
		t.Fatal("nil mention set should not equal a non-empty set")
	}
}

func TestNormalizeFromStoredRejectsPayloadConflict(t *testing.T) {
	canonical := &storedMessageRow{
		MsgID: 11, Topic: "grp_1", SenderID: 7, MsgType: int32(domain.MessageTypeText),
		Content: []byte("original"), TopicSeq: 5, ClientMsgID: "c1",
		MentionedUserIDs: []int64{2, 3}, MentionsTracked: true, Timestamp: 123,
	}
	msg := &domain.Message{
		Topic: "grp_1", SenderID: 7, Type: domain.MessageTypeText,
		Content: []byte("different"), TopicSeq: 105, ClientMsgID: "c1",
		MentionedUserIDs: []int64{2, 3},
	}
	err := normalizeFromStored(msg, canonical)
	if !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("normalize error = %v, want ErrIdempotencyConflict", err)
	}

	msg.Content = []byte("original")
	msg.MentionedUserIDs = []int64{2, 4}
	if err := normalizeFromStored(msg, canonical); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("mention conflict error = %v, want ErrIdempotencyConflict", err)
	}

	msg.MentionedUserIDs = []int64{3, 2, 2}
	if err := normalizeFromStored(msg, canonical); err != nil {
		t.Fatalf("normalize canonical payload: %v", err)
	}
	if msg.ID != 11 || msg.TopicSeq != 5 || msg.Timestamp != 123 {
		t.Fatalf("normalized message = %+v, want canonical id/seq/timestamp", msg)
	}
}

func TestNormalizeFromStoredSkipsMentionsForLegacyRows(t *testing.T) {
	// Rows written before mentions were persisted have no trustworthy mention
	// payload; a replay with mentions must still be idempotent.
	canonical := &storedMessageRow{
		MsgID: 1, Topic: "grp_1", SenderID: 7, MsgType: int32(domain.MessageTypeText),
		Content: []byte("x"), TopicSeq: 1, ClientMsgID: "c1",
	}
	msg := &domain.Message{
		Topic: "grp_1", SenderID: 7, Type: domain.MessageTypeText,
		Content: []byte("x"), ClientMsgID: "c1", MentionedUserIDs: []int64{9},
	}
	if err := normalizeFromStored(msg, canonical); err != nil {
		t.Fatalf("legacy row should not conflict on mentions: %v", err)
	}
}

func TestNormalizeFromStoredRejectsDifferentSender(t *testing.T) {
	canonical := &storedMessageRow{
		MsgID: 1, Topic: "grp_1", SenderID: 7, MsgType: int32(domain.MessageTypeText),
		Content: []byte("x"), TopicSeq: 1, ClientMsgID: "c1",
	}
	msg := &domain.Message{
		Topic: "grp_1", SenderID: 8, Type: domain.MessageTypeText,
		Content: []byte("x"), ClientMsgID: "c1",
	}
	if err := normalizeFromStored(msg, canonical); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("sender mismatch error = %v, want ErrIdempotencyConflict", err)
	}
}
