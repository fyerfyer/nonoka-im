package mongostore

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/fyerfyer/nonoka-im/internal/im/search"
)

func TestBuildSearchIndexRowsBatchesOnlyIndexableMessages(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	msgs := []*domain.Message{
		{
			ID: 101, Topic: "grp_9", SenderID: 7, Type: domain.MessageTypeText,
			Content: []byte("hello"), TopicSeq: 1, Timestamp: 100,
		},
		nil,
		{
			// Empty text and no attachment: not searchable.
			ID: 102, Topic: "grp_9", Type: domain.MessageTypeText, Content: []byte("   "),
		},
		{
			ID: 103, Topic: "grp_9", SenderID: 8, Type: domain.MessageTypeFile,
			Content: []byte(`{"name":"spec.pdf"}`), TopicSeq: 3, Timestamp: 300,
		},
		{
			// Recalled messages must not be resurrected by a delayed task.
			ID: 104, Topic: "grp_9", Type: domain.MessageTypeText,
			Content: []byte("gone"), Recalled: true,
		},
	}

	rows, err := buildSearchIndexRows(msgs, now)
	if err != nil {
		t.Fatalf("build rows: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	if rows[0].DocID != "101" || rows[1].DocID != "103" {
		t.Fatalf("doc ids = %q, %q, want 101, 103", rows[0].DocID, rows[1].DocID)
	}
	for i := range rows {
		if rows[i].Op != domain.SearchIndexUpsert {
			t.Errorf("row[%d] op = %q, want upsert", i, rows[i].Op)
		}
		if rows[i].Status != domain.SearchIndexPending {
			t.Errorf("row[%d] status = %q, want pending", i, rows[i].Status)
		}
		if !rows[i].CreatedAt.Equal(now) || !rows[i].NextAttemptAt.Equal(now) {
			t.Errorf("row[%d] timestamps = %v/%v, want %v", i, rows[i].CreatedAt, rows[i].NextAttemptAt, now)
		}
	}

	var first search.Document
	if err := json.Unmarshal(rows[0].Payload, &first); err != nil {
		t.Fatalf("unmarshal first payload: %v", err)
	}
	if first.ID != "101" || first.Topic != "grp_9" || first.Content != "hello" {
		t.Fatalf("first document = %+v", first)
	}
	var second search.Document
	if err := json.Unmarshal(rows[1].Payload, &second); err != nil {
		t.Fatalf("unmarshal second payload: %v", err)
	}
	if second.ID != "103" || !second.HasFile || second.Content != "spec.pdf" {
		t.Fatalf("second document = %+v", second)
	}
}

func TestBuildSearchIndexRowsEmptyBatch(t *testing.T) {
	rows, err := buildSearchIndexRows(nil, time.Now())
	if err != nil || len(rows) != 0 {
		t.Fatalf("rows=%v err=%v, want empty", rows, err)
	}
}
