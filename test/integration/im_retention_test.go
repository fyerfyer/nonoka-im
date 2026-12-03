package integration

import (
	"context"
	"testing"
	"time"

	mongostore "github.com/fyerfyer/nonoka-im/internal/im/storage/mongo"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestIMRetentionPurgesOldRowsAndQueuesSearchDeletes(t *testing.T) {
	db := setupMongoDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, coll := range []string{"messages", "inboxes", "mention_inboxes", "search_index_outbox"} {
		if err := db.Collection(coll).Drop(ctx); err != nil {
			t.Fatalf("drop %s: %v", coll, err)
		}
	}

	store := mongostore.NewStore(db, testLogger)
	store.SetSearchEnabled(true)
	if err := store.EnsureRetentionIndexes(ctx); err != nil {
		t.Fatalf("ensure retention indexes: %v", err)
	}

	now := time.Now().UTC()
	old := now.Add(-48 * time.Hour)
	if _, err := db.Collection("messages").InsertMany(ctx, []any{
		bson.M{"msg_id": int64(9101), "topic": "p2p_1_2", "created_at": old},
		bson.M{"msg_id": int64(9102), "topic": "p2p_1_2", "created_at": now},
	}); err != nil {
		t.Fatalf("insert messages: %v", err)
	}
	if _, err := db.Collection("inboxes").InsertMany(ctx, []any{
		bson.M{"user_id": int64(1), "msg_id": int64(9101), "created_at": old},
		bson.M{"user_id": int64(2), "msg_id": int64(9101), "created_at": old},
		bson.M{"user_id": int64(1), "msg_id": int64(9102), "created_at": now},
	}); err != nil {
		t.Fatalf("insert inboxes: %v", err)
	}
	if _, err := db.Collection("mention_inboxes").InsertOne(ctx, bson.M{
		"user_id": int64(1), "msg_id": int64(9101), "created_at": old,
	}); err != nil {
		t.Fatalf("insert mention: %v", err)
	}

	cutoff := now.Add(-24 * time.Hour)
	dry, err := store.PurgeMessagesBefore(ctx, cutoff, 100, true)
	if err != nil {
		t.Fatalf("dry-run purge: %v", err)
	}
	if dry.Messages != 1 || dry.Inboxes != 2 || dry.MentionInboxes != 1 {
		t.Fatalf("dry-run counts = %+v, want 1 message / 2 inboxes / 1 mention", dry)
	}
	if n, _ := db.Collection("messages").CountDocuments(ctx, bson.M{}); n != 2 {
		t.Fatalf("dry-run deleted messages: count=%d, want 2", n)
	}

	result, err := store.PurgeMessagesBefore(ctx, cutoff, 100, false)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if result.Messages != 1 || result.Inboxes != 2 || result.MentionInboxes != 1 || result.SearchDeletes != 1 {
		t.Fatalf("purge counts = %+v, want 1/2/1 with one search delete", result)
	}
	if n, _ := db.Collection("messages").CountDocuments(ctx, bson.M{"msg_id": int64(9101)}); n != 0 {
		t.Fatalf("old message still present")
	}
	if n, _ := db.Collection("messages").CountDocuments(ctx, bson.M{"msg_id": int64(9102)}); n != 1 {
		t.Fatalf("new message was deleted")
	}
	if n, _ := db.Collection("inboxes").CountDocuments(ctx, bson.M{"created_at": bson.M{"$lt": cutoff}}); n != 0 {
		t.Fatalf("old inbox rows still present: %d", n)
	}
	var task struct {
		Op    string `bson:"op"`
		DocID string `bson:"doc_id"`
	}
	if err := db.Collection("search_index_outbox").FindOne(ctx, bson.M{"doc_id": "9101"}).Decode(&task); err != nil {
		t.Fatalf("find search delete task: %v", err)
	}
	if task.Op != "delete" {
		t.Fatalf("search task op = %q, want delete", task.Op)
	}
}
