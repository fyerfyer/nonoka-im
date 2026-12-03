package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	mongostore "github.com/fyerfyer/nonoka-im/internal/im/storage/mongo"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// TestMongoSearchIndexesGated verifies that the Mongo-only search indexes are
// skipped when the store is not configured for the Mongo search backend, and
// created when it is. It uses a throwaway database so existing deployments and
// other tests' collections are untouched.
func TestMongoSearchIndexesGated(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode: requires mongodb")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(testMongoURI))
	if err != nil {
		t.Fatalf("failed to connect to mongodb: %v", err)
	}
	defer client.Disconnect(context.Background())
	if err := client.Ping(ctx, nil); err != nil {
		t.Fatalf("failed to ping mongodb: %v", err)
	}

	db := client.Database(fmt.Sprintf("nonoka_im_index_plan_%d", time.Now().UnixNano()))
	defer db.Drop(context.Background())

	store := mongostore.NewStore(db, testLogger)
	store.SetSearchIndexes(false)
	if err := store.EnsureIndexes(ctx); err != nil {
		t.Fatalf("EnsureIndexes with search indexes disabled: %v", err)
	}
	for _, name := range []string{"messages_topic_time", "inbox_topic_time"} {
		if indexExists(t, ctx, db, collectionForIndex(name), name) {
			t.Fatalf("index %s was created with Mongo search disabled", name)
		}
	}

	store.SetSearchIndexes(true)
	if err := store.EnsureIndexes(ctx); err != nil {
		t.Fatalf("EnsureIndexes with search indexes enabled: %v", err)
	}
	for _, name := range []string{"messages_topic_time", "inbox_topic_time"} {
		if !indexExists(t, ctx, db, collectionForIndex(name), name) {
			t.Fatalf("index %s was not created with Mongo search enabled", name)
		}
	}
}

func collectionForIndex(name string) string {
	if name == "messages_topic_time" {
		return "messages"
	}
	return "inboxes"
}

func indexExists(t *testing.T, ctx context.Context, db *mongo.Database, collection, name string) bool {
	t.Helper()
	cursor, err := db.Collection(collection).Indexes().List(ctx)
	if err != nil {
		t.Fatalf("list indexes on %s: %v", collection, err)
	}
	defer cursor.Close(ctx)
	var rows []struct {
		Name string `bson:"name"`
	}
	if err := cursor.All(ctx, &rows); err != nil {
		t.Fatalf("decode indexes on %s: %v", collection, err)
	}
	for _, row := range rows {
		if row.Name == name {
			return true
		}
	}
	return false
}
