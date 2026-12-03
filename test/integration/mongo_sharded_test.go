package integration

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	mongostore "github.com/fyerfyer/nonoka-im/internal/im/storage/mongo"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// TestMongoShardedIndexes is opt-in and validates that the shard-key-aware
// unique indexes can be created and used through mongos. Start the dev sharded
// template first, then:
//
//	NONOKA_SHARDED_MONGO_URI='mongodb://127.0.0.1:27019/?directConnection=true' \
//	go test ./test/integration -run TestMongoShardedIndexes -v
func TestMongoShardedIndexes(t *testing.T) {
	uri := os.Getenv("NONOKA_SHARDED_MONGO_URI")
	if uri == "" {
		t.Skip("set NONOKA_SHARDED_MONGO_URI to run the sharded MongoDB check")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer client.Disconnect(context.Background())
	if err := client.Ping(ctx, nil); err != nil {
		t.Fatalf("ping: %v", err)
	}
	store := mongostore.NewStore(client.Database("nonoka_im"), testLogger)
	if err := store.EnsureIndexes(ctx); err != nil {
		t.Fatalf("ensure indexes on sharded collections: %v", err)
	}
	msg := &domain.Message{
		ID: 9101, Topic: "grp_sharded_index", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("sharded"), TopicSeq: 1, ClientMsgID: "sharded-client-1",
		Timestamp: time.Now().Unix(),
	}
	if dup, err := store.SaveGroup(ctx, msg, nil); err != nil || dup {
		t.Fatalf("save group through mongos: dup=%v err=%v", dup, err)
	}
	p2p := &domain.Message{
		ID: 9102, Topic: "p2p_9201_9202", SenderID: 9201, Type: domain.MessageTypeText,
		Content: []byte("p2p sharded"), TopicSeq: 1, ClientMsgID: "sharded-p2p-1",
		Timestamp: time.Now().Unix(),
	}
	if _, _, err := store.SaveP2P(ctx, p2p, nil); err != nil {
		t.Fatalf("save p2p through mongos: %v", err)
	}
}
