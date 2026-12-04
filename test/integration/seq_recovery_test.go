package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/seq"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestSeq_NodeLeaseIsExclusive verifies two msgworker replicas cannot acquire
// the same Snowflake node id.
func TestSeq_NodeLeaseIsExclusive(t *testing.T) {
	redisClient := setupTestRedis(t)
	ctx := context.Background()
	leaseA, err := seq.AcquireNodeID(ctx, redisClient, "test-holder-a", testLogger)
	if err != nil {
		t.Fatalf("lease A: %v", err)
	}
	defer leaseA.Release(ctx)
	leaseB, err := seq.AcquireNodeID(ctx, redisClient, "test-holder-b", testLogger)
	if err != nil {
		t.Fatalf("lease B: %v", err)
	}
	defer leaseB.Release(ctx)
	if leaseA.ID == leaseB.ID {
		t.Fatalf("two holders received the same node id %d", leaseA.ID)
	}
}

func TestSeq_NodeLeaseLossIsReported(t *testing.T) {
	redisClient := setupTestRedis(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lease, err := seq.AcquireNodeID(ctx, redisClient, "test-holder-lost", testLogger)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	defer lease.Release(context.Background())
	key := fmt.Sprintf("im:msgid:node:%d", lease.ID)
	if err := redisClient.Set(ctx, key, "another-process", time.Minute).Err(); err != nil {
		t.Fatalf("steal lease: %v", err)
	}
	go lease.KeepAlive(ctx, 10*time.Millisecond)
	select {
	case <-lease.Lost():
	case <-time.After(2 * time.Second):
		t.Fatal("lease loss was not reported; worker would keep generating colliding ids")
	}
}

func TestSeq_MongoAllocatorRangesAreUnique(t *testing.T) {
	worker, _, cleanup := setupMsgWorker(t)
	defer cleanup()
	ctx := context.Background()
	storage := worker.Storage()
	topic := "p2p_1_2-seqallocator"
	first, last, err := storage.AllocateRange(ctx, topic, 2, 5)
	if err != nil {
		t.Fatal(err)
	}
	if first != 6 || last != 7 {
		t.Fatalf("first range = [%d,%d], want [6,7]", first, last)
	}
	first, last, err = storage.AllocateRange(ctx, topic, 2, 5)
	if err != nil {
		t.Fatal(err)
	}
	if first != 8 || last != 9 {
		t.Fatalf("second range = [%d,%d], want [8,9]", first, last)
	}
}

// TestSeq_BackfillRepairsLegacyTopicSeqBackup simulates an upgrade from the old
// coarse topic_seqs backup: persisted rows reach seq 57 while the backup says 1.
// The allocator must start above the real maximum, not collide with seq 2.
func TestSeq_BackfillRepairsLegacyTopicSeqBackup(t *testing.T) {
	worker, db, cleanup := setupMsgWorker(t)
	defer cleanup()
	ctx := context.Background()
	topic := fmt.Sprintf("p2p_1_2-seqbackfill-%d", time.Now().UnixNano())

	seed := func(collection string, seqs ...uint64) {
		t.Helper()
		docs := make([]interface{}, 0, len(seqs))
		for _, topicSeq := range seqs {
			docs = append(docs, bson.M{"topic": topic, "topic_seq": topicSeq})
		}
		if _, err := db.Collection(collection).InsertMany(ctx, docs); err != nil {
			t.Fatalf("seed %s: %v", collection, err)
		}
	}
	seed("inboxes", 50)
	seed("messages", 55)
	seed("mention_inboxes", 57)
	if _, err := db.Collection("topic_seqs").InsertOne(ctx, bson.M{"topic": topic, "max_seq": 1}); err != nil {
		t.Fatalf("seed topic_seqs: %v", err)
	}

	storage := worker.Storage()
	if err := storage.BackfillTopicSeqFloors(ctx); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	first, last, err := storage.AllocateRange(ctx, topic, 2, 0)
	if err != nil {
		t.Fatalf("allocate after backfill: %v", err)
	}
	if first != 58 || last != 59 {
		t.Fatalf("range after backfill = [%d,%d], want [58,59]", first, last)
	}
}

// TestSeq_RecoversFromDurableFloorAfterRedisLoss simulates an evicted Redis
// sequence key. The first allocation after the loss must start above MongoDB's
// durable high-water mark instead of restarting at 1.
func TestSeq_RecoversFromDurableFloorAfterRedisLoss(t *testing.T) {
	redisClient := setupTestRedis(t)
	ctx := context.Background()
	topic := fmt.Sprintf("p2p_1_2-seqrecovery-%d", time.Now().UnixNano())
	key := "im:seq:" + topic
	_ = redisClient.Del(ctx, key).Err()
	defer redisClient.Del(ctx, key)

	first := seq.New(redisClient, testLogger)
	first.SetFloor(func(context.Context, string) (uint64, error) { return 5, nil })
	value, err := first.NextSeq(ctx, topic)
	if err != nil {
		t.Fatalf("first NextSeq: %v", err)
	}
	if value != 6 {
		t.Fatalf("first seq = %d, want 6 (durable floor 5 + 1)", value)
	}

	// Losing the Redis key is the failure this floor is designed to survive.
	if err := redisClient.Del(ctx, key).Err(); err != nil {
		t.Fatal(err)
	}
	second := seq.New(redisClient, testLogger)
	second.SetFloor(func(context.Context, string) (uint64, error) { return 20, nil })
	value, err = second.NextSeq(ctx, topic)
	if err != nil {
		t.Fatalf("NextSeq after recovery: %v", err)
	}
	if value != 21 {
		t.Fatalf("recovered seq = %d, want 21 (durable floor 20 + 1)", value)
	}
}
