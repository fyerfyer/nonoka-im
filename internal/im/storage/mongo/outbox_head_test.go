package mongostore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/go-kratos/kratos/v2/log"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// newOutboxTestStore uses a throwaway database on a replica set. The test is
// skipped unless NONOKA_MONGO_TEST_URI points at one; this keeps the package
// tests runnable without infrastructure while still exercising the real
// transaction and index behavior in CI/local outbox runs.
func newOutboxTestDatabase(t *testing.T) *mongo.Database {
	t.Helper()
	uri := os.Getenv("NONOKA_MONGO_TEST_URI")
	if uri == "" {
		t.Skip("set NONOKA_MONGO_TEST_URI to run MongoDB outbox tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetConnectTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("connect mongodb: %v", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		t.Fatalf("ping mongodb: %v", err)
	}
	db := client.Database(fmt.Sprintf("nonoka_outbox_test_%d", time.Now().UnixNano()))
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		_ = db.Drop(cctx)
		_ = client.Disconnect(cctx)
	})
	return db
}

func newOutboxTestStore(t *testing.T) *Store {
	t.Helper()
	db := newOutboxTestDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store := NewStore(db, log.DefaultLogger)
	if err := store.EnsureIndexes(ctx); err != nil {
		t.Fatalf("ensure indexes: %v", err)
	}
	return store
}

func enqueueOutboxForTest(t *testing.T, store *Store, topic string, seq uint64) outboxRow {
	t.Helper()
	ctx := context.Background()
	eventID := fmt.Sprintf("evt-%s-%d", topic, seq)
	event := &domain.OutboxEvent{
		EventID: eventID, MsgID: int64(seq), Topic: topic, TopicSeq: seq, Payload: []byte(`{}`),
	}
	sess, err := store.db.Client().StartSession()
	if err != nil {
		t.Fatalf("start session: %v", err)
	}
	defer sess.EndSession(ctx)
	if _, err := sess.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
		return nil, store.enqueueOutbox(txCtx, event)
	}); err != nil {
		t.Fatalf("enqueue outbox: %v", err)
	}
	var row outboxRow
	if err := store.collection(CollectionAgentOutbox).FindOne(ctx, bson.M{"event_id": eventID}).Decode(&row); err != nil {
		t.Fatalf("find enqueued outbox: %v", err)
	}
	return row
}

func mustClaimOutbox(t *testing.T, store *Store) *domain.OutboxEvent {
	t.Helper()
	row, err := store.ClaimOutbox(context.Background())
	if err != nil {
		t.Fatalf("claim outbox: %v", err)
	}
	return row
}

func assertNoClaim(t *testing.T, store *Store) {
	t.Helper()
	if _, err := store.ClaimOutbox(context.Background()); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("claim err = %v, want ErrNotFound", err)
	}
}

func headRowsForTopic(t *testing.T, store *Store, topic string) []outboxRow {
	t.Helper()
	ctx := context.Background()
	cursor, err := store.collection(CollectionAgentOutbox).Find(ctx,
		bson.M{"topic": topic, "head": true},
		options.Find().SetSort(bson.D{{Key: "topic_seq", Value: 1}}),
	)
	if err != nil {
		t.Fatalf("find heads: %v", err)
	}
	var rows []outboxRow
	if err := cursor.All(ctx, &rows); err != nil {
		t.Fatalf("decode heads: %v", err)
	}
	_ = cursor.Close(ctx)
	return rows
}

func outboxTopicStateForTest(t *testing.T, store *Store, topic string) outboxTopicRow {
	t.Helper()
	var state outboxTopicRow
	if err := store.collection(CollectionAgentOutboxTopics).FindOne(context.Background(), bson.M{"_id": topic}).Decode(&state); err != nil {
		t.Fatalf("find topic state: %v", err)
	}
	return state
}

func TestOutboxHeadClaimOrder(t *testing.T) {
	store := newOutboxTestStore(t)
	ctx := context.Background()
	topic := "grp_head_order"

	rows := []outboxRow{
		enqueueOutboxForTest(t, store, topic, 1),
		enqueueOutboxForTest(t, store, topic, 2),
		enqueueOutboxForTest(t, store, topic, 3),
	}
	for i := range rows {
		if rows[i].Head != (i == 0) {
			t.Fatalf("row seq=%d head=%v, want %v", rows[i].TopicSeq, rows[i].Head, i == 0)
		}
	}
	if heads := headRowsForTopic(t, store, topic); len(heads) != 1 || heads[0].TopicSeq != 1 {
		t.Fatalf("heads after enqueue = %+v, want only seq 1", heads)
	}
	state := outboxTopicStateForTest(t, store, topic)
	if state.State != outboxTopicReady || state.HeadSeq != 1 || state.TailSeq != 3 {
		t.Fatalf("topic state = %+v, want ready head=1 tail=3", state)
	}

	for seq := uint64(1); seq <= 3; seq++ {
		claimed := mustClaimOutbox(t, store)
		if claimed.TopicSeq != seq {
			t.Fatalf("claimed seq = %d, want %d", claimed.TopicSeq, seq)
		}
		// A claimed but unexpired head blocks its siblings.
		assertNoClaim(t, store)
		if err := store.MarkOutboxPublished(ctx, claimed.ID); err != nil {
			t.Fatalf("mark published: %v", err)
		}
		if heads := headRowsForTopic(t, store, topic); seq < 3 {
			if len(heads) != 1 || heads[0].TopicSeq != seq+1 {
				t.Fatalf("heads after publish seq=%d = %+v, want seq %d", seq, heads, seq+1)
			}
		} else if len(heads) != 0 {
			t.Fatalf("heads after draining = %+v, want none", heads)
		}
	}
	assertNoClaim(t, store)
	if state := outboxTopicStateForTest(t, store, topic); state.State != outboxTopicIdle {
		t.Fatalf("topic state = %+v, want idle", state)
	}
}

func TestOutboxConcurrentEnqueueMaintainsSingleHead(t *testing.T) {
	store := newOutboxTestStore(t)
	ctx := context.Background()
	topic := "grp_head_concurrent"
	const writers = 12

	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for i := 1; i <= writers; i++ {
		wg.Add(1)
		go func(seq uint64) {
			defer wg.Done()
			event := &domain.OutboxEvent{
				EventID: fmt.Sprintf("evt-%s-%d", topic, seq), MsgID: int64(seq),
				Topic: topic, TopicSeq: seq, Payload: []byte(`{}`),
			}
			sess, err := store.db.Client().StartSession()
			if err != nil {
				errs <- err
				return
			}
			defer sess.EndSession(ctx)
			_, err = sess.WithTransaction(ctx, func(txCtx context.Context) (any, error) {
				return nil, store.enqueueOutbox(txCtx, event)
			})
			errs <- err
		}(uint64(i))
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent enqueue: %v", err)
		}
	}

	count, err := store.collection(CollectionAgentOutbox).CountDocuments(ctx, bson.M{"topic": topic})
	if err != nil || count != writers {
		t.Fatalf("rows = %d err=%v, want %d", count, err, writers)
	}
	if heads := headRowsForTopic(t, store, topic); len(heads) != 1 {
		t.Fatalf("heads = %+v, want exactly one", heads)
	}
	for i := 0; i < writers; i++ {
		row := mustClaimOutbox(t, store)
		if err := store.MarkOutboxPublished(ctx, row.ID); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	assertNoClaim(t, store)
}

func TestOutboxOutOfOrderEnqueueIsNotStranded(t *testing.T) {
	store := newOutboxTestStore(t)
	ctx := context.Background()
	topic := "grp_head_out_of_order"
	enqueueOutboxForTest(t, store, topic, 3)
	enqueueOutboxForTest(t, store, topic, 1)
	enqueueOutboxForTest(t, store, topic, 2)

	claimed := mustClaimOutbox(t, store)
	if claimed.TopicSeq != 3 {
		t.Fatalf("first claim = %d, want the enqueue-order head 3", claimed.TopicSeq)
	}
	if err := store.MarkOutboxPublished(ctx, claimed.ID); err != nil {
		t.Fatalf("publish 3: %v", err)
	}
	// The fallback must pick the stranded lower seq instead of idling.
	for _, want := range []uint64{1, 2} {
		row := mustClaimOutbox(t, store)
		if row.TopicSeq != want {
			t.Fatalf("claim = %d, want %d", row.TopicSeq, want)
		}
		if err := store.MarkOutboxPublished(ctx, row.ID); err != nil {
			t.Fatalf("publish %d: %v", want, err)
		}
	}
	assertNoClaim(t, store)
	if state := outboxTopicStateForTest(t, store, topic); state.State != outboxTopicIdle {
		t.Fatalf("state = %+v, want idle", state)
	}
}

func TestOutboxFailKeepsHeadAndAbandonAdvances(t *testing.T) {
	store := newOutboxTestStore(t)
	ctx := context.Background()
	topic := "grp_head_fail"
	enqueueOutboxForTest(t, store, topic, 1)
	enqueueOutboxForTest(t, store, topic, 2)

	claimed := mustClaimOutbox(t, store)
	if claimed.TopicSeq != 1 {
		t.Fatalf("claimed seq = %d, want 1", claimed.TopicSeq)
	}
	if err := store.FailOutbox(ctx, claimed.ID, errors.New("kafka unavailable"), -time.Second); err != nil {
		t.Fatalf("fail outbox: %v", err)
	}
	if heads := headRowsForTopic(t, store, topic); len(heads) != 1 || heads[0].TopicSeq != 1 {
		t.Fatalf("heads after fail = %+v, want the same seq 1 head", heads)
	}
	retried := mustClaimOutbox(t, store)
	if retried.ID != claimed.ID || retried.Attempts < 2 {
		t.Fatalf("retry = %+v, want the same head with attempts >= 2", retried)
	}
	if err := store.AbandonOutbox(ctx, retried.ID); err != nil {
		t.Fatalf("abandon outbox: %v", err)
	}
	if heads := headRowsForTopic(t, store, topic); len(heads) != 1 || heads[0].TopicSeq != 2 {
		t.Fatalf("heads after abandon = %+v, want seq 2", heads)
	}
	if next := mustClaimOutbox(t, store); next.TopicSeq != 2 {
		t.Fatalf("claim after abandon = %d, want 2", next.TopicSeq)
	}
}

func TestOutboxReplayRecomputesHead(t *testing.T) {
	store := newOutboxTestStore(t)
	ctx := context.Background()
	topic := "grp_head_replay"

	rows := []outboxRow{
		enqueueOutboxForTest(t, store, topic, 1),
		enqueueOutboxForTest(t, store, topic, 2),
		enqueueOutboxForTest(t, store, topic, 3),
	}

	first := mustClaimOutbox(t, store)
	if err := store.AbandonOutbox(ctx, first.ID); err != nil {
		t.Fatalf("abandon first: %v", err)
	}
	second := mustClaimOutbox(t, store)
	if err := store.AbandonOutbox(ctx, second.ID); err != nil {
		t.Fatalf("abandon second: %v", err)
	}
	third := mustClaimOutbox(t, store)
	if err := store.MarkOutboxPublished(ctx, third.ID); err != nil {
		t.Fatalf("publish third: %v", err)
	}
	if state := outboxTopicStateForTest(t, store, topic); state.State != outboxTopicIdle {
		t.Fatalf("state after drain = %+v, want idle", state)
	}

	if err := store.ReplayOutbox(ctx, rows[0].ID.Hex()); err != nil {
		t.Fatalf("replay first: %v", err)
	}
	if heads := headRowsForTopic(t, store, topic); len(heads) != 1 || heads[0].TopicSeq != 1 {
		t.Fatalf("heads after replay = %+v, want seq 1", heads)
	}
	if state := outboxTopicStateForTest(t, store, topic); state.State != outboxTopicReady || state.HeadSeq != 1 {
		t.Fatalf("state after replay = %+v, want ready head=1", state)
	}
	replayed := mustClaimOutbox(t, store)
	if replayed.TopicSeq != 1 {
		t.Fatalf("claim after replay = %d, want 1", replayed.TopicSeq)
	}
	if err := store.MarkOutboxPublished(ctx, replayed.ID); err != nil {
		t.Fatalf("publish replayed row: %v", err)
	}
	if heads := headRowsForTopic(t, store, topic); len(heads) != 0 {
		t.Fatalf("heads after replay drain = %+v, want none", heads)
	}
	if state := outboxTopicStateForTest(t, store, topic); state.State != outboxTopicIdle {
		t.Fatalf("state after replay drain = %+v, want idle", state)
	}
}

func TestOutboxReplayManyRecomputesHeadIdempotently(t *testing.T) {
	store := newOutboxTestStore(t)
	ctx := context.Background()
	topic := "grp_head_replay_many"

	rows := []outboxRow{
		enqueueOutboxForTest(t, store, topic, 1),
		enqueueOutboxForTest(t, store, topic, 2),
		enqueueOutboxForTest(t, store, topic, 3),
	}
	first := mustClaimOutbox(t, store)
	if err := store.AbandonOutbox(ctx, first.ID); err != nil {
		t.Fatalf("abandon first: %v", err)
	}
	second := mustClaimOutbox(t, store)
	if err := store.AbandonOutbox(ctx, second.ID); err != nil {
		t.Fatalf("abandon second: %v", err)
	}
	third := mustClaimOutbox(t, store)
	if err := store.MarkOutboxPublished(ctx, third.ID); err != nil {
		t.Fatalf("publish third: %v", err)
	}

	ids := []string{rows[0].ID.Hex(), rows[1].ID.Hex()}
	n, err := store.ReplayOutboxMany(ctx, ids)
	if err != nil || n != 2 {
		t.Fatalf("replay many = %d, err=%v, want 2", n, err)
	}
	if heads := headRowsForTopic(t, store, topic); len(heads) != 1 || heads[0].TopicSeq != 1 {
		t.Fatalf("heads after replay many = %+v, want seq 1", heads)
	}
	claimed := mustClaimOutbox(t, store)
	if claimed.TopicSeq != 1 {
		t.Fatalf("claim after replay many = %d, want 1", claimed.TopicSeq)
	}
	// The second call must not requeue anything and must leave the head alone.
	n, err = store.ReplayOutboxMany(ctx, ids)
	if err != nil || n != 0 {
		t.Fatalf("second replay many = %d, err=%v, want 0", n, err)
	}
	if heads := headRowsForTopic(t, store, topic); len(heads) != 1 || heads[0].TopicSeq != 1 {
		t.Fatalf("heads after second replay = %+v, want seq 1", heads)
	}
}

func TestRebuildOutboxHeadsBackfillsLegacyRowsIdempotently(t *testing.T) {
	store := newOutboxTestStore(t)
	ctx := context.Background()
	topic := "grp_legacy"
	now := time.Now().Add(-time.Hour)

	legacy := []any{
		outboxRow{ID: bson.NewObjectID(), EventID: "legacy-3", Topic: topic, TopicSeq: 3, Status: domain.OutboxPending, Head: true, NextAttemptAt: now, CreatedAt: now.Add(3 * time.Second)},
		outboxRow{ID: bson.NewObjectID(), EventID: "legacy-1", Topic: topic, TopicSeq: 1, Status: domain.OutboxPending, NextAttemptAt: now, CreatedAt: now.Add(1 * time.Second)},
		outboxRow{ID: bson.NewObjectID(), EventID: "legacy-2", Topic: topic, TopicSeq: 2, Status: domain.OutboxPending, NextAttemptAt: now, CreatedAt: now.Add(2 * time.Second)},
		outboxRow{ID: bson.NewObjectID(), EventID: "legacy-4", Topic: topic, TopicSeq: 4, Status: domain.OutboxPublished, Head: true, NextAttemptAt: now, CreatedAt: now.Add(4 * time.Second)},
	}
	if _, err := store.collection(CollectionAgentOutbox).InsertMany(ctx, legacy); err != nil {
		t.Fatalf("insert legacy rows: %v", err)
	}

	if err := store.RebuildOutboxHeads(ctx); err != nil {
		t.Fatalf("rebuild heads: %v", err)
	}
	heads := headRowsForTopic(t, store, topic)
	if len(heads) != 1 || heads[0].TopicSeq != 1 {
		t.Fatalf("heads after rebuild = %+v, want only seq 1", heads)
	}
	state := outboxTopicStateForTest(t, store, topic)
	if state.State != outboxTopicReady || state.HeadSeq != 1 {
		t.Fatalf("state after rebuild = %+v, want ready head=1", state)
	}
	var marker outboxHeadsRebuildMarker
	if err := store.collection(CollectionAgentOutboxTopics).FindOne(ctx, bson.M{"_id": outboxHeadsRebuildMarkerID}).Decode(&marker); err != nil {
		t.Fatalf("marker: %v", err)
	}
	if !marker.Completed {
		t.Fatalf("marker = %+v, want completed", marker)
	}

	// A second run sees the marker and must leave the corrected state alone.
	if err := store.RebuildOutboxHeads(ctx); err != nil {
		t.Fatalf("second rebuild: %v", err)
	}
	if heads := headRowsForTopic(t, store, topic); len(heads) != 1 || heads[0].TopicSeq != 1 {
		t.Fatalf("heads after second rebuild = %+v, want only seq 1", heads)
	}
}

func TestClaimOutboxBacklogUsesHeadIndex(t *testing.T) {
	store := newOutboxTestStore(t)
	ctx := context.Background()
	const topicCount = 100
	const rowsPerTopic = 100
	now := time.Now().Add(-time.Hour)

	docs := make([]any, 0, topicCount*rowsPerTopic)
	seq := 0
	for i := 0; i < topicCount; i++ {
		topic := fmt.Sprintf("grp_backlog_%03d", i)
		for j := 0; j < rowsPerTopic; j++ {
			seq++
			docs = append(docs, outboxRow{
				ID: bson.NewObjectID(), EventID: fmt.Sprintf("backlog-%d", seq),
				Topic: topic, TopicSeq: uint64(j + 1), Status: domain.OutboxPending,
				Head: j == 0, NextAttemptAt: now, CreatedAt: now.Add(time.Duration(seq) * time.Millisecond),
			})
		}
	}
	if _, err := store.collection(CollectionAgentOutbox).InsertMany(ctx, docs, options.InsertMany().SetOrdered(false)); err != nil {
		t.Fatalf("insert backlog: %v", err)
	}

	due := bson.M{"$or": []bson.M{
		{"status": domain.OutboxPending, "next_attempt_at": bson.M{"$lte": time.Now()}},
		{"status": domain.OutboxProcessing, "locked_until": bson.M{"$lt": time.Now()}},
	}}
	var explained struct {
		ExecutionStats struct {
			TotalDocsExamined int64 `bson:"totalDocsExamined"`
			TotalKeysExamined int64 `bson:"totalKeysExamined"`
		} `bson:"executionStats"`
	}
	err := store.db.RunCommand(ctx, bson.D{
		{Key: "explain", Value: bson.D{
			{Key: "find", Value: CollectionAgentOutbox},
			{Key: "filter", Value: bson.M{"head": true, "$or": due["$or"]}},
			{Key: "sort", Value: bson.D{{Key: "created_at", Value: 1}}},
			{Key: "limit", Value: 1},
		}},
		{Key: "verbosity", Value: "executionStats"},
	}).Decode(&explained)
	if err != nil {
		t.Fatalf("explain claim: %v", err)
	}
	// The point of the head queue is that claim does not touch the 10k-row
	// backlog. Allow head rows and index overhead, but not a collection scan.
	if explained.ExecutionStats.TotalDocsExamined > 500 {
		t.Fatalf("claim examined %d docs, want <= 500 (head-only index)", explained.ExecutionStats.TotalDocsExamined)
	}
	// Head maintenance is scoped by topic; it must not walk the 100 rows of the
	// topic either.
	var headExplain struct {
		ExecutionStats struct {
			TotalDocsExamined int64 `bson:"totalDocsExamined"`
		} `bson:"executionStats"`
	}
	err = store.db.RunCommand(ctx, bson.D{
		{Key: "explain", Value: bson.D{
			{Key: "find", Value: CollectionAgentOutbox},
			{Key: "filter", Value: bson.M{"topic": "grp_backlog_000", "head": true}},
			{Key: "limit", Value: 1},
		}},
		{Key: "verbosity", Value: "executionStats"},
	}).Decode(&headExplain)
	if err != nil {
		t.Fatalf("explain head by topic: %v", err)
	}
	if headExplain.ExecutionStats.TotalDocsExamined > 2 {
		t.Fatalf("head lookup examined %d docs, want <= 2 (topic/head index)", headExplain.ExecutionStats.TotalDocsExamined)
	}
	if claimed := mustClaimOutbox(t, store); claimed.TopicSeq != 1 {
		t.Fatalf("claimed seq = %d, want 1", claimed.TopicSeq)
	}
}

func TestInsertSearchTasksBatchIsIdempotent(t *testing.T) {
	store := newOutboxTestStore(t)
	ctx := context.Background()
	now := time.Now()
	msgs := []*domain.Message{
		{ID: 201, Topic: "grp_search", Type: domain.MessageTypeText, Content: []byte("a"), TopicSeq: 1},
		{ID: 202, Topic: "grp_search", Type: domain.MessageTypeText, Content: []byte("b"), TopicSeq: 2},
		{ID: 203, Topic: "grp_search", Type: domain.MessageTypeText, Content: []byte("c"), TopicSeq: 3},
	}
	rows, err := buildSearchIndexRows(msgs, now)
	if err != nil {
		t.Fatalf("build rows: %v", err)
	}
	if err := store.insertSearchTasks(ctx, rows); err != nil {
		t.Fatalf("first batch: %v", err)
	}
	if err := store.insertSearchTasks(ctx, rows); err != nil {
		t.Fatalf("duplicate batch must be ignored: %v", err)
	}
	count, err := store.collection(CollectionSearchOutbox).CountDocuments(ctx, bson.M{"status": domain.SearchIndexPending})
	if err != nil {
		t.Fatalf("count search tasks: %v", err)
	}
	if count != 3 {
		t.Fatalf("search tasks = %d, want 3", count)
	}
}

func TestEnsureIndexesDeduplicatesLegacySearchTasks(t *testing.T) {
	db := newOutboxTestDatabase(t)
	ctx := context.Background()
	coll := db.Collection(CollectionSearchOutbox)
	now := time.Now()
	if _, err := coll.InsertMany(ctx, []any{
		searchIndexRow{Op: domain.SearchIndexUpsert, DocID: "301", Status: domain.SearchIndexPending, NextAttemptAt: now, CreatedAt: now},
		searchIndexRow{Op: domain.SearchIndexUpsert, DocID: "301", Status: domain.SearchIndexPending, NextAttemptAt: now, CreatedAt: now.Add(time.Second)},
		searchIndexRow{Op: domain.SearchIndexUpsert, DocID: "302", Status: domain.SearchIndexPending, NextAttemptAt: now, CreatedAt: now},
	}); err != nil {
		t.Fatalf("insert legacy duplicates: %v", err)
	}

	store := NewStore(db, log.DefaultLogger)
	if err := store.EnsureIndexes(ctx); err != nil {
		t.Fatalf("ensure indexes with legacy duplicates: %v", err)
	}
	count, err := coll.CountDocuments(ctx, bson.M{"status": domain.SearchIndexPending})
	if err != nil {
		t.Fatalf("count pending: %v", err)
	}
	if count != 2 {
		t.Fatalf("pending after dedupe = %d, want 2", count)
	}
	rows := []searchIndexRow{
		{Op: domain.SearchIndexUpsert, DocID: "301", Status: domain.SearchIndexPending, NextAttemptAt: now, CreatedAt: now},
	}
	if err := store.insertSearchTasks(ctx, rows); err != nil {
		t.Fatalf("duplicate insert after unique index: %v", err)
	}
	count, err = coll.CountDocuments(ctx, bson.M{"status": domain.SearchIndexPending})
	if err != nil || count != 2 {
		t.Fatalf("pending after duplicate insert = %d err=%v, want 2", count, err)
	}

	cursor, err := coll.Indexes().List(ctx)
	if err != nil {
		t.Fatalf("list indexes: %v", err)
	}
	defer cursor.Close(ctx)
	found := false
	for cursor.Next(ctx) {
		var index struct {
			Name string `bson:"name"`
		}
		if err := cursor.Decode(&index); err != nil {
			t.Fatalf("decode index: %v", err)
		}
		if index.Name == searchOutboxDedupIndexName {
			found = true
		}
	}
	if err := cursor.Err(); err != nil {
		t.Fatalf("iterate indexes: %v", err)
	}
	if !found {
		t.Fatalf("index %s was not created", searchOutboxDedupIndexName)
	}
}
