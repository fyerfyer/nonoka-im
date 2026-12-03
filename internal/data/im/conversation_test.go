package imdata

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/im/domain"

	"github.com/go-kratos/kratos/v2/log"
	gormpostgres "gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// conversationUnreadRepo is the optional write path the coalescer uses.
type conversationUnreadRepo interface {
	UpsertConversationsWithUnread(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32) error
}

// recordingDriver is a minimal database/sql driver that records Exec calls.
// It lets the repository test assert the shape of the generated statement
// without a PostgreSQL container; pgx encoding is exercised by the integration
// tests.
type recordingDriver struct {
	mu    sync.Mutex
	execs []recordedExec
}

type recordedExec struct {
	query string
	args  []driver.NamedValue
}

func (d *recordingDriver) Open(string) (driver.Conn, error) { return &recordingConn{driver: d}, nil }

func (d *recordingDriver) snapshot() []recordedExec {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]recordedExec, len(d.execs))
	for i, exec := range d.execs {
		out[i] = recordedExec{query: exec.query, args: append([]driver.NamedValue(nil), exec.args...)}
	}
	return out
}

type recordingConn struct{ driver *recordingDriver }

func (c *recordingConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare is not supported by the recording driver")
}

func (c *recordingConn) Close() error { return nil }

func (c *recordingConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions are not supported by the recording driver")
}

func (c *recordingConn) CheckNamedValue(*driver.NamedValue) error {
	// Arrays are intentionally kept as Go slices so the test can inspect the
	// exact bind values a real pgx connection would receive.
	return nil
}

func (c *recordingConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.driver.mu.Lock()
	defer c.driver.mu.Unlock()
	c.driver.execs = append(c.driver.execs, recordedExec{
		query: query,
		args:  append([]driver.NamedValue(nil), args...),
	})
	return driver.RowsAffected(0), nil
}

type recordingConnector struct{ driver *recordingDriver }

func (c recordingConnector) Connect(context.Context) (driver.Conn, error) {
	return &recordingConn{driver: c.driver}, nil
}

func (c recordingConnector) Driver() driver.Driver { return c.driver }

func newConversationRecordingRepo(t *testing.T) (ConversationRepo, *recordingDriver) {
	t.Helper()
	drv := &recordingDriver{}
	sqlDB := sql.OpenDB(recordingConnector{driver: drv})
	t.Cleanup(func() { _ = sqlDB.Close() })

	db, err := gorm.Open(gormpostgres.New(gormpostgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger:               logger.Default.LogMode(logger.Silent),
		DisableAutomaticPing: true,
	})
	if err != nil {
		t.Fatalf("open gorm: %v", err)
	}
	return NewConversationRepo(db, log.DefaultLogger), drv
}

func TestUpsertConversationsFlushesThousandRecipientsInOneStatement(t *testing.T) {
	repo, drv := newConversationRecordingRepo(t)
	unreadRepo, ok := repo.(conversationUnreadRepo)
	if !ok {
		t.Fatal("conversation repo does not expose the unread-delta path")
	}

	const recipients = 1000
	users := make([]int64, recipients)
	unread := make(map[int64]int32, recipients)
	for i := range users {
		users[i] = int64(i + 1)
		unread[users[i]] = 1
	}
	msg := &domain.Message{
		ID: 42, Topic: "grp_1000", SenderID: 1, Type: domain.MessageTypeText,
		Content: []byte("hello"), Timestamp: 1700000000,
	}
	if err := unreadRepo.UpsertConversationsWithUnread(context.Background(), users, msg, 77, unread); err != nil {
		t.Fatalf("upsert: %v", err)
	}

	execs := drv.snapshot()
	if len(execs) != 1 {
		t.Fatalf("exec calls=%d want exactly one statement for 1000 recipients", len(execs))
	}
	got := execs[0]
	if len(got.args) != 9 {
		t.Fatalf("bind params=%d want 9", len(got.args))
	}
	if !strings.Contains(got.query, "unnest($6::bigint[], $7::int[], $8::bigint[], $9::bigint[])") {
		t.Fatalf("query does not use one unnest array per column:\n%s", got.query)
	}
	if !strings.Contains(got.query, "GREATEST(conversations.last_read_seq, EXCLUDED.last_read_seq)") {
		t.Fatal("last_read_seq must never regress")
	}
	if !strings.Contains(got.query, "EXCLUDED.last_seq > conversations.last_seq") ||
		!strings.Contains(got.query, "EXCLUDED.last_seq > conversations.last_read_seq") {
		t.Fatal("unread guard must compare both the stored tail and the stored read cursor")
	}
	if !strings.Contains(got.query, "LEAST(") ||
		!strings.Contains(got.query, "GREATEST(0, EXCLUDED.last_seq - conversations.last_read_seq)") {
		t.Fatal("unread delta must be clamped to the messages above the stored read cursor")
	}

	gotUsers, ok := got.args[5].Value.([]int64)
	if !ok || len(gotUsers) != recipients {
		t.Fatalf("users arg=%T len=%d want []int64 len=%d", got.args[5].Value, len(gotUsers), recipients)
	}
	gotDeltas, ok := got.args[6].Value.([]int32)
	if !ok || len(gotDeltas) != recipients {
		t.Fatalf("deltas arg=%T len=%d want []int32 len=%d", got.args[6].Value, len(gotDeltas), recipients)
	}
	gotPeers, ok := got.args[7].Value.([]int64)
	if !ok || len(gotPeers) != recipients {
		t.Fatalf("peer ids arg=%T len=%d want []int64 len=%d", got.args[7].Value, len(gotPeers), recipients)
	}
	gotReads, ok := got.args[8].Value.([]int64)
	if !ok || len(gotReads) != recipients {
		t.Fatalf("last_read_seq arg=%T len=%d want []int64 len=%d", got.args[8].Value, len(gotReads), recipients)
	}
	if gotDeltas[0] != 0 || gotReads[0] != 77 {
		t.Fatalf("sender delta/read=%d/%d want 0/77", gotDeltas[0], gotReads[0])
	}
	if gotDeltas[1] != 1 || gotReads[1] != 0 {
		t.Fatalf("recipient delta/read=%d/%d want 1/0", gotDeltas[1], gotReads[1])
	}
}

type conversationReadThroughRepo interface {
	UpsertConversationsWithReadThrough(ctx context.Context, userIDs []int64, msg *domain.Message, topicSeq uint64, unread map[int64]int32, readThrough map[int64]uint64) error
}

func TestUpsertConversationsReadThroughMultipleSenders(t *testing.T) {
	repo, drv := newConversationRecordingRepo(t)
	readRepo, ok := repo.(conversationReadThroughRepo)
	if !ok {
		t.Fatal("conversation repo does not expose the read-through path")
	}
	// Latest message is from sender 2 at seq 10. Sender 1 sent seq 9 earlier in
	// the same batch and must still advance its own cursor. Sender 2 received
	// sender 1's message, so its cursor must not jump past that unread message.
	msg := &domain.Message{
		ID: 10, Topic: "grp_1_2_3", SenderID: 2, Type: domain.MessageTypeText,
		Content: []byte("batch"), Timestamp: 100,
	}
	err := readRepo.UpsertConversationsWithReadThrough(
		context.Background(), []int64{1, 2, 3}, msg, 10,
		map[int64]int32{2: 1}, map[int64]uint64{1: 9, 2: 10},
	)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	execs := drv.snapshot()
	if len(execs) != 1 {
		t.Fatalf("exec calls=%d want 1", len(execs))
	}
	reads, _ := execs[0].args[8].Value.([]int64)
	deltas, _ := execs[0].args[6].Value.([]int32)
	// Rows are sorted by user id: [1, 2, 3].
	if len(reads) != 3 || reads[0] != 9 || reads[1] != 0 || reads[2] != 0 {
		t.Fatalf("last_read_seq array=%v want [9 0 0]", reads)
	}
	if len(deltas) != 3 || deltas[0] != 0 || deltas[1] != 1 || deltas[2] != 0 {
		t.Fatalf("delta array=%v want [0 1 0]", deltas)
	}
}

func TestUpsertConversationsP2PPeerIDsAndSenderCursor(t *testing.T) {
	repo, drv := newConversationRecordingRepo(t)
	msg := &domain.Message{
		ID: 1, Topic: "p2p_5_6", SenderID: 5, Type: domain.MessageTypeText,
		Content: []byte("hi"), Timestamp: 10,
	}
	if err := repo.UpsertConversations(context.Background(), []int64{6, 5, 5}, msg, 12); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	execs := drv.snapshot()
	if len(execs) != 1 {
		t.Fatalf("exec calls=%d want 1", len(execs))
	}
	got := execs[0]
	if len(got.args) != 9 {
		t.Fatalf("bind params=%d want 9", len(got.args))
	}
	// Rows are sorted by user id: [5 (sender), 6 (peer)].
	reads, _ := got.args[8].Value.([]int64)
	if len(reads) != 2 || reads[0] != 12 || reads[1] != 0 {
		t.Fatalf("last_read_seq array=%v want [12 0]", reads)
	}
	peers, _ := got.args[7].Value.([]int64)
	if len(peers) != 2 || peers[0] != 6 || peers[1] != 5 {
		t.Fatalf("peer id array=%v want [6 5]", peers)
	}
	deltas, _ := got.args[6].Value.([]int32)
	if len(deltas) != 2 || deltas[0] != 0 || deltas[1] != 1 {
		t.Fatalf("delta array=%v want [0 1]", deltas)
	}
}
