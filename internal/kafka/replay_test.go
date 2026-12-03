package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v2/log"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/segmentio/kafka-go"

	"github.com/fyerfyer/nonoka-im/internal/metrics"
)

func TestDecideDLQMessage(t *testing.T) {
	transient := []kafka.Header{
		{Key: DLQClassHeader, Value: []byte(DLQClassTransient)},
		{Key: DLQSourceTopicHeader, Value: []byte("im-messages")},
		{Key: DLQSourcePartitionHeader, Value: []byte("2")},
		{Key: DLQSourceOffsetHeader, Value: []byte("99")},
	}
	withReplayCount := func(count string) []kafka.Header {
		out := cloneHeaders(transient)
		return append(out, kafka.Header{Key: DLQReplayCountHeader, Value: []byte(count)})
	}

	tests := []struct {
		name      string
		headers   []kafka.Header
		max       int
		want      dlqAction
		wantCount int
	}{
		{name: "transient replay", headers: transient, max: 3, want: dlqReplay},
		{name: "transient under limit", headers: withReplayCount("2"), max: 3, want: dlqReplay, wantCount: 2},
		{name: "transient at limit parks", headers: withReplayCount("3"), max: 3, want: dlqPark, wantCount: 3},
		{name: "transient above limit parks", headers: withReplayCount("9"), max: 3, want: dlqPark, wantCount: 9},
		{name: "unlimited never parks", headers: withReplayCount("100"), max: -1, want: dlqReplay, wantCount: 100},
		{name: "poison skips", headers: []kafka.Header{{Key: DLQClassHeader, Value: []byte(DLQClassPoison)}}, max: 3, want: dlqSkip},
		{name: "unclassified skips", headers: nil, max: 3, want: dlqSkip},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := decideDLQMessage(tt.headers, tt.max)
			if got.action != tt.want {
				t.Fatalf("action = %s, want %s", got.action, tt.want)
			}
			if got.replayCount != tt.wantCount {
				t.Fatalf("replayCount = %d, want %d", got.replayCount, tt.wantCount)
			}
		})
	}

	d := decideDLQMessage(transient, 3)
	if d.sourceTopic != "im-messages" || d.sourcePartition != 2 || d.sourceOffset != 99 {
		t.Fatalf("source metadata = %s/%d/%d, want im-messages/2/99", d.sourceTopic, d.sourcePartition, d.sourceOffset)
	}
}

func TestBuildReplayMessageResetsBudgetAndPreservesPayload(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	msg := kafka.Message{
		Key:   []byte("p2p_1_2"),
		Value: []byte("hello"),
		Headers: []kafka.Header{
			{Key: RetryCountHeader, Value: []byte("4")},
			{Key: DLQClassHeader, Value: []byte(DLQClassTransient)},
			{Key: DLQReplayCountHeader, Value: []byte("1")},
			{Key: "custom", Value: []byte("kept")},
		},
	}
	replayed := buildReplayMessage(msg, "im-messages", 2, now)

	if string(replayed.Key) != "p2p_1_2" || string(replayed.Value) != "hello" {
		t.Fatalf("key/value changed: %q/%q", replayed.Key, replayed.Value)
	}
	headers := headersToMap(replayed.Headers)
	if headers[RetryCountHeader] != "0" {
		t.Fatalf("retry count = %q, want 0", headers[RetryCountHeader])
	}
	if headers[DLQReplayCountHeader] != "2" {
		t.Fatalf("replay count = %q, want 2", headers[DLQReplayCountHeader])
	}
	if headers[DLQReplayTimeHeader] != now.Format(time.RFC3339) {
		t.Fatalf("replay time = %q", headers[DLQReplayTimeHeader])
	}
	if headers[DLQSourceTopicHeader] != "im-messages" {
		t.Fatalf("source topic = %q", headers[DLQSourceTopicHeader])
	}
	if headers["custom"] != "kept" {
		t.Fatalf("custom header lost: %+v", headers)
	}
	// Upsert must not leave a conflicting duplicate.
	count := 0
	for _, h := range replayed.Headers {
		if h.Key == DLQReplayCountHeader {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("replay count headers = %d, want 1", count)
	}
}

type fakeReplayReader struct {
	msgs    chan kafka.Message
	fetched chan struct{}
	once    sync.Once
	mu      sync.Mutex
	commits []kafka.Message
	closed  bool
}

func newFakeReplayReader() *fakeReplayReader {
	return &fakeReplayReader{msgs: make(chan kafka.Message, 32), fetched: make(chan struct{})}
}

func (r *fakeReplayReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	r.once.Do(func() { close(r.fetched) })
	select {
	case msg, ok := <-r.msgs:
		if !ok {
			<-ctx.Done()
			return kafka.Message{}, ctx.Err()
		}
		return msg, nil
	case <-ctx.Done():
		return kafka.Message{}, ctx.Err()
	}
}

func (r *fakeReplayReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commits = append(r.commits, msgs...)
	return nil
}

func (r *fakeReplayReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	return nil
}

func (r *fakeReplayReader) committed() []kafka.Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]kafka.Message, len(r.commits))
	copy(out, r.commits)
	return out
}

type fakeReplayWriter struct {
	mu     sync.Mutex
	msgs   []kafka.Message
	err    error
	closed bool
}

func (w *fakeReplayWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	w.msgs = append(w.msgs, msgs...)
	return nil
}

func (w *fakeReplayWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	return nil
}

func (w *fakeReplayWriter) messages() []kafka.Message {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]kafka.Message, len(w.msgs))
	copy(out, w.msgs)
	return out
}

func TestDLQReplayerReplaysTransientSkipsPoisonAndParksAtLimit(t *testing.T) {
	reader := newFakeReplayReader()
	sourceWriter := &fakeReplayWriter{}
	parkWriter := &fakeReplayWriter{}
	m := metrics.NewMetrics()

	replayer := newDLQReplayerWithClients(DLQReplayerConfig{
		SourceTopic: "im-messages",
		DLQTopic:    "im-messages-dlq",
		ParkTopic:   "im-messages-dlq-parked",
		MaxReplays:  2,
		Interval:    time.Millisecond,
		Metrics:     m,
	}, reader, sourceWriter, parkWriter, log.DefaultLogger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- replayer.Start(ctx) }()
	<-reader.fetched

	reader.msgs <- kafka.Message{
		Topic: "im-messages-dlq", Partition: 0, Offset: 10,
		Key: []byte("grp_1"), Value: []byte("transient"),
		Headers: []kafka.Header{
			{Key: DLQClassHeader, Value: []byte(DLQClassTransient)},
			{Key: DLQSourceTopicHeader, Value: []byte("im-messages")},
		},
	}
	reader.msgs <- kafka.Message{
		Topic: "im-messages-dlq", Partition: 0, Offset: 11,
		Key: []byte("grp_1"), Value: []byte("poison"),
		Headers: []kafka.Header{{Key: DLQClassHeader, Value: []byte(DLQClassPoison)}},
	}
	reader.msgs <- kafka.Message{
		Topic: "im-messages-dlq", Partition: 0, Offset: 12,
		Key: []byte("grp_1"), Value: []byte("exhausted"),
		Headers: []kafka.Header{
			{Key: DLQClassHeader, Value: []byte(DLQClassTransient)},
			{Key: DLQReplayCountHeader, Value: []byte("2")},
		},
	}

	deadline := time.Now().Add(5 * time.Second)
	for len(reader.committed()) < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := len(reader.committed()); got != 3 {
		t.Fatalf("committed = %d, want 3", got)
	}

	if err := replayer.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := replayer.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Start returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after Stop")
	}

	sourceMsgs := sourceWriter.messages()
	if len(sourceMsgs) != 1 {
		t.Fatalf("source replays = %d, want 1", len(sourceMsgs))
	}
	if string(sourceMsgs[0].Value) != "transient" {
		t.Fatalf("replayed value = %q", sourceMsgs[0].Value)
	}
	replayedHeaders := headersToMap(sourceMsgs[0].Headers)
	if replayedHeaders[RetryCountHeader] != "0" || replayedHeaders[DLQReplayCountHeader] != "1" {
		t.Fatalf("unexpected replay headers: %+v", replayedHeaders)
	}

	parkedMsgs := parkWriter.messages()
	if len(parkedMsgs) != 1 {
		t.Fatalf("parked messages = %d, want 1", len(parkedMsgs))
	}
	parkedHeaders := headersToMap(parkedMsgs[0].Headers)
	if parkedHeaders[DLQParkReasonHeader] != "max replays exceeded" || parkedHeaders[DLQParkTimeHeader] == "" {
		t.Fatalf("unexpected park headers: %+v", parkedHeaders)
	}

	if got := testutil.ToFloat64(m.KafkaDLQReplays); got != 1 {
		t.Fatalf("replay metric = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.KafkaDLQParked); got != 1 {
		t.Fatalf("parked metric = %v, want 1", got)
	}
}

func TestDLQReplayerParkWriteFailureDoesNotCommit(t *testing.T) {
	reader := newFakeReplayReader()
	sourceWriter := &fakeReplayWriter{}
	parkWriter := &fakeReplayWriter{err: errors.New("park broker down")}
	replayer := newDLQReplayerWithClients(DLQReplayerConfig{
		SourceTopic: "im-messages",
		DLQTopic:    "im-messages-dlq",
		ParkTopic:   "im-messages-dlq-parked",
		MaxReplays:  1,
	}, reader, sourceWriter, parkWriter, log.DefaultLogger)

	msg := kafka.Message{
		Topic: "im-messages-dlq", Offset: 1, Key: []byte("k"), Value: []byte("v"),
		Headers: []kafka.Header{
			{Key: DLQClassHeader, Value: []byte(DLQClassTransient)},
			{Key: DLQReplayCountHeader, Value: []byte("1")},
		},
	}
	action, err := replayer.processMessage(context.Background(), msg)
	if err == nil {
		t.Fatal("processMessage = nil, want park write error")
	}
	if action != dlqPark {
		t.Fatalf("action = %s, want park", action)
	}
	if got := len(reader.committed()); got != 0 {
		t.Fatalf("committed = %d, want 0 when park write fails", got)
	}
}

func TestDLQReplayerStopInterruptsBlockedFetch(t *testing.T) {
	reader := newFakeReplayReader()
	replayer := newDLQReplayerWithClients(DLQReplayerConfig{
		SourceTopic: "im-messages",
		DLQTopic:    "im-messages-dlq",
		ParkTopic:   "im-messages-dlq-parked",
	}, reader, &fakeReplayWriter{}, &fakeReplayWriter{}, log.DefaultLogger)

	errCh := make(chan error, 1)
	go func() { errCh <- replayer.Start(context.Background()) }()
	<-reader.fetched

	stopped := make(chan error, 1)
	go func() { stopped <- replayer.Stop() }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not interrupt a blocked fetch")
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Start returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after Stop")
	}
}
