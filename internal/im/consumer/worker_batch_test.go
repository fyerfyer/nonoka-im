package consumer

import (
	"context"
	"errors"
	"io"
	"testing"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/im/app"
	"github.com/fyerfyer/nonoka-im/internal/im/domain"
	"github.com/go-kratos/kratos/v2/log"
	segkafka "github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"
)

type partialGroupWriter struct {
	app.MessageWriter
	inserted []int
	err      error
}

func (w *partialGroupWriter) SaveGroupBatch(context.Context, []*domain.Message) ([]int, bool, error) {
	return w.inserted, false, w.err
}

func (w *partialGroupWriter) SaveMentionInbox(context.Context, *domain.Message, []int64) error {
	return nil
}

func (w *partialGroupWriter) BackupTopicSeq(context.Context, string, uint64) error { return nil }

type batchIDStub struct{ id int64 }

func (s *batchIDStub) NextID() (int64, error) { s.id++; return s.id, nil }

type batchSeqStub struct{ seq uint64 }

func (s *batchSeqStub) NextSeq(context.Context, string) (uint64, error) {
	s.seq++
	return s.seq, nil
}

func (s *batchSeqStub) NextSeqBatch(_ context.Context, _ string, count int) ([]uint64, error) {
	out := make([]uint64, count)
	for i := range out {
		s.seq++
		out[i] = s.seq
	}
	return out, nil
}

func groupBatchKafkaMessages(t *testing.T, topic string, clientIDs ...string) []segkafka.Message {
	t.Helper()
	out := make([]segkafka.Message, len(clientIDs))
	for i, clientID := range clientIDs {
		payload, err := proto.Marshal(&v1.UpstreamMessage{
			Topic: topic, SenderId: int64(i + 1), MsgType: int32(domain.MessageTypeText),
			Content: []byte("x"), ClientMsgId: clientID,
		})
		if err != nil {
			t.Fatalf("marshal upstream message: %v", err)
		}
		out[i] = segkafka.Message{Key: []byte(topic), Value: payload}
	}
	return out
}

func TestHandleBatchPushesInsertedSubsetBeforeRetry(t *testing.T) {
	writer := &partialGroupWriter{
		inserted: []int{0},
		err:      errors.New("second row failed"),
	}
	svc := &app.MessageService{Writer: writer, IDs: &batchIDStub{}, Seqs: &batchSeqStub{}}
	w := NewWorker(nil, svc, nil, nil, log.NewStdLogger(io.Discard))

	err := w.HandleBatch(context.Background(), groupBatchKafkaMessages(t, "grp_partial", "a", "b"))
	if err == nil {
		t.Fatal("partial batch error must be returned so Kafka retries the failed row")
	}
	shard := w.pushShard("grp_partial")
	select {
	case task := <-shard:
		if len(task.results) != 1 || task.results[0].Message.ClientMsgID != "a" {
			t.Fatalf("queued results=%+v want only inserted client id a", task.results)
		}
		if task.results[0].Duplicate {
			t.Fatal("inserted subset must be pushed as a new message, not a duplicate")
		}
	default:
		t.Fatal("inserted subset was not queued for live fan-out before the retry")
	}
}
