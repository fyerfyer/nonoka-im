package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"

	"github.com/go-kratos/kratos/v2/log"
)

const (
	defaultReplyReconcileInterval = 10 * time.Second
	defaultReplyReconcileBatch    = 100
	maxReplyReconcileBatch        = 500
	replyReconcileTimeout         = 15 * time.Second
)

// ReplyResolver resolves the durable IM message ID for a reply that was sent
// with a stable client message ID. Implementations return (0, nil) when the
// message is not visible yet; the reconciler retries on the next pass.
type ReplyResolver interface {
	ResolveReplyMsgID(ctx context.Context, botUserID int64, topic, clientMsgID string) (int64, error)
}

// ReplyStore is the persistence surface for asynchronous reply reconciliation.
// SetReplyMsgID must be idempotent and conditional on the row still being
// unresolved so multiple worker replicas can run the reconciler safely.
type ReplyStore interface {
	ListPendingReplies(ctx context.Context, limit int) ([]domain.PendingReply, error)
	SetReplyMsgID(ctx context.Context, runID uint64, clientMsgID string, msgID int64) (bool, error)
}

// ReplyReconciler fills agent_runs.reply_msg_id after the reply send was
// accepted without a receipt. It keeps the completion path non-blocking while
// still making the durable message ID available for later joins.
type ReplyReconciler struct {
	Store     ReplyStore
	Resolver  ReplyResolver
	Interval  time.Duration
	BatchSize int
	Log       *log.Helper
}

// Run reconciles pending replies until ctx is canceled.
func (r *ReplyReconciler) Run(ctx context.Context) {
	interval := r.Interval
	if interval <= 0 {
		interval = defaultReplyReconcileInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if resolved, err := r.Reconcile(ctx); err != nil {
				r.log().Warnf("reply reconcile: %v", err)
			} else if resolved > 0 {
				r.log().Infof("reply reconcile: resolved %d pending replies", resolved)
			}
		}
	}
}

// Reconcile performs one bounded pass. It is exported so tests and operators
// can drive it deterministically instead of waiting for the ticker.
func (r *ReplyReconciler) Reconcile(parent context.Context) (int, error) {
	if r.Store == nil || r.Resolver == nil {
		return 0, fmt.Errorf("reply reconciler unavailable")
	}
	ctx, cancel := context.WithTimeout(parent, replyReconcileTimeout)
	defer cancel()
	pending, err := r.Store.ListPendingReplies(ctx, r.batchSize())
	if err != nil {
		return 0, err
	}
	resolved := 0
	for _, reply := range pending {
		if err := ctx.Err(); err != nil {
			return resolved, err
		}
		msgID, err := r.Resolver.ResolveReplyMsgID(ctx, reply.BotUserID, reply.Topic, reply.ClientMsgID)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return resolved, err
			}
			r.log().Warnf("resolve reply run_id=%d client_msg_id=%s: %v", reply.RunID, reply.ClientMsgID, err)
			continue
		}
		if msgID == 0 {
			continue
		}
		updated, err := r.Store.SetReplyMsgID(ctx, reply.RunID, reply.ClientMsgID, msgID)
		if err != nil {
			r.log().Warnf("persist reply msg_id run_id=%d msg_id=%d: %v", reply.RunID, msgID, err)
			continue
		}
		if updated {
			resolved++
		}
	}
	return resolved, nil
}

func (r *ReplyReconciler) batchSize() int {
	if r.BatchSize <= 0 {
		return defaultReplyReconcileBatch
	}
	if r.BatchSize > maxReplyReconcileBatch {
		return maxReplyReconcileBatch
	}
	return r.BatchSize
}

func (r *ReplyReconciler) log() *log.Helper {
	if r.Log != nil {
		return r.Log
	}
	return log.NewHelper(log.DefaultLogger)
}
