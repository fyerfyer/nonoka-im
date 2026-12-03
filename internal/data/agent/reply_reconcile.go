package agentdata

import (
	"context"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"

	"gorm.io/gorm"
)

// ListPendingReplies returns completed runs whose reply was accepted with a
// stable client message ID but whose durable msg_id is still unknown. The
// agent join supplies the bot identity required for the IM read lookup. The
// partial index in migration 027 keeps this scan independent of run history.
func (s *Store) ListPendingReplies(ctx context.Context, limit int) ([]domain.PendingReply, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	var rows []struct {
		ID               uint64
		Topic            string
		ReplyClientMsgID string
		BotUserID        int64
	}
	err := s.db.WithContext(ctx).Table("agent_runs AS r").
		Select("r.id AS id, r.topic AS topic, r.reply_client_msg_id AS reply_client_msg_id, a.bot_user_id AS bot_user_id").
		Joins("JOIN agents AS a ON a.id = r.agent_id").
		Where("r.status = ? AND r.reply_msg_id = 0 AND r.reply_client_msg_id <> ''", domain.RunCompleted).
		Order("r.id ASC").Limit(limit).Scan(&rows).Error
	if err != nil {
		return nil, transientOrDomain(err)
	}
	out := make([]domain.PendingReply, 0, len(rows))
	for i := range rows {
		out = append(out, domain.PendingReply{
			RunID: rows[i].ID, BotUserID: rows[i].BotUserID,
			Topic: rows[i].Topic, ClientMsgID: rows[i].ReplyClientMsgID,
		})
	}
	return out, nil
}

// SetReplyMsgID records the resolved msg_id for one pending reply. The update
// only applies while the row is still unresolved and still carries the same
// client message ID, so concurrent reconciler replicas are safe and a late
// lookup cannot overwrite a newer run/reply. The turn row is updated in the
// same transaction for UI consistency.
func (s *Store) SetReplyMsgID(ctx context.Context, runID uint64, clientMsgID string, msgID int64) (bool, error) {
	if runID == 0 || clientMsgID == "" || msgID == 0 {
		return false, nil
	}
	updated := false
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&AgentRunRow{}).
			Where("id = ? AND status = ? AND reply_msg_id = 0 AND reply_client_msg_id = ?", runID, domain.RunCompleted, clientMsgID).
			Update("reply_msg_id", msgID)
		if res.Error != nil {
			return res.Error
		}
		updated = res.RowsAffected == 1
		if !updated {
			return nil
		}
		return tx.Model(&AgentTurnRow{}).
			Where("run_id = ? AND (reply_msg_id = 0 OR reply_msg_id IS NULL)", runID).
			Update("reply_msg_id", msgID).Error
	})
	return updated, transientOrDomain(err)
}
