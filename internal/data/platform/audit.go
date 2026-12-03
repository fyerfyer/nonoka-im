package platformdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/audit"

	"gorm.io/gorm"
)

type AuditEventRow struct {
	ID           uint64          `gorm:"column:id;primaryKey;autoIncrement"`
	ActorUserID  int64           `gorm:"column:actor_user_id;not null"`
	Action       string          `gorm:"column:action;size:80;not null"`
	ResourceType string          `gorm:"column:resource_type;size:40;not null"`
	ResourceID   string          `gorm:"column:resource_id;size:160;not null"`
	Before       json.RawMessage `gorm:"column:before;type:jsonb"`
	After        json.RawMessage `gorm:"column:after;type:jsonb"`
	RequestID    string          `gorm:"column:request_id;size:128;not null"`
	TraceID      string          `gorm:"column:trace_id;size:64;not null"`
	IP           string          `gorm:"column:ip;size:64;not null"`
	UserAgent    string          `gorm:"column:user_agent;size:512;not null"`
	Outcome      string          `gorm:"column:outcome;size:16;not null"`
	ErrorCode    string          `gorm:"column:error_code;size:64;not null"`
	CreatedAt    time.Time       `gorm:"column:created_at;not null"`
}

func (AuditEventRow) TableName() string { return "audit_events" }

func (r AuditEventRow) toDomain() audit.Event {
	ev := audit.Event{
		ID: r.ID, ActorUserID: r.ActorUserID, Action: r.Action, ResourceType: r.ResourceType,
		ResourceID: r.ResourceID, RequestID: r.RequestID, TraceID: r.TraceID, IP: r.IP,
		UserAgent: r.UserAgent, Outcome: r.Outcome, ErrorCode: r.ErrorCode, CreatedAt: r.CreatedAt,
	}
	if len(r.Before) > 0 {
		_ = json.Unmarshal(r.Before, &ev.Before)
	}
	if len(r.After) > 0 {
		_ = json.Unmarshal(r.After, &ev.After)
	}
	return ev
}

func (s *Store) RecordAuditEvent(ctx context.Context, event audit.Event) error {
	return transient(insertAuditEvent(s.db.WithContext(ctx), event))
}

// RecordAuditEventOnce inserts the event unless an identical one is already
// present. The relay uses it so replaying an outbox row after a crash between
// append and delete does not duplicate the audit trail. The advisory lock
// serializes concurrent replays of the same event.
func (s *Store) RecordAuditEventOnce(ctx context.Context, event audit.Event) error {
	event = normalizeAuditEvent(event)
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", auditEventDedupeKey(event)).Error; err != nil {
			return err
		}
		var exists bool
		if err := tx.Raw(`SELECT EXISTS (
			SELECT 1 FROM audit_events
			WHERE actor_user_id = ? AND action = ? AND resource_type = ? AND resource_id = ?
			  AND created_at = ? AND outcome = ? AND error_code = ?
			  AND request_id = ? AND trace_id = ?
		)`, event.ActorUserID, event.Action, event.ResourceType, event.ResourceID,
			event.CreatedAt, event.Outcome, event.ErrorCode, event.RequestID, event.TraceID,
		).Scan(&exists).Error; err != nil {
			return err
		}
		if exists {
			return nil
		}
		return insertAuditEvent(tx, event)
	})
	return transient(err)
}

func insertAuditEvent(db *gorm.DB, event audit.Event) error {
	before, _ := audit.MarshalDetails(event.Before)
	after, _ := audit.MarshalDetails(event.After)
	row := AuditEventRow{
		ActorUserID: event.ActorUserID, Action: event.Action, ResourceType: event.ResourceType,
		ResourceID: event.ResourceID, Before: before, After: after,
		RequestID: event.RequestID, TraceID: event.TraceID, IP: event.IP,
		UserAgent: event.UserAgent, Outcome: event.Outcome, ErrorCode: event.ErrorCode,
		CreatedAt: event.CreatedAt,
	}
	if row.CreatedAt.IsZero() {
		row.CreatedAt = time.Now()
	}
	return db.Create(&row).Error
}

func normalizeAuditEvent(event audit.Event) audit.Event {
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now()
	}
	event.CreatedAt = event.CreatedAt.Truncate(time.Microsecond)
	return event
}

func auditEventDedupeKey(event audit.Event) string {
	return fmt.Sprintf("%d|%d|%s|%s|%s|%s|%s|%s",
		event.ActorUserID, event.CreatedAt.UnixNano(), event.Action,
		event.ResourceType, event.ResourceID, event.RequestID, event.TraceID, event.Outcome)
}

func (s *Store) ListAuditEvents(ctx context.Context, filter audit.Filter, limit, offset int) ([]audit.Event, int64, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	q := s.db.WithContext(ctx).Model(&AuditEventRow{})
	if filter.ActorUserID > 0 {
		q = q.Where("actor_user_id = ?", filter.ActorUserID)
	}
	if filter.Action != "" {
		q = q.Where("action = ?", filter.Action)
	}
	if filter.ResourceType != "" {
		q = q.Where("resource_type = ?", filter.ResourceType)
	}
	if filter.ResourceID != "" {
		q = q.Where("resource_id = ?", filter.ResourceID)
	}
	if filter.From != nil {
		q = q.Where("created_at >= ?", *filter.From)
	}
	if filter.To != nil {
		q = q.Where("created_at <= ?", *filter.To)
	}
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, transient(err)
	}
	var rows []AuditEventRow
	if err := q.Order("created_at desc, id desc").Limit(limit).Offset(offset).Find(&rows).Error; err != nil {
		return nil, 0, transient(err)
	}
	out := make([]audit.Event, 0, len(rows))
	for i := range rows {
		out = append(out, rows[i].toDomain())
	}
	return out, total, nil
}

func (s *Store) GetAuditEvent(ctx context.Context, id uint64) (*audit.Event, error) {
	var row AuditEventRow
	err := s.db.WithContext(ctx).First(&row, id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, transient(err)
	}
	ev := row.toDomain()
	return &ev, nil
}

// PurgeAuditEvents deletes rows older than cutoff. The append-only trigger
// only permits deletes inside a transaction with nonoka.audit_purge=on.
func (s *Store) PurgeAuditEvents(ctx context.Context, cutoff time.Time, batch int) (int64, error) {
	if batch <= 0 || batch > 10000 {
		batch = 5000
	}
	var total int64
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SET LOCAL nonoka.audit_purge = 'on'").Error; err != nil {
			return err
		}
		res := tx.Exec(`DELETE FROM audit_events WHERE id IN (
			SELECT id FROM audit_events WHERE created_at < ? ORDER BY id LIMIT ?
		)`, cutoff, batch)
		if res.Error != nil {
			return res.Error
		}
		total = res.RowsAffected
		return nil
	})
	return total, transient(err)
}

// AuditOutboxRow is the durable fallback queue for audit_events inserts. It is
// not append-only: rows are deleted after a successful relay.
type AuditOutboxRow struct {
	ID            int64           `gorm:"column:id;primaryKey;autoIncrement"`
	Payload       json.RawMessage `gorm:"column:payload;type:jsonb;not null"`
	Attempts      int             `gorm:"column:attempts;not null"`
	NextAttemptAt time.Time       `gorm:"column:next_attempt_at;not null"`
	LockedUntil   *time.Time      `gorm:"column:locked_until"`
	LastError     string          `gorm:"column:last_error;type:text"`
	CreatedAt     time.Time       `gorm:"column:created_at;not null"`
}

func (AuditOutboxRow) TableName() string { return "audit_outbox" }

func (r AuditOutboxRow) toDomain() (audit.AuditOutboxItem, error) {
	item := audit.AuditOutboxItem{
		ID: r.ID, Attempts: r.Attempts, NextAttemptAt: r.NextAttemptAt,
		LockedUntil: r.LockedUntil, LastError: r.LastError, CreatedAt: r.CreatedAt,
	}
	if err := json.Unmarshal(r.Payload, &item.Event); err != nil {
		return audit.AuditOutboxItem{}, fmt.Errorf("decode audit outbox payload: %w", err)
	}
	return item, nil
}

// EnqueueAuditOutbox persists one serialized audit event for later replay.
func (s *Store) EnqueueAuditOutbox(ctx context.Context, event audit.Event) error {
	event = normalizeAuditEvent(event)
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal audit event: %w", err)
	}
	now := time.Now()
	row := AuditOutboxRow{
		Payload: payload, NextAttemptAt: now, CreatedAt: now,
	}
	return transient(s.db.WithContext(ctx).Create(&row).Error)
}

// ClaimAuditOutbox leases up to limit due rows with FOR UPDATE SKIP LOCKED.
// Attempts is incremented at claim time so a crashed relay eventually reaches
// the retry bound even if it never records a failure.
func (s *Store) ClaimAuditOutbox(ctx context.Context, limit int) ([]audit.AuditOutboxItem, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var rows []AuditOutboxRow
	err := s.db.WithContext(ctx).Raw(`
		WITH claimed AS (
			SELECT id FROM audit_outbox
			WHERE next_attempt_at <= now()
			  AND (locked_until IS NULL OR locked_until < now())
			  AND attempts < ?
			ORDER BY next_attempt_at ASC, id ASC
			LIMIT ?
			FOR UPDATE SKIP LOCKED
		)
		UPDATE audit_outbox o
		SET locked_until = now() + (? * interval '1 second'),
		    attempts = o.attempts + 1
		FROM claimed
		WHERE o.id = claimed.id
		RETURNING o.id, o.payload, o.attempts, o.next_attempt_at,
		          o.locked_until, o.last_error, o.created_at`,
		audit.OutboxMaxAttempts, limit, audit.OutboxLease.Seconds(),
	).Scan(&rows).Error
	if err != nil {
		return nil, transient(err)
	}
	out := make([]audit.AuditOutboxItem, 0, len(rows))
	for i := range rows {
		item, err := rows[i].toDomain()
		if err != nil {
			return nil, transient(err)
		}
		out = append(out, item)
	}
	return out, nil
}

// CompleteAuditOutbox removes a delivered row. Repeating it is harmless.
func (s *Store) CompleteAuditOutbox(ctx context.Context, id int64) error {
	if id <= 0 {
		return nil
	}
	return transient(s.db.WithContext(ctx).Exec(`DELETE FROM audit_outbox WHERE id = ?`, id).Error)
}

// FailAuditOutbox releases a claimed row with a retry time and the last error.
func (s *Store) FailAuditOutbox(ctx context.Context, id int64, cause error, retryAt time.Time) error {
	if id <= 0 {
		return nil
	}
	message := ""
	if cause != nil {
		message = truncateAuditError(cause.Error(), 2000)
	}
	if retryAt.IsZero() {
		retryAt = time.Now()
	}
	return transient(s.db.WithContext(ctx).Exec(
		`UPDATE audit_outbox SET next_attempt_at = ?, locked_until = NULL, last_error = ? WHERE id = ?`,
		retryAt, message, id,
	).Error)
}

// AuditOutboxStats reports the pending/failed split and the age of the oldest
// pending row. One aggregate query keeps it safe to call from the relay loop.
func (s *Store) AuditOutboxStats(ctx context.Context) (pending, failed int64, oldestAge time.Duration, err error) {
	var row struct {
		Pending       int64   `gorm:"column:pending"`
		Failed        int64   `gorm:"column:failed"`
		OldestSeconds float64 `gorm:"column:oldest_seconds"`
	}
	err = s.db.WithContext(ctx).Raw(`
		SELECT
			count(*) FILTER (WHERE attempts < ?) AS pending,
			count(*) FILTER (WHERE attempts >= ?) AS failed,
			COALESCE(EXTRACT(EPOCH FROM (
				now() - MIN(created_at) FILTER (WHERE attempts < ?)
			))::float8, 0) AS oldest_seconds
		FROM audit_outbox`,
		audit.OutboxMaxAttempts, audit.OutboxMaxAttempts, audit.OutboxMaxAttempts,
	).Scan(&row).Error
	if err != nil {
		return 0, 0, 0, transient(err)
	}
	return row.Pending, row.Failed, time.Duration(row.OldestSeconds * float64(time.Second)), nil
}

func truncateAuditError(v string, max int) string {
	if len(v) <= max {
		return v
	}
	return v[:max]
}
