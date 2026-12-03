package app

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"

	"github.com/google/uuid"
)

// RetentionStore is the consumer-owned maintenance surface implemented by
// internal/data/agent.Store. The maintenance job depends on this interface,
// never on gorm. Pass a RetentionArchiver's Archive method (or nil to delete
// permanently) as the archive hook of DeleteExpiredTerminalRuns.
type RetentionStore interface {
	DeleteExpiredTerminalRuns(ctx context.Context, opts domain.RunRetentionOptions, archive func(context.Context, domain.RetentionArchiveBatch) error) (domain.RunRetentionResult, error)
	DeleteUsageEventsBefore(ctx context.Context, cutoff time.Time, batch int, dryRun bool) (domain.UsageEventRetentionResult, error)
	ReconcileUsageDaily(ctx context.Context, dayStart time.Time) (domain.UsageReconciliation, error)
	RetentionStats(ctx context.Context) (domain.RetentionStats, error)
}

// RetentionArchiver durably stores a doomed batch before the delete
// transaction commits. Returning an error aborts the delete. A nil archive
// hook disables cold storage and makes deletion permanent.
type RetentionArchiver interface {
	Archive(ctx context.Context, batch domain.RetentionArchiveBatch) error
}

// FileArchiver writes one gzip-compressed NDJSON file per deletion batch. Each
// line is {"kind":"run|step|citation|tool_invocation|approval|checkpoint|turn",
// "run_id":...,"data":{...}}. Checkpoint rows contain metadata only; the
// opaque state bytea is not archived. Files are written to a temporary name
// and atomically renamed after fsync so readers never observe a partial
// archive. Retried transactions may produce a second file with the same run
// IDs; archive consumers should deduplicate by run ID.
type FileArchiver struct {
	// Dir must be a durable, access-controlled directory (0700 recommended).
	// The agent worker creates it with 0750 when missing.
	Dir string
}

var _ RetentionArchiver = (*FileArchiver)(nil)

// NewFileArchiver returns an archiver rooted at dir. The directory is created
// lazily on the first non-empty batch.
func NewFileArchiver(dir string) *FileArchiver {
	return &FileArchiver{Dir: dir}
}

type retentionArchiveRecord struct {
	Kind  string `json:"kind"`
	RunID uint64 `json:"run_id,omitempty"`
	Data  any    `json:"data"`
}

// Archive writes the batch as one NDJSON.gz file and returns after the file is
// fsynced and renamed into place. An empty batch is a no-op.
func (a *FileArchiver) Archive(ctx context.Context, batch domain.RetentionArchiveBatch) error {
	if len(batch.Runs) == 0 {
		return nil
	}
	if a == nil || strings.TrimSpace(a.Dir) == "" {
		return errors.New("retention archive directory is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(a.Dir, 0o750); err != nil {
		return fmt.Errorf("create retention archive directory: %w", err)
	}
	tmp, err := os.CreateTemp(a.Dir, ".agent-retention-*.ndjson.gz.tmp")
	if err != nil {
		return fmt.Errorf("create retention archive: %w", err)
	}
	tmpName := tmp.Name()
	keep := true
	defer func() {
		if keep {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()

	// A buffered writer keeps gzip from issuing many small file writes; the
	// final Sync makes the rename durable on the archive volume.
	buffered := bufio.NewWriterSize(tmp, 256*1024)
	gz := gzip.NewWriter(buffered)
	encoder := json.NewEncoder(gz)
	write := func(kind string, runID uint64, data any) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return encoder.Encode(retentionArchiveRecord{Kind: kind, RunID: runID, Data: data})
	}
	for i := range batch.Runs {
		if err := write("run", batch.Runs[i].ID, batch.Runs[i]); err != nil {
			return fmt.Errorf("encode archived run: %w", err)
		}
	}
	for i := range batch.Steps {
		if err := write("step", batch.Steps[i].RunID, batch.Steps[i]); err != nil {
			return fmt.Errorf("encode archived run step: %w", err)
		}
	}
	for i := range batch.Citations {
		if err := write("citation", batch.Citations[i].RunID, batch.Citations[i]); err != nil {
			return fmt.Errorf("encode archived citation: %w", err)
		}
	}
	for i := range batch.ToolInvocations {
		if err := write("tool_invocation", batch.ToolInvocations[i].RunID, batch.ToolInvocations[i]); err != nil {
			return fmt.Errorf("encode archived tool invocation: %w", err)
		}
	}
	for i := range batch.Approvals {
		if err := write("approval", batch.Approvals[i].RunID, batch.Approvals[i]); err != nil {
			return fmt.Errorf("encode archived approval: %w", err)
		}
	}
	for i := range batch.Checkpoints {
		if err := write("checkpoint", batch.Checkpoints[i].RunID, batch.Checkpoints[i]); err != nil {
			return fmt.Errorf("encode archived checkpoint: %w", err)
		}
	}
	for i := range batch.Turns {
		if err := write("turn", batch.Turns[i].RunID, batch.Turns[i]); err != nil {
			return fmt.Errorf("encode archived turn: %w", err)
		}
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("finish retention archive gzip: %w", err)
	}
	if err := buffered.Flush(); err != nil {
		return fmt.Errorf("flush retention archive: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync retention archive: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close retention archive: %w", err)
	}
	finalName := fmt.Sprintf("agent-retention-%s-%s.ndjson.gz",
		time.Now().UTC().Format("20060102T150405.000000000Z"), uuid.NewString())
	if err := os.Rename(tmpName, filepath.Join(a.Dir, finalName)); err != nil {
		return fmt.Errorf("publish retention archive: %w", err)
	}
	keep = false
	return nil
}
