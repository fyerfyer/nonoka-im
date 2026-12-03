package app

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	agentdata "github.com/fyerfyer/nonoka-im/internal/data/agent"
)

// The PostgreSQL adapter must satisfy the consumer-owned retention port.
var _ RetentionStore = (*agentdata.Store)(nil)

func TestFileArchiverWritesGzippedNDJSON(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "archive")
	archiver := NewFileArchiver(dir)
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	finished := created.Add(time.Minute)
	batch := domain.RetentionArchiveBatch{
		Runs: []domain.AgentRun{{
			ID: 101, EventID: "evt-1", AgentID: 7, ActorUserID: 9,
			Status: domain.RunCompleted, CreatedAt: created, FinishedAt: &finished,
		}},
		Steps: []domain.AgentRunStep{{
			ID: 201, RunID: 101, Seq: 1, Type: domain.RunStepCompleted, CreatedAt: created,
		}},
		Citations: []domain.AgentRunCitation{{
			ID: 301, RunID: 101, Topic: "p2p_7_9", MsgID: 55, TopicSeq: 3,
			SenderID: 9, Snippet: "hello", CreatedAt: created,
		}},
		ToolInvocations: []domain.ToolInvocation{{
			ID: 401, RunID: 101, ToolCallID: "call-1", Tool: "search_messages",
			Status: "succeeded", CreatedAt: created, UpdatedAt: created,
		}},
		Approvals: []domain.AgentApproval{{
			ID: 501, RunID: 101, ToolCallID: "call-2", Tool: "send_message",
			Status: domain.ApprovalApproved, CreatedAt: created, UpdatedAt: created,
		}},
		Checkpoints: []domain.RetentionCheckpoint{{
			ID: 601, RunID: 101, CheckpointID: "cp-1", StateBytes: 42,
			CreatedAt: created, ExpiresAt: finished,
		}},
		Turns: []domain.AgentTurn{{
			ID: 701, RunID: 101, AgentID: 7, ActorUserID: 9, Topic: "p2p_7_9",
			Input: "hello", Output: "world", CreatedAt: created,
		}},
	}
	if err := archiver.Archive(context.Background(), batch); err != nil {
		t.Fatalf("Archive: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 archive file, got %d", len(entries))
	}
	if !strings.HasSuffix(entries[0].Name(), ".ndjson.gz") {
		t.Fatalf("unexpected archive name %q", entries[0].Name())
	}
	file, err := os.Open(filepath.Join(dir, entries[0].Name()))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer file.Close()
	gz, err := gzip.NewReader(file)
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer gz.Close()

	var kinds []string
	var runIDs []uint64
	scanner := bufio.NewScanner(gz)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		var record struct {
			Kind  string          `json:"kind"`
			RunID uint64          `json:"run_id"`
			Data  json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatalf("decode record: %v", err)
		}
		kinds = append(kinds, record.Kind)
		runIDs = append(runIDs, record.RunID)
		if record.Kind == "run" {
			var run domain.AgentRun
			if err := json.Unmarshal(record.Data, &run); err != nil {
				t.Fatalf("decode run record: %v", err)
			}
			if run.ID != 101 || run.Status != domain.RunCompleted {
				t.Fatalf("unexpected archived run: %+v", run)
			}
		}
		if record.Kind == "checkpoint" {
			var checkpoint domain.RetentionCheckpoint
			if err := json.Unmarshal(record.Data, &checkpoint); err != nil {
				t.Fatalf("decode checkpoint record: %v", err)
			}
			if checkpoint.StateBytes != 42 || checkpoint.CheckpointID != "cp-1" {
				t.Fatalf("unexpected archived checkpoint: %+v", checkpoint)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan archive: %v", err)
	}
	wantKinds := []string{"run", "step", "citation", "tool_invocation", "approval", "checkpoint", "turn"}
	if strings.Join(kinds, ",") != strings.Join(wantKinds, ",") {
		t.Fatalf("archive kinds = %v, want %v", kinds, wantKinds)
	}
	for _, id := range runIDs {
		if id != 101 {
			t.Fatalf("record run id = %d, want 101", id)
		}
	}
}

func TestFileArchiverEmptyBatchIsNoop(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "archive")
	if err := NewFileArchiver(dir).Archive(context.Background(), domain.RetentionArchiveBatch{}); err != nil {
		t.Fatalf("Archive: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty batch must not create the archive directory, stat err=%v", err)
	}
}

func TestFileArchiverValidation(t *testing.T) {
	batch := domain.RetentionArchiveBatch{Runs: []domain.AgentRun{{ID: 1}}}
	if err := NewFileArchiver("").Archive(context.Background(), batch); err == nil {
		t.Fatal("expected empty directory error")
	}
	var nilArchiver *FileArchiver
	if err := nilArchiver.Archive(context.Background(), batch); err == nil {
		t.Fatal("expected nil receiver error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := NewFileArchiver(t.TempDir()).Archive(ctx, batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context error = %v, want context.Canceled", err)
	}
}
