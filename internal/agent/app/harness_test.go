package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
	"github.com/fyerfyer/nonoka-im/internal/conf"
	"github.com/fyerfyer/nonoka-im/internal/data"
	agentdata "github.com/fyerfyer/nonoka-im/internal/data/agent"
	"github.com/fyerfyer/nonoka-im/internal/messaging"
	"github.com/fyerfyer/nonoka-im/internal/realtime"
)

type authorizerStub struct {
	mu     sync.Mutex
	denied int64
	calls  []int64
}

func (a *authorizerStub) CanAccessTopic(_ context.Context, uid int64, _ string) error {
	a.mu.Lock()
	a.calls = append(a.calls, uid)
	a.mu.Unlock()
	if uid == a.denied {
		return errors.New("denied")
	}
	return nil
}
func (*authorizerStub) CanReadFile(context.Context, int64, string) error { return nil }
func (*authorizerStub) CanExecuteTool(context.Context, int64, int64, string, string, string, string) error {
	return nil
}

func TestHandleResolvedBotAuthorization(t *testing.T) {
	t.Run("bot message ignored", func(t *testing.T) {
		az := &authorizerStub{}
		h := &Harness{Authorizer: az}
		err := h.HandleResolved(context.Background(), messaging.MessageEvent{SenderID: 99, Topic: "p2p_1_99"}, ResolvedAgent{ID: 7, BotID: 99}, nil, nil, nil, nil)
		if err != nil || len(az.calls) != 0 {
			t.Fatalf("err=%v auth calls=%v", err, az.calls)
		}
	})
	t.Run("group topic requires actor and bot access", func(t *testing.T) {
		az := &authorizerStub{denied: 99}
		h := &Harness{Authorizer: az}
		err := h.HandleResolved(context.Background(), messaging.MessageEvent{SenderID: 1, Topic: "grp_group", MentionedAgentIDs: []int64{99}}, ResolvedAgent{ID: 7, BotID: 99}, nil, nil, nil, nil)
		if err == nil {
			t.Fatal("expected bot membership denial")
		}
		if len(az.calls) != 2 || az.calls[0] != 1 || az.calls[1] != 99 {
			t.Fatalf("unexpected auth calls: %v", az.calls)
		}
	})
	t.Run("missing dependencies reported", func(t *testing.T) {
		h := &Harness{Authorizer: &authorizerStub{}}
		err := h.HandleResolved(context.Background(), messaging.MessageEvent{SenderID: 1, Topic: "p2p_1_99"}, ResolvedAgent{ID: 7, BotID: 99}, &domain.AgentRun{ID: 1, AttemptID: "attempt"}, &domain.AgentSession{}, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "agent harness dependencies unavailable") {
			t.Fatalf("unexpected err: %v", err)
		}
	})
}

// setupHarnessStore connects to a real PostgreSQL for harness behavior tests.
// Set NONOKA_AGENT_TEST_PG_DSN to override; skipped when no PostgreSQL is
// reachable (the integration suite covers the live runs).
func setupHarnessStore(t *testing.T) *agentdata.Store {
	t.Helper()
	dsns := []string{os.Getenv("NONOKA_AGENT_TEST_PG_DSN")}
	if dsns[0] == "" {
		dsns = dsns[:0]
	}
	dsns = append(dsns,
		"host=127.0.0.1 user=postgres password=root dbname=nonoka_im_test port=5433 sslmode=disable",
		"host=127.0.0.1 user=postgres password=root dbname=nonoka_im port=5432 sslmode=disable",
		"host=127.0.0.1 user=nonoka password=nonoka dbname=nonoka port=5432 sslmode=disable",
	)
	for _, dsn := range dsns {
		d, cleanup, err := data.NewData(&conf.Data{Database: &conf.Data_Database{Source: dsn}})
		if err != nil {
			continue
		}
		t.Cleanup(cleanup)
		return agentdata.NewStore(d.DB())
	}
	t.Skip("PostgreSQL not reachable; set NONOKA_AGENT_TEST_PG_DSN")
	return nil
}

type failingRuntime struct{ err error }

func (f failingRuntime) Run(context.Context, port.Input) (port.Result, error) {
	return port.Result{}, f.err
}

func (f failingRuntime) Resume(context.Context, port.ResumeInput) (port.Result, error) {
	return port.Result{}, f.err
}

type stubRuntime struct{ result port.Result }

func (s stubRuntime) Run(context.Context, port.Input) (port.Result, error) {
	return s.result, nil
}

func (s stubRuntime) Resume(context.Context, port.ResumeInput) (port.Result, error) {
	return s.result, nil
}

type recordingSender struct {
	sent      []string
	receiptID int64
}

func (r *recordingSender) Send(_ context.Context, _, content, _ string) error {
	r.sent = append(r.sent, content)
	return nil
}
func (r *recordingSender) SendReply(_ context.Context, _, content, _ string) (int64, error) {
	r.sent = append(r.sent, content)
	return r.receiptID, nil
}
func (r *recordingSender) SendCard(context.Context, string, string, string) (int64, error) {
	return 1, nil
}

// claimRun enqueues and claims a run for the harness tests, returning the run
// plus the state the executor would have loaded.
func claimRun(t *testing.T, store *agentdata.Store, run *domain.AgentRun) (*domain.AgentRun, *domain.AgentSession, *domain.AgentContextSnapshot, []domain.AgentTurn) {
	t.Helper()
	ctx := context.Background()
	run.Status = domain.RunQueued
	if created, err := store.EnqueueRun(ctx, run); err != nil || !created {
		t.Fatalf("enqueue run: created=%v err=%v", created, err)
	}
	claimed, ok, err := store.ClaimRun(ctx, run.ID, time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim run: ok=%v err=%v", ok, err)
	}
	session, snapshot, turns, err := store.LoadRunState(ctx, claimed)
	if err != nil {
		t.Fatalf("load run state: %v", err)
	}
	return claimed, session, snapshot, turns
}

func findRunByEvent(t *testing.T, store *agentdata.Store, agentID int64, eventID string) *domain.AgentRun {
	t.Helper()
	runs, err := store.ListRuns(context.Background(), agentID, 50)
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	for i := range runs {
		if runs[i].EventID == eventID {
			return &runs[i]
		}
	}
	t.Fatalf("run with event %q not found", eventID)
	return nil
}

func turnsForRun(t *testing.T, store *agentdata.Store, runID uint64, agentID, actorID int64, topic string) []domain.AgentTurn {
	t.Helper()
	rows, err := store.RecentTurns(context.Background(), agentID, actorID, topic, 50)
	if err != nil {
		t.Fatalf("RecentTurns: %v", err)
	}
	out := make([]domain.AgentTurn, 0, 1)
	for _, row := range rows {
		if row.RunID == runID {
			out = append(out, row)
		}
	}
	return out
}

func TestHandleResolvedPhaseBFailureMarksRunFailed(t *testing.T) {
	store := setupHarnessStore(t)
	ctx := context.Background()
	agentID, botID, actorID := int64(987000011), int64(987000012), int64(987000013)
	topic := fmt.Sprintf("p2p_%d_%d_%d", actorID, botID, time.Now().UnixNano())
	eventID := fmt.Sprintf("evt-fail-%d", time.Now().UnixNano())

	run, session, snapshot, turns := claimRun(t, store, &domain.AgentRun{
		EventID: eventID, AgentID: agentID, AgentVersion: 1, ActorUserID: actorID,
		Topic: topic, MsgID: 1001, TopicSeq: 100, CreatedAt: time.Now(),
	})
	h := &Harness{
		Store:       store,
		Runtime:     failingRuntime{err: errors.New("model exploded")},
		Authorizer:  &authorizerStub{},
		Sender:      &recordingSender{receiptID: 4242},
		MaxAttempts: 1,
	}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: eventID, MsgID: 1001, TopicSeq: 100, Topic: topic, SenderID: actorID, Content: "hello agent"}
	err := h.HandleResolved(ctx, ev, ResolvedAgent{ID: agentID, BotID: botID, Version: 1, Instruction: "be helpful", Model: port.ModelEndpoint{BaseURL: "https://fixture.invalid/v1", APIKey: "fixture-key", Model: "deepseek-chat"}}, run, session, snapshot, turns)
	if err == nil || err.Error() != "model exploded" {
		t.Fatalf("expected original runtime error, got %v", err)
	}

	row := findRunByEvent(t, store, agentID, eventID)
	// The default MaxAttempts is 0, which FailRun treats as unlimited retries;
	// harness tests that assert the terminal state set MaxAttempts=1.
	if row.Status != domain.RunFailed {
		t.Fatalf("run must be failed after phase B error, got %q", row.Status)
	}
	if got := turnsForRun(t, store, row.ID, agentID, actorID, topic); len(got) != 0 {
		t.Fatalf("no turn must be written on phase B failure, got %d", len(got))
	}
}

type authzDeniedStub struct{ err error }

func (a authzDeniedStub) CanAccessTopic(context.Context, int64, string) error { return a.err }
func (authzDeniedStub) CanReadFile(context.Context, int64, string) error      { return nil }
func (authzDeniedStub) CanExecuteTool(context.Context, int64, int64, string, string, string, string) error {
	return nil
}
func (a authzDeniedStub) IsDenied(err error) bool { return errors.Is(err, port.ErrAuthDenied) }

func TestHandleResolvedAuthDeniedMarksRunTerminal(t *testing.T) {
	store := setupHarnessStore(t)
	ctx := context.Background()
	agentID, botID, actorID := int64(987000031), int64(987000032), int64(987000033)
	topic := fmt.Sprintf("p2p_%d_%d_%d", actorID, botID, time.Now().UnixNano())
	eventID := fmt.Sprintf("evt-auth-denied-%d", time.Now().UnixNano())
	run, session, snapshot, turns := claimRun(t, store, &domain.AgentRun{
		EventID: eventID, AgentID: agentID, AgentVersion: 1, ActorUserID: actorID,
		Topic: topic, MsgID: 1002, TopicSeq: 101, CreatedAt: time.Now(),
	})
	h := &Harness{
		Store: store, Runtime: stubRuntime{result: port.Result{Text: "unused"}},
		Authorizer: authzDeniedStub{err: port.ErrAuthDenied}, Sender: &recordingSender{},
		MaxAttempts: 1,
	}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: eventID, MsgID: 1002, TopicSeq: 101, Topic: topic, SenderID: actorID, Content: "hello"}
	if err := h.HandleResolved(ctx, ev, ResolvedAgent{ID: agentID, BotID: botID, Version: 1}, run, session, snapshot, turns); err == nil {
		t.Fatal("expected authorization denial")
	}
	row := findRunByEvent(t, store, agentID, eventID)
	if row.Status != domain.RunFailed || row.ErrorClass != string(port.ClassAuthDenied) {
		t.Fatalf("auth denial must be terminal: status=%q class=%q", row.Status, row.ErrorClass)
	}
}

func TestHandleResolvedAuthOutageIsRetryable(t *testing.T) {
	store := setupHarnessStore(t)
	ctx := context.Background()
	agentID, botID, actorID := int64(987000041), int64(987000042), int64(987000043)
	topic := fmt.Sprintf("p2p_%d_%d_%d", actorID, botID, time.Now().UnixNano())
	eventID := fmt.Sprintf("evt-auth-outage-%d", time.Now().UnixNano())
	run, session, snapshot, turns := claimRun(t, store, &domain.AgentRun{
		EventID: eventID, AgentID: agentID, AgentVersion: 1, ActorUserID: actorID,
		Topic: topic, MsgID: 1003, TopicSeq: 102, CreatedAt: time.Now(),
	})
	h := &Harness{
		Store: store, Runtime: stubRuntime{result: port.Result{Text: "unused"}},
		Authorizer: authzDeniedStub{err: errors.New("openfga unavailable")}, Sender: &recordingSender{},
		MaxAttempts: 5,
	}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: eventID, MsgID: 1003, TopicSeq: 102, Topic: topic, SenderID: actorID, Content: "hello"}
	if err := h.HandleResolved(ctx, ev, ResolvedAgent{ID: agentID, BotID: botID, Version: 1}, run, session, snapshot, turns); err == nil {
		t.Fatal("expected authorization outage error")
	}
	row := findRunByEvent(t, store, agentID, eventID)
	if row.Status != domain.RunQueued || row.ErrorClass != string(port.ClassTransientInfra) {
		t.Fatalf("auth outage must be retryable: status=%q class=%q", row.Status, row.ErrorClass)
	}
	if row.NextAttemptAt == nil {
		t.Fatal("retryable failure must set next_attempt_at")
	}
}

func TestHandleResolvedCompletesRunAndTurn(t *testing.T) {
	store := setupHarnessStore(t)
	ctx := context.Background()
	agentID, botID, actorID := int64(987000021), int64(987000022), int64(987000023)
	topic := fmt.Sprintf("p2p_%d_%d_%d", actorID, botID, time.Now().UnixNano())
	eventID := fmt.Sprintf("evt-ok-%d", time.Now().UnixNano())

	run, session, snapshot, turns := claimRun(t, store, &domain.AgentRun{
		EventID: eventID, AgentID: agentID, AgentVersion: 1, ActorUserID: actorID,
		Topic: topic, MsgID: 2002, TopicSeq: 1, CreatedAt: time.Now(),
	})
	sender := &recordingSender{receiptID: 5150}
	h := &Harness{
		Store:      store,
		Runtime:    stubRuntime{result: port.Result{Text: "hi there", Usage: port.Usage{InputTokens: 3, OutputTokens: 5, TotalTokens: 8}}},
		Authorizer: &authorizerStub{},
		Sender:     sender,
	}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: eventID, MsgID: 2002, TopicSeq: 1, Topic: topic, SenderID: actorID, Content: "hello agent"}
	if err := h.HandleResolved(ctx, ev, ResolvedAgent{ID: agentID, BotID: botID, Version: 1, Instruction: "be helpful", Model: port.ModelEndpoint{BaseURL: "https://fixture.invalid/v1", APIKey: "fixture-key", Model: "deepseek-chat"}}, run, session, snapshot, turns); err != nil {
		t.Fatalf("HandleResolved: %v", err)
	}
	if len(sender.sent) != 1 || sender.sent[0] != "hi there" {
		t.Fatalf("reply not sent: %v", sender.sent)
	}
	row := findRunByEvent(t, store, agentID, eventID)
	if row.Status != domain.RunCompleted || row.ReplyMsgID != 5150 {
		t.Fatalf("unexpected run state: %+v", row)
	}
	got := turnsForRun(t, store, row.ID, agentID, actorID, topic)
	if len(got) != 1 || got[0].Output != "hi there" || got[0].ReplyMsgID != 5150 {
		t.Fatalf("unexpected turns: %+v", got)
	}
}

// captureSink records emitted run events for assertions.
type captureSink struct{ events []realtime.RunEvent }

func (s *captureSink) Publish(_ context.Context, event realtime.RunEvent, _ []int64) error {
	s.events = append(s.events, event)
	return nil
}

// flakyReplySender fails the first len(failures) calls, then succeeds.
type flakyReplySender struct {
	calls     int
	clientIDs []string
	failures  []error
	receiptID int64
}

func (s *flakyReplySender) Send(context.Context, string, string, string) error { return nil }
func (s *flakyReplySender) SendCard(context.Context, string, string, string) (int64, error) {
	return 1, nil
}
func (s *flakyReplySender) SendReply(_ context.Context, _, _, clientID string) (int64, error) {
	s.clientIDs = append(s.clientIDs, clientID)
	s.calls++
	if s.calls <= len(s.failures) {
		return 0, s.failures[s.calls-1]
	}
	return s.receiptID, nil
}

func TestFinalizeRetriesTransientReplySend(t *testing.T) {
	store := &fakeRunStore{}
	transient := messaging.Transient(errors.New("gateway 503"))
	sender := &flakyReplySender{
		failures:  []error{transient, transient},
		receiptID: 77,
	}
	h := &Harness{Store: store, Sender: sender}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-reply-retry", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	run := &domain.AgentRun{ID: 12, AttemptID: "attempt-1", SessionID: 22, EventID: ev.EventID, ActorUserID: 1, Topic: ev.Topic}
	if err := h.finalize(context.Background(), ev, ResolvedAgent{ID: 7, BotID: 2, Version: 1}, run, port.Result{Text: "ok"}); err != nil {
		t.Fatalf("transient reply failure must be retried: %v", err)
	}
	if sender.calls != 3 {
		t.Fatalf("SendReply calls = %d, want 3", sender.calls)
	}
	wantClientID := stableClientID(ev.EventID, 7)
	for i, got := range sender.clientIDs {
		if got != wantClientID {
			t.Fatalf("attempt %d client id = %q, want %q", i, got, wantClientID)
		}
	}
	if store.completeCalls != 1 || store.values["status"] != domain.RunCompleted {
		t.Fatalf("run not completed after retry: calls=%d values=%v", store.completeCalls, store.values)
	}
}

func TestFinalizeDoesNotRetryPermanentReplyFailure(t *testing.T) {
	store := &fakeRunStore{}
	sender := &flakyReplySender{failures: []error{errors.New("send reply status 400 Bad Request")}}
	h := &Harness{Store: store, Sender: sender}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-reply-permanent", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	run := &domain.AgentRun{ID: 13, AttemptID: "attempt-1", SessionID: 22, EventID: ev.EventID, ActorUserID: 1, Topic: ev.Topic}
	if err := h.finalize(context.Background(), ev, ResolvedAgent{ID: 7, BotID: 2, Version: 1}, run, port.Result{Text: "ok"}); err == nil {
		t.Fatal("permanent reply failure must be returned")
	}
	if sender.calls != 1 {
		t.Fatalf("SendReply calls = %d, want 1 (no retry for 4xx)", sender.calls)
	}
	if store.completeCalls != 0 {
		t.Fatalf("permanent failure must not commit the run: calls=%d", store.completeCalls)
	}
}

func TestFinalizeExhaustedTransientReplyIsRetryable(t *testing.T) {
	store := &fakeRunStore{}
	failures := []error{
		messaging.Transient(errors.New("gateway 502")),
		messaging.Transient(errors.New("gateway 502")),
		messaging.Transient(errors.New("gateway 502")),
	}
	sender := &flakyReplySender{failures: failures}
	h := &Harness{Store: store, Sender: sender}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-reply-exhausted", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	run := &domain.AgentRun{ID: 14, AttemptID: "attempt-1", SessionID: 22, EventID: ev.EventID, ActorUserID: 1, Topic: ev.Topic}
	if err := h.finalize(context.Background(), ev, ResolvedAgent{ID: 7, BotID: 2, Version: 1}, run, port.Result{Text: "ok"}); err == nil {
		t.Fatal("exhausted transient reply failures must surface an error")
	}
	if sender.calls != 3 {
		t.Fatalf("SendReply calls = %d, want 3", sender.calls)
	}
	if len(store.failures) != 1 {
		t.Fatalf("FailRun calls = %d, want 1", len(store.failures))
	}
	if !store.failures[0].Retryable || store.failures[0].Class != string(port.ClassTransientInfra) {
		t.Fatalf("reply failure must be classified retryable transient: %+v", store.failures[0])
	}
}

func TestFinalizeCommitsReplyClientIDWithoutReceipt(t *testing.T) {
	store := &fakeRunStore{}
	sender := &recordingSender{}
	sink := &captureSink{}
	h := &Harness{Store: store, Sender: sender, Stream: sink}
	ev := messaging.MessageEvent{
		SchemaVersion: messaging.SchemaVersion, EventID: "evt-pending-receipt",
		MsgID: 33, Topic: "p2p_1_2", SenderID: 1, Content: "hi",
	}
	run := &domain.AgentRun{
		ID: 11, EventID: ev.EventID, ActorUserID: 1, Topic: ev.Topic,
		MsgID: ev.MsgID, AttemptID: "attempt-1", SessionID: 22,
	}
	agent := ResolvedAgent{ID: 7, BotID: 2, Version: 1, Model: port.ModelEndpoint{Model: "fake"}}
	if err := h.finalize(context.Background(), ev, agent, run, port.Result{Text: "ok"}); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	wantClientID := stableClientID(ev.EventID, agent.ID)
	if got := store.values["reply_client_msg_id"]; got != wantClientID {
		t.Fatalf("reply_client_msg_id = %v, want %q", got, wantClientID)
	}
	if got := store.values["reply_msg_id"]; got != int64(0) {
		t.Fatalf("reply_msg_id = %v, want 0", got)
	}
	if len(store.turns) != 1 || store.turns[0].ReplyMsgID != 0 {
		t.Fatalf("turn must keep reply_msg_id 0 until reconciliation: %+v", store.turns)
	}
	var completed *realtime.RunEvent
	for i := range sink.events {
		if sink.events[i].Type == realtime.RunCompleted {
			completed = &sink.events[i]
		}
	}
	if completed == nil {
		t.Fatal("RunCompleted event not emitted")
	}
	if completed.ClientMessageID != wantClientID || completed.ReplyMsgID != 0 {
		t.Fatalf("completed event = %+v, want client id %q and reply id 0", completed, wantClientID)
	}
}

// fakeRunStore stubs the harness persistence for retry tests: CompleteRun
// fails completeFails times before succeeding and records committed turns.
type fakeRunStore struct {
	completeCalls int
	completeFails int
	completeErr   error
	turns         []domain.AgentTurn
	values        map[string]interface{}
	failures      []domain.Failure
	failStatus    string
	current       *domain.AgentRun
	afterComplete *domain.AgentRun
}

func (f *fakeRunStore) GetRun(_ context.Context, id uint64) (*domain.AgentRun, error) {
	if f.afterComplete != nil && f.completeCalls > 0 {
		copied := *f.afterComplete
		if copied.ID == 0 {
			copied.ID = id
		}
		return &copied, nil
	}
	if f.current != nil {
		copied := *f.current
		if copied.ID == 0 {
			copied.ID = id
		}
		return &copied, nil
	}
	return &domain.AgentRun{ID: id, Status: domain.RunRunning, AttemptID: "attempt-1"}, nil
}
func (f *fakeRunStore) UpdateRunFenced(context.Context, uint64, string, map[string]interface{}) error {
	return nil
}
func (f *fakeRunStore) ListRunCitations(context.Context, uint64) ([]domain.AgentRunCitation, error) {
	return nil, nil
}
func (f *fakeRunStore) FailRun(_ context.Context, _ *domain.AgentRun, failure domain.Failure, _ int, _ map[string]interface{}) (string, error) {
	f.failures = append(f.failures, failure)
	if f.failStatus != "" {
		return f.failStatus, nil
	}
	return domain.RunFailed, nil
}
func (f *fakeRunStore) CreateApproval(_ context.Context, row *domain.AgentApproval) error {
	row.ID = 1
	return nil
}
func (f *fakeRunStore) ParkRunForApproval(_ context.Context, _ *domain.AgentRun, row *domain.AgentApproval, _ string) (*domain.AgentApproval, error) {
	if row.ID == 0 {
		row.ID = 1
	}
	return row, nil
}
func (f *fakeRunStore) CompleteRun(_ context.Context, _ *domain.AgentRun, turn *domain.AgentTurn, _ *domain.AgentContextSnapshot, values map[string]interface{}) error {
	f.completeCalls++
	if f.completeErr != nil {
		return f.completeErr
	}
	if f.completeCalls <= f.completeFails {
		return errors.New("transient commit failure")
	}
	f.values = values
	if turn != nil {
		f.turns = append(f.turns, *turn)
	}
	return nil
}

func TestHandleResolvedRetriesCompleteRun(t *testing.T) {
	store := &fakeRunStore{completeFails: 2}
	sender := &recordingSender{receiptID: 77}
	h := &Harness{Store: store, Runtime: stubRuntime{result: port.Result{Text: "ok"}}, Authorizer: &authorizerStub{}, Sender: sender}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-retry", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	run := &domain.AgentRun{ID: 11, AttemptID: "attempt-1", SessionID: 22, EventID: "evt-retry", ActorUserID: 1, Topic: "p2p_1_2"}
	if err := h.HandleResolved(context.Background(), ev, ResolvedAgent{ID: 7, BotID: 2, Version: 1}, run, &domain.AgentSession{ID: 22}, nil, nil); err != nil {
		t.Fatalf("transient CompleteRun failures must be retried: %v", err)
	}
	if store.completeCalls != 3 {
		t.Fatalf("expected 3 CompleteRun attempts, got %d", store.completeCalls)
	}
	if len(store.turns) != 1 || store.turns[0].ReplyMsgID != 77 {
		t.Fatalf("turn not committed after retries: %+v", store.turns)
	}
	if len(sender.sent) != 1 {
		t.Fatalf("reply must be sent exactly once: %v", sender.sent)
	}
}

func TestHandleResolvedCompleteRunExhaustsRetries(t *testing.T) {
	store := &fakeRunStore{completeFails: 99}
	h := &Harness{Store: store, Runtime: stubRuntime{result: port.Result{Text: "ok"}}, Authorizer: &authorizerStub{}, Sender: &recordingSender{}}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-giveup", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	run := &domain.AgentRun{ID: 11, AttemptID: "attempt-1", SessionID: 22, EventID: "evt-giveup", ActorUserID: 1, Topic: "p2p_1_2"}
	if err := h.HandleResolved(context.Background(), ev, ResolvedAgent{ID: 7, BotID: 2, Version: 1}, run, &domain.AgentSession{ID: 22}, nil, nil); err == nil {
		t.Fatal("expected error when CompleteRun keeps failing")
	}
	if store.completeCalls != 3 {
		t.Fatalf("expected exactly 3 attempts, got %d", store.completeCalls)
	}
	if len(store.turns) != 0 {
		t.Fatalf("no turn must be committed when CompleteRun never succeeds: %+v", store.turns)
	}
	if len(store.failures) != 1 || store.failures[0].Code != "completion_failed" {
		t.Fatalf("completion failure must be recorded once as completion_failed: %+v", store.failures)
	}
}

// TestFinalizeAmbiguousCommitReconcilesCompleted covers a commit whose reply
// reached the store but whose connection failed before the caller saw success.
// The durable row says completed with our client ID, so this must be treated as
// success and publish RunCompleted instead of a failure.
func TestFinalizeAmbiguousCommitReconcilesCompleted(t *testing.T) {
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-ambiguous-ok", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	clientID := stableClientID(ev.EventID, 7)
	store := &fakeRunStore{
		completeErr: domain.ErrRunState,
		afterComplete: &domain.AgentRun{
			Status: domain.RunCompleted, ReplyMsgID: 55, ReplyClientMsgID: clientID,
			InputTokens: 4, OutputTokens: 6,
		},
	}
	sender := &recordingSender{receiptID: 55}
	sink := &captureSink{}
	h := &Harness{Store: store, Sender: sender, Stream: sink}
	run := &domain.AgentRun{ID: 31, AttemptID: "attempt-1", SessionID: 22, EventID: ev.EventID, ActorUserID: 1, Topic: ev.Topic}
	if err := h.finalize(context.Background(), ev, ResolvedAgent{ID: 7, BotID: 2, Version: 1}, run, port.Result{Text: "ok"}); err != nil {
		t.Fatalf("committed completion must not fail: %v", err)
	}
	if store.completeCalls != 1 {
		t.Fatalf("committed completion was retried: calls=%d", store.completeCalls)
	}
	if len(store.failures) != 0 {
		t.Fatalf("committed completion was recorded as failure: %+v", store.failures)
	}
	var terminal []realtime.RunEvent
	for _, event := range sink.events {
		if event.Type == realtime.RunCompleted || event.Type == realtime.RunFailed || event.Type == realtime.RunCancelled {
			terminal = append(terminal, event)
		}
	}
	if len(terminal) != 1 || terminal[0].Type != realtime.RunCompleted {
		t.Fatalf("terminal events = %+v, want one RunCompleted", terminal)
	}
	if terminal[0].ReplyMsgID != 55 || terminal[0].ClientMessageID != clientID {
		t.Fatalf("completed event missing committed reply identity: %+v", terminal[0])
	}
}

// TestFinalizeAmbiguousCommitPublishesActualFailure covers the other side of
// the same ambiguity: the durable row is failed (for example cancelled or
// reclaimed), so no RunCompleted may be emitted.
func TestFinalizeAmbiguousCommitPublishesActualFailure(t *testing.T) {
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-ambiguous-fail", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	store := &fakeRunStore{
		completeErr:   domain.ErrRunState,
		afterComplete: &domain.AgentRun{Status: domain.RunFailed, ErrorCode: "access_denied", ErrorClass: "auth_denied"},
	}
	sink := &captureSink{}
	h := &Harness{Store: store, Sender: &recordingSender{receiptID: 55}, Stream: sink}
	run := &domain.AgentRun{ID: 32, AttemptID: "attempt-1", SessionID: 22, EventID: ev.EventID, ActorUserID: 1, Topic: ev.Topic}
	if err := h.finalize(context.Background(), ev, ResolvedAgent{ID: 7, BotID: 2, Version: 1}, run, port.Result{Text: "ok"}); err == nil {
		t.Fatal("a fenced-away failure must surface an error")
	}
	var terminal []realtime.RunEvent
	for _, event := range sink.events {
		if event.Type == realtime.RunCompleted || event.Type == realtime.RunFailed || event.Type == realtime.RunCancelled {
			terminal = append(terminal, event)
		}
	}
	if len(terminal) != 1 || terminal[0].Type != realtime.RunFailed || terminal[0].ErrorCode != "access_denied" {
		t.Fatalf("terminal events = %+v, want one RunFailed/access_denied", terminal)
	}
}

// TestHandleResolvedFailureEmitsOneTerminalEvent pins the failure path to the
// finalizer: persistence and the terminal event happen exactly once.
func TestHandleResolvedFailureEmitsOneTerminalEvent(t *testing.T) {
	store := &fakeRunStore{}
	sink := &captureSink{}
	h := &Harness{
		Store: store, Runtime: failingRuntime{err: errors.New("model exploded")},
		Authorizer: &authorizerStub{}, Sender: &recordingSender{}, Stream: sink, MaxAttempts: 1,
	}
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-one-terminal", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	run := &domain.AgentRun{ID: 33, AttemptID: "attempt-1", SessionID: 22, EventID: ev.EventID, ActorUserID: 1, Topic: ev.Topic}
	if err := h.HandleResolved(context.Background(), ev, ResolvedAgent{ID: 7, BotID: 2, Version: 1}, run, &domain.AgentSession{ID: 22}, nil, nil); err == nil {
		t.Fatal("expected runtime failure")
	}
	if len(store.failures) != 1 {
		t.Fatalf("FailRun calls = %d, want 1", len(store.failures))
	}
	var terminal []realtime.RunEvent
	for _, event := range sink.events {
		if event.Type == realtime.RunCompleted || event.Type == realtime.RunFailed || event.Type == realtime.RunCancelled {
			terminal = append(terminal, event)
		}
	}
	if len(terminal) != 1 || terminal[0].Type != realtime.RunFailed {
		t.Fatalf("terminal events = %+v, want exactly one RunFailed", terminal)
	}
}

// TestFinalizeRechecksFenceBeforeReply ensures a cancelled/reclaimed run never
// posts a visible reply, and publishes the actual terminal state once.
func TestFinalizeRechecksFenceBeforeReply(t *testing.T) {
	ev := messaging.MessageEvent{SchemaVersion: messaging.SchemaVersion, EventID: "evt-fence", MsgID: 1, Topic: "p2p_1_2", SenderID: 1, Content: "hi"}
	store := &fakeRunStore{current: &domain.AgentRun{Status: domain.RunCancelled, ErrorCode: "cancelled", AttemptID: ""}}
	sender := &recordingSender{receiptID: 1}
	sink := &captureSink{}
	h := &Harness{Store: store, Sender: sender, Stream: sink}
	run := &domain.AgentRun{ID: 34, AttemptID: "attempt-1", SessionID: 22, EventID: ev.EventID, ActorUserID: 1, Topic: ev.Topic}
	if err := h.finalize(context.Background(), ev, ResolvedAgent{ID: 7, BotID: 2, Version: 1}, run, port.Result{Text: "must not send"}); err == nil {
		t.Fatal("a run that lost its fence must not finalize")
	}
	if len(sender.sent) != 0 {
		t.Fatalf("reply sent for a stale run: %v", sender.sent)
	}
	if store.completeCalls != 0 {
		t.Fatalf("stale run committed %d times", store.completeCalls)
	}
	var terminal []realtime.RunEvent
	for _, event := range sink.events {
		if event.Type == realtime.RunCompleted || event.Type == realtime.RunFailed || event.Type == realtime.RunCancelled {
			terminal = append(terminal, event)
		}
	}
	if len(terminal) != 1 || terminal[0].Type != realtime.RunCancelled {
		t.Fatalf("terminal events = %+v, want one RunCancelled", terminal)
	}
}

func TestStableClientIDDeterministic(t *testing.T) {
	a := stableClientID("evt-1", 7)
	if a != stableClientID("evt-1", 7) {
		t.Fatal("stableClientID must be deterministic")
	}
	if a == stableClientID("evt-2", 7) || a == stableClientID("evt-1", 8) {
		t.Fatal("stableClientID must differ per event/agent")
	}
	if len(a) != len("agent-")+32 {
		t.Fatalf("unexpected client ID format: %q", a)
	}
}
