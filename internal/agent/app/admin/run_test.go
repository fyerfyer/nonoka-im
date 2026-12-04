package admin

import (
	"context"
	"errors"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

type runServiceStoreStub struct {
	Store
	run       *domain.AgentRun
	acted     string
	listed    []domain.AgentRun
	runSteps  []domain.AgentRunStep
	tools     []domain.ToolInvocation
	citations []domain.AgentRunCitation
}

func (s *runServiceStoreStub) GetRun(context.Context, uint64) (*domain.AgentRun, error) {
	if s.run == nil {
		return nil, errors.New("not found")
	}
	copied := *s.run
	return &copied, nil
}

func (s *runServiceStoreStub) ListRunSteps(context.Context, uint64) ([]domain.AgentRunStep, error) {
	return s.runSteps, nil
}

func (s *runServiceStoreStub) ListToolInvocations(context.Context, uint64) ([]domain.ToolInvocation, error) {
	return s.tools, nil
}

func (s *runServiceStoreStub) ListRunCitations(context.Context, uint64) ([]domain.AgentRunCitation, error) {
	return s.citations, nil
}

func (s *runServiceStoreStub) GetRunByReplyMsgID(context.Context, int64) (*domain.AgentRun, error) {
	if s.run == nil {
		return nil, errors.New("not found")
	}
	copied := *s.run
	return &copied, nil
}

func (s *runServiceStoreStub) GetRunByReplyClientMsgID(context.Context, string) (*domain.AgentRun, error) {
	if s.run == nil {
		return nil, errors.New("not found")
	}
	copied := *s.run
	return &copied, nil
}

func (s *runServiceStoreStub) SetRunAction(_ context.Context, _ uint64, action string, _ bool) error {
	s.acted = action
	return nil
}

func (s *runServiceStoreStub) ClaimTerminalEvent(context.Context, uint64) (bool, error) {
	return true, nil
}

func (s *runServiceStoreStub) MarkTerminalEventPublished(context.Context, uint64) error {
	return nil
}

func (s *runServiceStoreStub) ListRunsPage(context.Context, int64, int, int) ([]domain.AgentRun, int64, error) {
	return s.listed, int64(len(s.listed)), nil
}

type runServiceAuthzStub struct {
	Authorizer
	managePlatform bool
	manageAgent    bool
	ownAgent       bool
	topicAccess    bool
}

func (a *runServiceAuthzStub) CanManagePlatform(context.Context, int64) error {
	if a.managePlatform {
		return nil
	}
	return errors.New("denied")
}

func (a *runServiceAuthzStub) CanManageAgent(context.Context, int64, int64) error {
	if a.manageAgent {
		return nil
	}
	return errors.New("denied")
}

func (a *runServiceAuthzStub) CanOwnAgent(context.Context, int64, int64) error {
	if a.ownAgent {
		return nil
	}
	return errors.New("denied")
}

func (a *runServiceAuthzStub) CanAccessTopic(context.Context, int64, string) error {
	if a.topicAccess {
		return nil
	}
	return errors.New("denied")
}

func newRunServiceForTest(run *domain.AgentRun, az *runServiceAuthzStub) (*RunService, *runServiceStoreStub) {
	store := &runServiceStoreStub{run: run, listed: []domain.AgentRun{*run}}
	return NewRunService(store, az, nil, nil), store
}

func TestRunContentAccessPolicy(t *testing.T) {
	run := &domain.AgentRun{ID: 9, AgentID: 7, ActorUserID: 42, Topic: "p2p_42_7", Status: domain.RunCompleted}
	cases := []struct {
		name    string
		userID  int64
		authz   *runServiceAuthzStub
		allowed bool
	}{
		{name: "run actor", userID: 42, authz: &runServiceAuthzStub{}, allowed: true},
		{name: "agent owner", userID: 1, authz: &runServiceAuthzStub{ownAgent: true}, allowed: true},
		{name: "platform admin", userID: 2, authz: &runServiceAuthzStub{managePlatform: true}, allowed: true},
		// Editors can manage the agent (and list run metadata) but must not
		// read another user's prompts, tool output, citations or events.
		{name: "editor denied content", userID: 3, authz: &runServiceAuthzStub{manageAgent: true}, allowed: false},
		{name: "viewer denied content", userID: 4, authz: &runServiceAuthzStub{}, allowed: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, store := newRunServiceForTest(run, tc.authz)
			_, _, _, _, err := svc.Get(context.Background(), tc.userID, run.ID)
			if tc.allowed && err != nil {
				t.Fatalf("Get denied: %v", err)
			}
			if !tc.allowed && !errors.Is(err, ErrForbidden) {
				t.Fatalf("Get err = %v, want ErrForbidden", err)
			}

			_, err = svc.Events(context.Background(), tc.userID, run.ID, 0)
			if tc.allowed && err != nil {
				t.Fatalf("Events denied: %v", err)
			}
			if !tc.allowed && !errors.Is(err, ErrForbidden) {
				t.Fatalf("Events err = %v, want ErrForbidden", err)
			}

			err = svc.Act(context.Background(), tc.userID, run.ID, "cancel", false)
			if tc.allowed && err != nil {
				t.Fatalf("Act denied: %v", err)
			}
			if !tc.allowed && !errors.Is(err, ErrForbidden) {
				t.Fatalf("Act err = %v, want ErrForbidden", err)
			}
			if tc.allowed && store.acted != "cancel" {
				t.Fatalf("Act did not reach the store: %q", store.acted)
			}
			if !tc.allowed && store.acted != "" {
				t.Fatalf("denied Act reached the store: %q", store.acted)
			}
		})
	}
}

func TestRunCitationsAvailableToTopicMembers(t *testing.T) {
	run := &domain.AgentRun{ID: 9, AgentID: 7, ActorUserID: 42, Topic: "grp_1", Status: domain.RunCompleted}
	// A group member who is not the actor and does not manage the agent can
	// resolve citations for the reply they can already read, but still cannot
	// open the run detail or events.
	svc, _ := newRunServiceForTest(run, &runServiceAuthzStub{topicAccess: true})
	if _, _, err := svc.GetByReply(context.Background(), 7, 100, ""); err != nil {
		t.Fatalf("topic member citation lookup denied: %v", err)
	}
	if _, _, _, _, err := svc.Get(context.Background(), 7, run.ID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("topic member run detail err = %v, want ErrForbidden", err)
	}
	if _, err := svc.Events(context.Background(), 7, run.ID, 0); !errors.Is(err, ErrForbidden) {
		t.Fatalf("topic member events err = %v, want ErrForbidden", err)
	}
}

func TestRunListMetadataStillAvailableToEditors(t *testing.T) {
	run := &domain.AgentRun{ID: 9, AgentID: 7, ActorUserID: 42, Topic: "p2p_42_7", Status: domain.RunCompleted}
	svc, _ := newRunServiceForTest(run, &runServiceAuthzStub{manageAgent: true})
	runs, total, err := svc.List(context.Background(), 3, run.AgentID, 20, 0)
	if err != nil {
		t.Fatalf("editor run metadata list denied: %v", err)
	}
	if total != 1 || len(runs) != 1 {
		t.Fatalf("unexpected list: total=%d runs=%d", total, len(runs))
	}
}
