package admin

import (
	"context"
	"errors"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

type catalogStub struct {
	model domain.Model
	err   error
}

func (c catalogStub) Lookup(context.Context, int64) (*domain.Model, error) {
	if c.err != nil {
		return nil, c.err
	}
	m := c.model
	return &m, nil
}

func TestValidateInputUsesModelCatalog(t *testing.T) {
	svc := &AgentService{Models: catalogStub{
		model: domain.Model{ID: 2, ModelKey: "deepseek/deepseek-chat", Enabled: true, Curated: true, MaxOutputTokens: 8192},
	}}
	in := &Input{Name: "catalog-agent", Instruction: "be helpful", ModelID: 2, Tools: []string{"send_message", "get_group_members"}}
	if err := svc.validateInput(context.Background(), in); err != nil {
		t.Fatalf("catalog tools rejected: %v", err)
	}
	in.Tools = []string{"not_a_real_tool"}
	if err := svc.validateInput(context.Background(), in); err == nil {
		t.Fatal("unknown tool accepted; validation is still hardcoded")
	}
	in.Tools = nil
	in.ToolPolicies = map[string]string{"send_message": "sometimes"}
	if err := svc.validateInput(context.Background(), in); err == nil {
		t.Fatal("invalid tool policy accepted")
	}
}

type skillPlatformStub struct {
	PlatformStore
	skills   map[uint64]*domain.Skill
	versions map[uint64]*domain.SkillVersion
}

func (s *skillPlatformStub) GetSkillByID(_ context.Context, id uint64) (*domain.Skill, error) {
	skill, ok := s.skills[id]
	if !ok {
		return nil, domain.ErrSkillNotFound
	}
	copied := *skill
	return &copied, nil
}

func (s *skillPlatformStub) GetSkillVersion(_ context.Context, id uint64, version int64) (*domain.SkillVersion, error) {
	row, ok := s.versions[id]
	if !ok || row.Version != version {
		return nil, domain.ErrSkillVersionNotFound
	}
	copied := *row
	return &copied, nil
}

type editorStoreStub struct {
	Store
	agent   domain.Agent
	updated bool
}

func (s *editorStoreStub) GetAgent(context.Context, int64) (*domain.Agent, error) {
	copied := s.agent
	return &copied, nil
}

func (s *editorStoreStub) UpdateDraft(_ context.Context, _, _ int64, _ domain.AgentSpec, _ bool) (*domain.Agent, error) {
	s.updated = true
	copied := s.agent
	return &copied, nil
}

type managerAuthzStub struct{ Authorizer }

func (managerAuthzStub) CanManageAgent(context.Context, int64, int64) error { return nil }

func TestEditorCannotBindOwnersPrivateSkill(t *testing.T) {
	const ownerID, editorID = int64(7), int64(8)
	platform := &skillPlatformStub{
		skills: map[uint64]*domain.Skill{
			1: {ID: 1, OwnerUserID: ownerID, Slug: "private", Visibility: domain.VisibilityPrivate, ReviewStatus: domain.ReviewApproved},
		},
		versions: map[uint64]*domain.SkillVersion{
			1: {SkillID: 1, Version: 1, Status: domain.SkillVersionPublished, ReviewStatus: domain.ReviewApproved},
		},
	}
	store := &editorStoreStub{agent: domain.Agent{ID: 99, OwnerUserID: ownerID, DraftRevision: 1}}
	svc := &AgentService{
		Store: store, Platform: platform,
		Models: catalogStub{model: domain.Model{ID: 2, ModelKey: "test-model", Enabled: true, Curated: true}},
		Authz:  managerAuthzStub{},
	}
	input := Input{
		Name: "editor-agent", Instruction: "be helpful", ModelID: 2, Revision: 1,
		Skills: []SkillBindingInput{{SkillID: 1, Version: 1}},
	}
	if _, err := svc.UpdateDraft(context.Background(), editorID, 99, input); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("editor bound owner private skill: %v", err)
	}
	if store.updated {
		t.Fatal("draft was updated despite the rejected private skill")
	}
	if _, err := svc.UpdateDraft(context.Background(), ownerID, 99, input); err != nil {
		t.Fatalf("owner could not bind own private skill: %v", err)
	}
	if !store.updated {
		t.Fatal("valid owner draft update was not persisted")
	}
}
