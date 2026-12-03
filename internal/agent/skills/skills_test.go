package skills

import (
	"context"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
	"github.com/fyerfyer/nonoka-im/internal/agent/tools"
)

type fakeStore struct {
	skills  map[uint64]*domain.Skill
	rows    map[uint64]*domain.SkillVersion
	deleted map[uint64]bool
}

func (f *fakeStore) GetSkillByID(_ context.Context, skillID uint64) (*domain.Skill, error) {
	if f.deleted[skillID] {
		return nil, domain.ErrSkillNotFound
	}
	row, ok := f.skills[skillID]
	if !ok {
		return nil, domain.ErrSkillNotFound
	}
	return row, nil
}

func (f *fakeStore) GetSkillVersion(_ context.Context, skillID uint64, version int64) (*domain.SkillVersion, error) {
	if f.deleted[skillID] {
		return nil, domain.ErrSkillVersionNotFound
	}
	row, ok := f.rows[skillID]
	if !ok || row.Version != version {
		return nil, domain.ErrSkillVersionNotFound
	}
	return row, nil
}

func skillContext(actorID int64) context.Context {
	return tools.WithRunContext(context.Background(), tools.RunContext{ActorUserID: actorID, AgentID: 9})
}

func sharedSkill(id uint64) *domain.Skill {
	return &domain.Skill{
		ID: id, OwnerUserID: 7, Slug: "summarizer", Visibility: domain.VisibilityShared,
		ReviewStatus: domain.ReviewApproved,
	}
}

func privateSkill(id uint64) *domain.Skill {
	return &domain.Skill{
		ID: id, OwnerUserID: 7, Slug: "private-summarizer", Visibility: domain.VisibilityPrivate,
		ReviewStatus: domain.ReviewApproved,
	}
}

func publishedVersion(skillID uint64, version int64, content string) *domain.SkillVersion {
	return &domain.SkillVersion{
		SkillID: skillID, Version: version, Content: content,
		Status: domain.SkillVersionPublished, ReviewStatus: domain.ReviewApproved,
	}
}

func TestBackendListsAndReadsOnlyBoundSkills(t *testing.T) {
	store := &fakeStore{
		skills: map[uint64]*domain.Skill{1: sharedSkill(1), 2: sharedSkill(2)},
		rows: map[uint64]*domain.SkillVersion{
			1: publishedVersion(1, 2, "---\nname: summarizer\ndescription: Summarize long threads\n---\nUse bullet points."),
			2: {
				SkillID: 2, Version: 1, Content: "---\nname: ghost\ndescription: Hidden\n---\nHidden.",
				Status: domain.SkillVersionDeprecated, ReviewStatus: domain.ReviewApproved,
			},
		},
	}
	backend := NewBackend(store, []port.SkillBinding{{SkillID: 1, Version: 2, Name: "summarizer"}, {SkillID: 2, Version: 1, Name: "ghost"}})
	ctx := skillContext(7)

	listed, err := backend.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 2 || listed[0].Name != "summarizer" || listed[0].Description != "Summarize long threads" {
		t.Fatalf("unexpected list: %+v", listed)
	}
	skill, err := backend.Get(ctx, "summarizer")
	if err != nil {
		t.Fatal(err)
	}
	if skill.Content != "Use bullet points." {
		t.Fatalf("body not stripped: %q", skill.Content)
	}
	if _, err := backend.Get(ctx, "absent"); err == nil {
		t.Fatalf("unbound skill readable")
	}
}

func TestBackendRejectsChecksumMismatch(t *testing.T) {
	store := &fakeStore{
		skills: map[uint64]*domain.Skill{1: sharedSkill(1)},
		rows: map[uint64]*domain.SkillVersion{
			1: {
				SkillID: 1, Version: 1, Content: "---\nname: s\ndescription: d\n---\nbody",
				Checksum: "new", Status: domain.SkillVersionPublished, ReviewStatus: domain.ReviewApproved,
			},
		},
	}
	backend := NewBackend(store, []port.SkillBinding{{SkillID: 1, Version: 1, Checksum: "old"}})
	if _, err := backend.List(skillContext(7)); err == nil {
		t.Fatal("checksum mismatch accepted")
	}
}

func TestRejectedSharedSkillStopsPublishedAgent(t *testing.T) {
	skill := sharedSkill(1)
	skill.ReviewStatus = domain.ReviewRejected
	store := &fakeStore{
		skills: map[uint64]*domain.Skill{1: skill},
		rows: map[uint64]*domain.SkillVersion{
			1: publishedVersion(1, 1, "---\nname: summarizer\ndescription: d\n---\nbody"),
		},
	}
	backend := NewBackend(store, []port.SkillBinding{{SkillID: 1, Version: 1}})
	if _, err := backend.List(skillContext(7)); err == nil {
		t.Fatal("rejected shared skill still ran for a published agent")
	}
}

func TestRejectedSkillVersionStopsPublishedAgent(t *testing.T) {
	version := publishedVersion(1, 1, "---\nname: summarizer\ndescription: d\n---\nbody")
	version.ReviewStatus = domain.ReviewRejected
	store := &fakeStore{
		skills: map[uint64]*domain.Skill{1: sharedSkill(1)},
		rows:   map[uint64]*domain.SkillVersion{1: version},
	}
	backend := NewBackend(store, []port.SkillBinding{{SkillID: 1, Version: 1}})
	if _, err := backend.Get(skillContext(7), "summarizer"); err == nil {
		t.Fatal("rejected shared skill version still ran")
	}
}

func TestPrivateSkillRequiresOwningActor(t *testing.T) {
	store := &fakeStore{
		skills: map[uint64]*domain.Skill{1: privateSkill(1)},
		rows: map[uint64]*domain.SkillVersion{
			1: publishedVersion(1, 1, "---\nname: private-summarizer\ndescription: d\n---\nbody"),
		},
	}
	backend := NewBackend(store, []port.SkillBinding{{SkillID: 1, Version: 1}})

	if _, err := backend.List(skillContext(7)); err != nil {
		t.Fatalf("owner denied private skill: %v", err)
	}
	if _, err := backend.List(skillContext(8)); err == nil {
		t.Fatal("non-owner read a private skill")
	}
	if _, err := backend.List(context.Background()); err == nil {
		t.Fatal("missing run context read a private skill")
	}
	if _, err := backend.List(skillContext(0)); err == nil {
		t.Fatal("actor zero read a private skill")
	}
}

func TestDeletedSkillCannotRun(t *testing.T) {
	store := &fakeStore{
		skills:  map[uint64]*domain.Skill{1: sharedSkill(1)},
		rows:    map[uint64]*domain.SkillVersion{1: publishedVersion(1, 1, "---\nname: s\ndescription: d\n---\nbody")},
		deleted: map[uint64]bool{1: true},
	}
	backend := NewBackend(store, []port.SkillBinding{{SkillID: 1, Version: 1}})
	if _, err := backend.List(skillContext(7)); err == nil {
		t.Fatal("deleted skill still ran")
	}
}

func TestParseFrontMatterHandlesYAMLValues(t *testing.T) {
	content := "---\nname: quoted\ndescription: \"Use a: b, then c\"\n---\nBody line."
	fm, body := ParseFrontMatter(content)
	if fm.Name != "quoted" || fm.Description != "Use a: b, then c" {
		t.Fatalf("yaml values not parsed: %+v", fm)
	}
	if body != "Body line." {
		t.Fatalf("body not stripped: %q", body)
	}
}

func TestParseFrontMatterWithoutMarker(t *testing.T) {
	fm, body := ParseFrontMatter("plain instructions")
	if fm.Name != "" || body != "plain instructions" {
		t.Fatalf("unexpected parse: %+v %q", fm, body)
	}
}
