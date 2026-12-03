// Package skills adapts platform-published SKILL.md versions to the Eino
// skill middleware Backend interface. A backend instance only sees the
// bindings of one agent version; skill text is untrusted prompt content and
// never widens tool authorization.
package skills

import (
	"context"
	"errors"
	"fmt"

	"github.com/cloudwego/eino/adk/middlewares/skill"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
	"github.com/fyerfyer/nonoka-im/internal/agent/skillspec"
	"github.com/fyerfyer/nonoka-im/internal/agent/tools"
)

// Store is the subset of the platform store used here.
type Store interface {
	GetSkillByID(ctx context.Context, skillID uint64) (*domain.Skill, error)
	GetSkillVersion(ctx context.Context, skillID uint64, version int64) (*domain.SkillVersion, error)
}

// Backend lists and reads only the skills bound to one agent version.
type Backend struct {
	store    Store
	bindings []port.SkillBinding
}

func NewBackend(store Store, bindings []port.SkillBinding) *Backend {
	return &Backend{store: store, bindings: bindings}
}

func (b *Backend) List(ctx context.Context) ([]skill.FrontMatter, error) {
	result := make([]skill.FrontMatter, 0, len(b.bindings))
	for _, binding := range b.bindings {
		row, err := b.load(ctx, binding)
		if err != nil {
			return nil, err
		}
		fm, _, err := skillspec.Parse(row.Content)
		if err != nil {
			return nil, fmt.Errorf("skill %d/%d: %w", binding.SkillID, binding.Version, err)
		}
		result = append(result, toEinoFrontMatter(fm))
	}
	return result, nil
}

func (b *Backend) Get(ctx context.Context, name string) (skill.Skill, error) {
	for _, binding := range b.bindings {
		row, err := b.load(ctx, binding)
		if err != nil {
			return skill.Skill{}, err
		}
		fm, body, err := skillspec.Parse(row.Content)
		if err != nil {
			return skill.Skill{}, err
		}
		if fm.Name != name {
			continue
		}
		return skill.Skill{FrontMatter: toEinoFrontMatter(fm), Content: body}, nil
	}
	return skill.Skill{}, errors.New("skill not bound to this agent")
}

func (b *Backend) load(ctx context.Context, binding port.SkillBinding) (*domain.SkillVersion, error) {
	if binding.SkillID == 0 || binding.Version <= 0 {
		return nil, fmt.Errorf("invalid skill binding")
	}
	// Load the parent first: a missing/deleted skill must fail closed even if a
	// stale version row somehow survives. Version-only checks are not enough to
	// prove the skill is still visible and approved.
	skill, err := b.store.GetSkillByID(ctx, binding.SkillID)
	if err != nil {
		return nil, fmt.Errorf("skill %d is not available: %w", binding.SkillID, err)
	}
	row, err := b.store.GetSkillVersion(ctx, binding.SkillID, binding.Version)
	if err != nil {
		return nil, fmt.Errorf("skill %d version %d is not available: %w", binding.SkillID, binding.Version, err)
	}
	if binding.Checksum != "" && row.Checksum != binding.Checksum {
		return nil, fmt.Errorf("skill %d version %d checksum changed; republish the agent", binding.SkillID, binding.Version)
	}
	if row.Status != domain.SkillVersionPublished && row.Status != domain.SkillVersionDeprecated {
		return nil, fmt.Errorf("skill %d version %d is not published", binding.SkillID, binding.Version)
	}
	if row.ReviewStatus != domain.ReviewApproved {
		return nil, fmt.Errorf("skill %d version %d is not approved", binding.SkillID, binding.Version)
	}
	if err := authorizeSkill(ctx, skill); err != nil {
		return nil, err
	}
	return row, nil
}

// authorizeSkill enforces the runtime side of the skill visibility policy.
// Shared and public skills are usable only after platform approval. A private
// skill is usable only by its owner: the actor comes from the run context and
// is never supplied by the model. A missing actor or run context fails closed
// for private skills.
func authorizeSkill(ctx context.Context, skill *domain.Skill) error {
	switch skill.Visibility {
	case domain.VisibilityPrivate:
		run, ok := tools.GetRunContext(ctx)
		if !ok || run.ActorUserID <= 0 || run.ActorUserID != skill.OwnerUserID {
			return fmt.Errorf("skill %d is private", skill.ID)
		}
		if skill.ReviewStatus != domain.ReviewApproved {
			return fmt.Errorf("skill %d is not approved", skill.ID)
		}
		return nil
	case domain.VisibilityShared, domain.VisibilityPublic:
		if skill.ReviewStatus != domain.ReviewApproved {
			return fmt.Errorf("skill %d is not approved", skill.ID)
		}
		return nil
	default:
		return fmt.Errorf("skill %d has invalid visibility", skill.ID)
	}
}

func toEinoFrontMatter(fm skillspec.FrontMatter) skill.FrontMatter {
	// Execution modes are validated out at upload time; keep the runtime
	// defense-in-depth sanitization as well.
	return skill.FrontMatter{Name: fm.Name, Description: fm.Description}
}

// ParseFrontMatter is kept for compatibility with existing callers/tests.
func ParseFrontMatter(content string) (skill.FrontMatter, string) {
	fm, body, _ := skillspec.Parse(content)
	return toEinoFrontMatter(fm), body
}
