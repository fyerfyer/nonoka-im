package llm

import (
	"context"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/audit"
)

// Store is the persistence surface owned by this package. The platform data
// adapter implements it.
type Store interface {
	ListModels(ctx context.Context, includeDisabled bool) ([]domain.Model, error)
	GetModel(ctx context.Context, id uint64) (*domain.Model, error)
	GetModelByProviderKey(ctx context.Context, provider, modelKey string) (*domain.Model, error)
	CreateModel(ctx context.Context, model domain.Model) (*domain.Model, error)
	UpdateModel(ctx context.Context, id uint64, update domain.ModelUpdate) (*domain.Model, error)
	DeleteModel(ctx context.Context, id uint64) error
	ModelReferenceCount(ctx context.Context, id uint64) (int64, error)
}

// KeyResolver resolves a key_ref (normally an environment variable name) to a
// provider credential. It returns false when the reference is not configured.
// The value is never logged or returned by the management API.
type KeyResolver interface {
	Resolve(ref string) (string, bool)
}

// Authorizer is the narrow platform-admin check.
type Authorizer interface {
	CanManagePlatform(ctx context.Context, userID int64) error
	SetPlatformAdmin(ctx context.Context, userID int64, enabled bool) error
}

// ModelCacheInvalidator drops cached resolved endpoints after a catalog write.
type ModelCacheInvalidator interface {
	InvalidateModel(ctx context.Context)
}

type Service struct {
	Store  Store
	Authz  Authorizer
	Keys   KeyResolver
	Config Config
	Audit  *audit.Service
	Cache  ModelCacheInvalidator
}

func NewService(store Store, authz Authorizer, keys KeyResolver, cfg Config) *Service {
	if keys == nil {
		keys = EnvKeyResolver{}
	}
	if cfg.Seed.MaxTokensField == "" {
		cfg.Seed.MaxTokensField = domain.MaxTokensFieldMaxTokens
	}
	cfg.AllowedKeyRefs = normalizeAllowedKeyRefs(cfg.AllowedKeyRefs)
	return &Service{Store: store, Authz: authz, Keys: keys, Config: cfg}
}

func (s *Service) requireAdmin(ctx context.Context, userID int64) error {
	if s.Authz == nil {
		return ErrForbidden
	}
	if err := s.Authz.CanManagePlatform(ctx, userID); err != nil {
		return ErrForbidden
	}
	return nil
}

// EnsurePlatformAdmins grants the OpenFGA platform-admin relation to the
// configured operator IDs. It is idempotent and used at startup.
func (s *Service) EnsurePlatformAdmins(ctx context.Context, ids []int64) error {
	if s.Authz == nil {
		return nil
	}
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if err := s.Authz.SetPlatformAdmin(ctx, id, true); err != nil {
			return err
		}
	}
	return nil
}
