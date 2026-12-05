package llm

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/audit"
)

// Catalog returns the local curated model catalog. Non-admin callers only see
// enabled, curated models.
func (s *Service) Catalog(ctx context.Context, userID int64) ([]domain.Model, bool, error) {
	admin := s.Authz != nil && s.Authz.CanManagePlatform(ctx, userID) == nil
	models, err := s.Store.ListModels(ctx, admin)
	if err != nil {
		return nil, admin, err
	}
	if !admin {
		filtered := models[:0]
		for _, m := range models {
			if m.Enabled && m.Curated {
				filtered = append(filtered, m)
			}
		}
		models = filtered
	}
	return models, admin, nil
}

// Lookup validates one model reference for agent draft/publish.
func (s *Service) Lookup(ctx context.Context, modelID int64) (*domain.Model, error) {
	if modelID <= 0 {
		return nil, fmt.Errorf("%w: model is required", ErrInvalidInput)
	}
	model, err := s.Store.GetModel(ctx, uint64(modelID))
	if err != nil {
		return nil, err
	}
	return model, nil
}

// Bootstrap creates or repairs the first-run catalog entry and returns the
// model that should seed the default agent. It is idempotent across replicas.
func (s *Service) Bootstrap(ctx context.Context) (*domain.Model, error) {
	seed := s.Config.Seed
	seed.Provider = normalizeProvider(seed.Provider)
	seed.ModelKey = strings.TrimSpace(seed.ModelKey)
	if !seed.Enabled {
		models, err := s.Store.ListModels(ctx, true)
		if err != nil {
			return nil, err
		}
		return firstUsableModel(models), nil
	}
	if seed.Provider == "" || seed.ModelKey == "" {
		return nil, fmt.Errorf("%w: bootstrap provider and model are required", ErrInvalidInput)
	}
	if err := s.validateKeyRef(seed.KeyRef); err != nil {
		return nil, err
	}

	seedModel, err := s.Store.GetModelByProviderKey(ctx, seed.Provider, seed.ModelKey)
	if errors.Is(err, domain.ErrModelNotFound) {
		seedModel = nil
	} else if err != nil {
		return nil, err
	}
	if seedModel == nil {
		created, cerr := s.createSeedModel(ctx, seed)
		if errors.Is(cerr, domain.ErrModelExists) {
			existing, gerr := s.Store.GetModelByProviderKey(ctx, seed.Provider, seed.ModelKey)
			if gerr != nil {
				return nil, gerr
			}
			seedModel = existing
		} else if cerr != nil {
			return nil, cerr
		} else {
			seedModel = created
		}
	} else if seedModel.BaseURL == "" && seed.BaseURL != "" {
		// Repair a legacy row migrated without a direct endpoint.
		maxTokensField := seed.MaxTokensField
		reasoningEffort := seed.ReasoningEffort
		repaired, uerr := s.Store.UpdateModel(ctx, seedModel.ID, domain.ModelUpdate{
			BaseURL:         &seed.BaseURL,
			KeyRef:          &seed.KeyRef,
			MaxTokensField:  &maxTokensField,
			ReasoningEffort: &reasoningEffort,
		})
		if uerr != nil {
			return nil, uerr
		}
		seedModel = repaired
	}

	models, err := s.Store.ListModels(ctx, true)
	if err != nil {
		return nil, err
	}
	if usable := firstUsableModel(models); usable != nil {
		return usable, nil
	}
	if seedModel == nil {
		return nil, nil
	}
	enabled, curated := true, true
	updated, err := s.Store.UpdateModel(ctx, seedModel.ID, domain.ModelUpdate{
		Enabled: &enabled, Curated: &curated,
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func (s *Service) createSeedModel(ctx context.Context, seed SeedConfig) (*domain.Model, error) {
	model := domain.Model{
		ModelKey: seed.ModelKey, Provider: seed.Provider,
		BaseURL: seed.BaseURL, KeyRef: seed.KeyRef,
		MaxTokensField: seed.MaxTokensField, ReasoningEffort: seed.ReasoningEffort,
		DisplayName: seed.DisplayName, ContextWindow: seed.ContextWindow,
		MaxOutputTokens: seed.MaxOutputTokens,
		SupportsTools:   seed.SupportsTools, SupportsVision: seed.SupportsVision,
		InputPricePerMTok: seed.InputPricePerMTok, OutputPricePerMTok: seed.OutputPricePerMTok,
		InputCacheReadPricePerMTok: seed.InputCacheReadPricePerMTok,
		Enabled:                    true, Curated: true,
	}
	normalized, err := s.normalizeModel(model)
	if err != nil {
		return nil, err
	}
	return s.Store.CreateModel(ctx, normalized)
}

func firstUsableModel(models []domain.Model) *domain.Model {
	for i := range models {
		if models[i].Enabled && models[i].Curated {
			return &models[i]
		}
	}
	return nil
}

// CreateModel creates a catalog entry. Admin-only.
func (s *Service) CreateModel(ctx context.Context, userID int64, in domain.ModelInput) (*domain.Model, error) {
	if err := s.requireAdmin(ctx, userID); err != nil {
		return nil, err
	}
	model, err := s.normalizeModel(domain.Model{
		ModelKey: in.ModelKey, Provider: in.Provider,
		BaseURL: in.BaseURL, KeyRef: in.KeyRef,
		MaxTokensField: in.MaxTokensField, ReasoningEffort: in.ReasoningEffort,
		DisplayName: in.DisplayName, Icon: in.Icon,
		ContextWindow: in.ContextWindow, MaxOutputTokens: in.MaxOutputTokens,
		SupportsTools: in.SupportsTools, SupportsVision: in.SupportsVision,
		SupportsReasoning: in.SupportsReasoning,
		InputPricePerMTok: in.InputPricePerMTok, OutputPricePerMTok: in.OutputPricePerMTok,
		InputCacheReadPricePerMTok: in.InputCacheReadPricePerMTok,
		Enabled:                    in.Enabled, Curated: in.Curated,
		Recommended: in.Recommended, SortOrder: in.SortOrder,
	})
	if err != nil {
		return nil, err
	}
	created, err := s.Store.CreateModel(ctx, model)
	if err != nil {
		return nil, err
	}
	if s.Audit != nil {
		if err := s.Audit.RecordOrEnqueue(ctx, audit.Event{
			ActorUserID: userID, Action: "model.create", ResourceType: "model",
			ResourceID: fmt.Sprintf("%d", created.ID), After: modelAuditFields(created),
		}); err != nil {
			return nil, err
		}
	}
	s.invalidateModel(ctx)
	return created, nil
}

// UpdateModel edits a catalog entry. Admin-only.
func (s *Service) UpdateModel(ctx context.Context, userID int64, id uint64, update domain.ModelUpdate) (*domain.Model, error) {
	if err := s.requireAdmin(ctx, userID); err != nil {
		return nil, err
	}
	before, err := s.Store.GetModel(ctx, id)
	if err != nil {
		return nil, err
	}
	normalized, err := normalizeUpdate(update)
	if err != nil {
		return nil, err
	}
	// Validate the final row, not just the patch, so a partial update cannot
	// leave an invalid catalog entry. Persist the normalized merged row so
	// defaults (empty max_tokens_field, zero max_output_tokens, blank display
	// name) are stored consistently instead of only validated in memory.
	merged, err := s.normalizeModel(applyUpdate(*before, normalized))
	if err != nil {
		return nil, err
	}
	after, err := s.Store.UpdateModel(ctx, id, modelUpdateFrom(merged))
	if err != nil {
		return nil, err
	}
	if s.Audit != nil {
		if err := s.Audit.RecordOrEnqueue(ctx, audit.Event{
			ActorUserID: userID, Action: "model.update", ResourceType: "model",
			ResourceID: fmt.Sprintf("%d", id),
			Before:     modelAuditFields(before), After: modelAuditFields(after),
		}); err != nil {
			return nil, err
		}
	}
	s.invalidateModel(ctx)
	return after, nil
}

// DeleteModel removes an unreferenced catalog entry. Admin-only.
func (s *Service) DeleteModel(ctx context.Context, userID int64, id uint64) error {
	if err := s.requireAdmin(ctx, userID); err != nil {
		return err
	}
	before, err := s.Store.GetModel(ctx, id)
	if err != nil {
		return err
	}
	count, err := s.Store.ModelReferenceCount(ctx, id)
	if err != nil {
		return err
	}
	if count > 0 {
		return fmt.Errorf("%w: %d agent or version references", ErrModelInUse, count)
	}
	if err := s.Store.DeleteModel(ctx, id); err != nil {
		return err
	}
	if s.Audit != nil {
		if err := s.Audit.RecordOrEnqueue(ctx, audit.Event{
			ActorUserID: userID, Action: "model.delete", ResourceType: "model",
			ResourceID: fmt.Sprintf("%d", id), Before: modelAuditFields(before),
		}); err != nil {
			return err
		}
	}
	s.invalidateModel(ctx)
	return nil
}

func (s *Service) invalidateModel(ctx context.Context) {
	if s.Cache != nil {
		s.Cache.InvalidateModel(ctx)
	}
}

var keyRefPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func normalizeAllowedKeyRefs(refs []string) []string {
	seen := make(map[string]bool, len(refs))
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		ref = strings.TrimSpace(ref)
		if ref == "" || !keyRefPattern.MatchString(ref) || seen[ref] {
			continue
		}
		seen[ref] = true
		out = append(out, ref)
	}
	if len(out) == 0 {
		return append([]string(nil), DefaultAllowedKeyRefs...)
	}
	return out
}

func (s *Service) allowedKeyRefs() []string {
	if s != nil && len(s.Config.AllowedKeyRefs) > 0 {
		return normalizeAllowedKeyRefs(s.Config.AllowedKeyRefs)
	}
	return normalizeAllowedKeyRefs(nil)
}

// validateKeyRef enforces the provider-key allowlist. It is called for catalog
// writes, bootstrap and runtime resolution so neither a newly edited row nor a
// legacy row can exfiltrate an unrelated process secret.
func (s *Service) validateKeyRef(ref string) error {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return nil
	}
	if !keyRefPattern.MatchString(ref) {
		return fmt.Errorf("%w: key_ref must be an environment variable name", ErrInvalidInput)
	}
	for _, allowed := range s.allowedKeyRefs() {
		if allowed == ref {
			return nil
		}
	}
	return fmt.Errorf("%w: key_ref %q is not in LLM_ALLOWED_KEY_REFS", ErrInvalidInput, ref)
}

func (s *Service) normalizeModel(model domain.Model) (domain.Model, error) {
	model.ModelKey = strings.TrimSpace(model.ModelKey)
	model.Provider = normalizeProvider(model.Provider)
	model.BaseURL = strings.TrimRight(strings.TrimSpace(model.BaseURL), "/")
	model.KeyRef = strings.TrimSpace(model.KeyRef)
	model.MaxTokensField = strings.TrimSpace(model.MaxTokensField)
	model.ReasoningEffort = strings.ToLower(strings.TrimSpace(model.ReasoningEffort))
	model.DisplayName = strings.TrimSpace(model.DisplayName)
	model.Icon = strings.TrimSpace(model.Icon)

	if model.ModelKey == "" || len(model.ModelKey) > 200 {
		return model, fmt.Errorf("%w: model_key is required (max 200 chars)", ErrInvalidInput)
	}
	if model.Provider == "" || len(model.Provider) > 64 {
		return model, fmt.Errorf("%w: provider is required (max 64 chars)", ErrInvalidInput)
	}
	if model.BaseURL == "" {
		return model, fmt.Errorf("%w: base_url is required", ErrInvalidInput)
	}
	parsed, err := url.Parse(model.BaseURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return model, fmt.Errorf("%w: base_url must be an http(s) URL", ErrInvalidInput)
	}
	if err := s.validateKeyRef(model.KeyRef); err != nil {
		return model, err
	}
	if model.MaxTokensField == "" {
		model.MaxTokensField = domain.MaxTokensFieldMaxTokens
	}
	if !supportedMaxTokensField(model.MaxTokensField) {
		return model, fmt.Errorf("%w: max_tokens_field must be max_tokens or max_completion_tokens", ErrInvalidInput)
	}
	if !supportedReasoningEffort(model.ReasoningEffort) {
		return model, fmt.Errorf("%w: unsupported reasoning_effort", ErrInvalidInput)
	}
	if model.ContextWindow < 0 {
		return model, fmt.Errorf("%w: context_window must be non-negative", ErrInvalidInput)
	}
	if model.MaxOutputTokens <= 0 {
		model.MaxOutputTokens = 4096
	}
	if len(model.DisplayName) > 200 {
		return model, fmt.Errorf("%w: display_name is too long", ErrInvalidInput)
	}
	if model.DisplayName == "" {
		model.DisplayName = model.ModelKey
	}
	if model.InputPricePerMTok < 0 || model.OutputPricePerMTok < 0 || model.InputCacheReadPricePerMTok < 0 {
		return model, fmt.Errorf("%w: prices must be non-negative", ErrInvalidInput)
	}
	return model, nil
}

func normalizeUpdate(update domain.ModelUpdate) (domain.ModelUpdate, error) {
	if update.ModelKey != nil {
		v := strings.TrimSpace(*update.ModelKey)
		update.ModelKey = &v
	}
	if update.Provider != nil {
		v := normalizeProvider(*update.Provider)
		update.Provider = &v
	}
	if update.BaseURL != nil {
		v := strings.TrimRight(strings.TrimSpace(*update.BaseURL), "/")
		update.BaseURL = &v
	}
	if update.KeyRef != nil {
		v := strings.TrimSpace(*update.KeyRef)
		update.KeyRef = &v
	}
	if update.MaxTokensField != nil {
		v := strings.TrimSpace(*update.MaxTokensField)
		update.MaxTokensField = &v
	}
	if update.ReasoningEffort != nil {
		v := strings.ToLower(strings.TrimSpace(*update.ReasoningEffort))
		update.ReasoningEffort = &v
	}
	if update.DisplayName != nil {
		v := strings.TrimSpace(*update.DisplayName)
		update.DisplayName = &v
	}
	if update.Icon != nil {
		v := strings.TrimSpace(*update.Icon)
		update.Icon = &v
	}
	return update, nil
}

func modelUpdateFrom(m domain.Model) domain.ModelUpdate {
	return domain.ModelUpdate{
		ModelKey: &m.ModelKey, Provider: &m.Provider,
		BaseURL: &m.BaseURL, KeyRef: &m.KeyRef,
		MaxTokensField: &m.MaxTokensField, ReasoningEffort: &m.ReasoningEffort,
		DisplayName: &m.DisplayName, Icon: &m.Icon,
		ContextWindow: &m.ContextWindow, MaxOutputTokens: &m.MaxOutputTokens,
		SupportsTools: &m.SupportsTools, SupportsVision: &m.SupportsVision,
		SupportsReasoning: &m.SupportsReasoning,
		InputPricePerMTok: &m.InputPricePerMTok, OutputPricePerMTok: &m.OutputPricePerMTok,
		InputCacheReadPricePerMTok: &m.InputCacheReadPricePerMTok,
		Enabled:                    &m.Enabled, Curated: &m.Curated, Recommended: &m.Recommended,
		SortOrder: &m.SortOrder,
	}
}

func applyUpdate(m domain.Model, update domain.ModelUpdate) domain.Model {
	if update.ModelKey != nil {
		m.ModelKey = *update.ModelKey
	}
	if update.Provider != nil {
		m.Provider = *update.Provider
	}
	if update.BaseURL != nil {
		m.BaseURL = *update.BaseURL
	}
	if update.KeyRef != nil {
		m.KeyRef = *update.KeyRef
	}
	if update.MaxTokensField != nil {
		m.MaxTokensField = *update.MaxTokensField
	}
	if update.ReasoningEffort != nil {
		m.ReasoningEffort = *update.ReasoningEffort
	}
	if update.DisplayName != nil {
		m.DisplayName = *update.DisplayName
	}
	if update.Icon != nil {
		m.Icon = *update.Icon
	}
	if update.ContextWindow != nil {
		m.ContextWindow = *update.ContextWindow
	}
	if update.MaxOutputTokens != nil {
		m.MaxOutputTokens = *update.MaxOutputTokens
	}
	if update.SupportsTools != nil {
		m.SupportsTools = *update.SupportsTools
	}
	if update.SupportsVision != nil {
		m.SupportsVision = *update.SupportsVision
	}
	if update.SupportsReasoning != nil {
		m.SupportsReasoning = *update.SupportsReasoning
	}
	if update.InputPricePerMTok != nil {
		m.InputPricePerMTok = *update.InputPricePerMTok
	}
	if update.OutputPricePerMTok != nil {
		m.OutputPricePerMTok = *update.OutputPricePerMTok
	}
	if update.InputCacheReadPricePerMTok != nil {
		m.InputCacheReadPricePerMTok = *update.InputCacheReadPricePerMTok
	}
	if update.Enabled != nil {
		m.Enabled = *update.Enabled
	}
	if update.Curated != nil {
		m.Curated = *update.Curated
	}
	if update.Recommended != nil {
		m.Recommended = *update.Recommended
	}
	if update.SortOrder != nil {
		m.SortOrder = *update.SortOrder
	}
	return m
}

func modelAuditFields(m *domain.Model) map[string]any {
	if m == nil {
		return nil
	}
	return map[string]any{
		"modelKey": m.ModelKey, "provider": m.Provider,
		"baseUrl": m.BaseURL, "keyRef": m.KeyRef,
		"displayName": m.DisplayName, "enabled": m.Enabled, "curated": m.Curated,
		"recommended": m.Recommended, "supportsVision": m.SupportsVision,
		"supportsTools": m.SupportsTools, "maxTokensField": m.MaxTokensField,
		"reasoningEffort": m.ReasoningEffort,
	}
}

// resolveKey returns the provider credential for a catalog row. An empty
// key_ref is valid for local OpenAI-compatible servers that ignore the key.
func (s *Service) resolveKey(ref string) (string, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", nil
	}
	if err := s.validateKeyRef(ref); err != nil {
		return "", err
	}
	if s.Keys == nil {
		return "", fmt.Errorf("%w: key resolver unavailable", ErrInvalidInput)
	}
	value, ok := s.Keys.Resolve(ref)
	if !ok || strings.TrimSpace(value) == "" {
		if s.Config.AllowMissingKey {
			return "", nil
		}
		return "", fmt.Errorf("%w: %s", ErrKeyMissing, ref)
	}
	return value, nil
}
