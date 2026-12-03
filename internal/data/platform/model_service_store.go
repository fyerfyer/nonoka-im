package platformdata

import (
	"context"
	"errors"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"

	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
)

func (s *Store) ListModels(ctx context.Context, includeDisabled bool) ([]domain.Model, error) {
	var rows []ModelCatalogRow
	q := s.db.WithContext(ctx).Order("enabled desc, sort_order asc, id asc")
	if !includeDisabled {
		q = q.Where("enabled = ?", true)
	}
	if err := q.Find(&rows).Error; err != nil {
		return nil, transient(err)
	}
	out := make([]domain.Model, 0, len(rows))
	for i := range rows {
		out = append(out, rows[i].toDomain())
	}
	return out, nil
}

func (s *Store) GetModel(ctx context.Context, id uint64) (*domain.Model, error) {
	var row ModelCatalogRow
	err := s.db.WithContext(ctx).First(&row, id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, domain.ErrModelNotFound
	}
	if err != nil {
		return nil, transient(err)
	}
	m := row.toDomain()
	return &m, nil
}

func (s *Store) GetModelByProviderKey(ctx context.Context, provider, modelKey string) (*domain.Model, error) {
	var row ModelCatalogRow
	err := s.db.WithContext(ctx).Where("provider = ? AND model_key = ?", provider, modelKey).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, domain.ErrModelNotFound
	}
	if err != nil {
		return nil, transient(err)
	}
	m := row.toDomain()
	return &m, nil
}

func (s *Store) CreateModel(ctx context.Context, model domain.Model) (*domain.Model, error) {
	now := time.Now()
	row := ModelCatalogRow{
		ModelKey: model.ModelKey, Provider: model.Provider,
		BaseURL: model.BaseURL, KeyRef: model.KeyRef,
		MaxTokensField: model.MaxTokensField, ReasoningEffort: model.ReasoningEffort,
		DisplayName: model.DisplayName, Icon: model.Icon,
		ContextWindow: model.ContextWindow, MaxOutputTokens: model.MaxOutputTokens,
		SupportsTools: model.SupportsTools, SupportsVision: model.SupportsVision,
		SupportsReasoning: model.SupportsReasoning,
		InputPricePerMTok: model.InputPricePerMTok, OutputPricePerMTok: model.OutputPricePerMTok,
		InputCacheReadPricePerMTok: model.InputCacheReadPricePerMTok,
		Enabled:                    model.Enabled, Curated: model.Curated,
		Recommended: model.Recommended, SortOrder: model.SortOrder,
		CreatedAt: now, UpdatedAt: now,
	}
	if err := s.db.WithContext(ctx).Create(&row).Error; err != nil {
		if isUniqueViolation(err) {
			return nil, domain.ErrModelExists
		}
		return nil, transient(err)
	}
	created := row.toDomain()
	return &created, nil
}

func (s *Store) UpdateModel(ctx context.Context, id uint64, update domain.ModelUpdate) (*domain.Model, error) {
	values := map[string]interface{}{"updated_at": time.Now()}
	if update.ModelKey != nil {
		values["model_key"] = *update.ModelKey
	}
	if update.Provider != nil {
		values["provider"] = *update.Provider
	}
	if update.BaseURL != nil {
		values["base_url"] = *update.BaseURL
	}
	if update.KeyRef != nil {
		values["key_ref"] = *update.KeyRef
	}
	if update.MaxTokensField != nil {
		values["max_tokens_field"] = *update.MaxTokensField
	}
	if update.ReasoningEffort != nil {
		values["reasoning_effort"] = *update.ReasoningEffort
	}
	if update.DisplayName != nil {
		values["display_name"] = *update.DisplayName
	}
	if update.Icon != nil {
		values["icon"] = *update.Icon
	}
	if update.ContextWindow != nil {
		values["context_window"] = *update.ContextWindow
	}
	if update.MaxOutputTokens != nil {
		values["max_output_tokens"] = *update.MaxOutputTokens
	}
	if update.SupportsTools != nil {
		values["supports_tools"] = *update.SupportsTools
	}
	if update.SupportsVision != nil {
		values["supports_vision"] = *update.SupportsVision
	}
	if update.SupportsReasoning != nil {
		values["supports_reasoning"] = *update.SupportsReasoning
	}
	if update.InputPricePerMTok != nil {
		values["input_price_per_mtok"] = *update.InputPricePerMTok
	}
	if update.OutputPricePerMTok != nil {
		values["output_price_per_mtok"] = *update.OutputPricePerMTok
	}
	if update.InputCacheReadPricePerMTok != nil {
		values["input_cache_read_price_per_mtok"] = *update.InputCacheReadPricePerMTok
	}
	if update.Enabled != nil {
		values["enabled"] = *update.Enabled
	}
	if update.Curated != nil {
		values["curated"] = *update.Curated
	}
	if update.Recommended != nil {
		values["recommended"] = *update.Recommended
	}
	if update.SortOrder != nil {
		values["sort_order"] = *update.SortOrder
	}
	res := s.db.WithContext(ctx).Model(&ModelCatalogRow{}).Where("id = ?", id).Updates(values)
	if res.Error != nil {
		if isUniqueViolation(res.Error) {
			return nil, domain.ErrModelExists
		}
		return nil, transient(res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, domain.ErrModelNotFound
	}
	return s.GetModel(ctx, id)
}

func (s *Store) DeleteModel(ctx context.Context, id uint64) error {
	res := s.db.WithContext(ctx).Where("id = ?", id).Delete(&ModelCatalogRow{})
	if res.Error != nil {
		return transient(res.Error)
	}
	if res.RowsAffected == 0 {
		return domain.ErrModelNotFound
	}
	return nil
}

func (s *Store) ModelReferenceCount(ctx context.Context, id uint64) (int64, error) {
	var count int64
	err := s.db.WithContext(ctx).Raw(`
		SELECT (
			(SELECT count(*) FROM agents WHERE draft_model_id = ?) +
			(SELECT count(*) FROM agent_versions WHERE model_id = ?)
		)`, id, id).Scan(&count).Error
	if err != nil {
		return 0, transient(err)
	}
	return count, nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
