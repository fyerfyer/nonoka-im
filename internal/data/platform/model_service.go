package platformdata

import (
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

// ModelCatalogRow is the platform-owned model catalog. Provider credentials
// are referenced by KeyRef and never stored here.
type ModelCatalogRow struct {
	ID                         uint64    `gorm:"column:id;primaryKey;autoIncrement"`
	ModelKey                   string    `gorm:"column:model_key;size:200;not null"`
	Provider                   string    `gorm:"column:provider;size:64;not null;default:''"`
	BaseURL                    string    `gorm:"column:base_url;size:500;not null;default:''"`
	KeyRef                     string    `gorm:"column:key_ref;size:128;not null;default:''"`
	MaxTokensField             string    `gorm:"column:max_tokens_field;size:32;not null;default:'max_tokens'"`
	ReasoningEffort            string    `gorm:"column:reasoning_effort;size:16;not null;default:''"`
	DisplayName                string    `gorm:"column:display_name;size:200;not null"`
	Icon                       string    `gorm:"column:icon;size:64;not null;default:''"`
	ContextWindow              int       `gorm:"column:context_window;not null"`
	MaxOutputTokens            int       `gorm:"column:max_output_tokens;not null"`
	SupportsTools              bool      `gorm:"column:supports_tools;not null"`
	SupportsVision             bool      `gorm:"column:supports_vision;not null"`
	SupportsReasoning          bool      `gorm:"column:supports_reasoning;not null"`
	InputPricePerMTok          float64   `gorm:"column:input_price_per_mtok;not null"`
	OutputPricePerMTok         float64   `gorm:"column:output_price_per_mtok;not null"`
	InputCacheReadPricePerMTok float64   `gorm:"column:input_cache_read_price_per_mtok;not null"`
	Enabled                    bool      `gorm:"column:enabled;not null"`
	Curated                    bool      `gorm:"column:curated;not null"`
	Recommended                bool      `gorm:"column:recommended;not null"`
	SortOrder                  int       `gorm:"column:sort_order;not null"`
	CreatedAt                  time.Time `gorm:"column:created_at"`
	UpdatedAt                  time.Time `gorm:"column:updated_at"`
}

func (ModelCatalogRow) TableName() string { return "model_catalog" }

func (r ModelCatalogRow) toDomain() domain.Model {
	return domain.Model{
		ID: r.ID, ModelKey: r.ModelKey, Provider: r.Provider,
		BaseURL: r.BaseURL, KeyRef: r.KeyRef,
		MaxTokensField: r.MaxTokensField, ReasoningEffort: r.ReasoningEffort,
		DisplayName: r.DisplayName, Icon: r.Icon, ContextWindow: r.ContextWindow,
		MaxOutputTokens: r.MaxOutputTokens, SupportsTools: r.SupportsTools,
		SupportsVision: r.SupportsVision, SupportsReasoning: r.SupportsReasoning,
		InputPricePerMTok: r.InputPricePerMTok, OutputPricePerMTok: r.OutputPricePerMTok,
		InputCacheReadPricePerMTok: r.InputCacheReadPricePerMTok,
		Enabled:                    r.Enabled, Curated: r.Curated, Recommended: r.Recommended, SortOrder: r.SortOrder,
		CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
	}
}
