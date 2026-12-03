package llm

import (
	"context"
	"fmt"
	"strings"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

// ResolveForRun returns the direct OpenAI-compatible endpoint for one
// published agent run. It fails closed when the model is disabled/uncurated,
// when its base URL is missing, or when the referenced provider key is absent.
func (s *Service) ResolveForRun(ctx context.Context, agentID, modelID int64) (port.ModelEndpoint, error) {
	_ = agentID // kept for the executor contract and future per-agent credentials
	model, err := s.Lookup(ctx, modelID)
	if err != nil {
		return port.ModelEndpoint{}, err
	}
	if !model.Enabled {
		return port.ModelEndpoint{}, fmt.Errorf("%w: model %q is disabled", domain.ErrModelDisabled, model.ModelKey)
	}
	if !model.Curated {
		return port.ModelEndpoint{}, fmt.Errorf("%w: model %q is not curated", domain.ErrModelNotCurated, model.ModelKey)
	}
	baseURL := strings.TrimRight(strings.TrimSpace(model.BaseURL), "/")
	if baseURL == "" {
		return port.ModelEndpoint{}, fmt.Errorf("%w: model %q has no base URL", ErrInvalidInput, model.ModelKey)
	}
	apiKey, err := s.resolveKey(model.KeyRef)
	if err != nil {
		return port.ModelEndpoint{}, err
	}
	return port.ModelEndpoint{
		BaseURL: baseURL, APIKey: apiKey, Model: model.ModelKey, ModelKey: model.ModelKey,
		ModelID: model.ID, Provider: model.Provider, MaxTokens: model.MaxOutputTokens,
		ContextWindow: model.ContextWindow, MaxTokensField: model.MaxTokensField,
		ReasoningEffort: model.ReasoningEffort,
		SupportsVision:  model.SupportsVision, InputPricePerMTok: model.InputPricePerMTok,
		OutputPricePerMTok: model.OutputPricePerMTok,
	}, nil
}
