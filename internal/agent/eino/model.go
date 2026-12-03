package eino

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"

	openai "github.com/cloudwego/eino-ext/components/model/openai"
	"github.com/cloudwego/eino/callbacks"
	"github.com/cloudwego/eino/components"
	"github.com/cloudwego/eino/components/model"
	"github.com/cloudwego/eino/schema"
	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const modelCacheLimit = 64

// modelRetryMax is the number of Eino-level ChatModel retries. Provider
// 429/5xx/network retries are handled once by providerTransport; nested retry
// loops multiply provider load, so Eino itself does not retry.
const modelRetryMax = 0

type modelCacheKey struct {
	baseURL         string
	apiKeyHash      [32]byte
	modelName       string
	maxTokens       int
	maxTokensField  string
	reasoningEffort string
}

func (r *Engine) chatModel(ctx context.Context, in port.Input) (model.ToolCallingChatModel, error) {
	endpoint := in.Model
	endpoint.BaseURL = strings.TrimRight(strings.TrimSpace(endpoint.BaseURL), "/")
	endpoint.Model = strings.TrimSpace(endpoint.Model)
	if r.newModel == nil && (endpoint.BaseURL == "" || endpoint.Model == "") {
		return nil, fmt.Errorf("model endpoint is not configured")
	}
	if endpoint.MaxTokens <= 0 {
		endpoint.MaxTokens = 4096
	}
	key := modelCacheKey{
		baseURL:         endpoint.BaseURL,
		apiKeyHash:      sha256.Sum256([]byte(endpoint.APIKey)),
		modelName:       endpoint.Model,
		maxTokens:       endpoint.MaxTokens,
		maxTokensField:  endpoint.MaxTokensField,
		reasoningEffort: endpoint.ReasoningEffort,
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.models == nil {
		r.models = make(map[modelCacheKey]model.ToolCallingChatModel)
	}
	if cached, ok := r.models[key]; ok {
		return cached, nil
	}
	var m model.ToolCallingChatModel
	var err error
	if r.newModel != nil {
		m, err = r.newModel(ctx, endpoint, endpoint.MaxTokens)
	} else {
		cfg := &openai.ChatModelConfig{
			APIKey: endpoint.APIKey, BaseURL: endpoint.BaseURL, Model: endpoint.Model,
			HTTPClient: &http.Client{
				Transport: &providerTransport{
					base: r.baseTransport, retry: r.retry, metrics: r.metrics, guard: r.guard,
					provider: endpoint.Provider, baseURL: endpoint.BaseURL, model: endpoint.Model,
				},
				Timeout: r.httpTimeout,
			},
		}
		if endpoint.MaxTokensField == domain.MaxTokensFieldCompletion {
			cfg.MaxCompletionTokens = &endpoint.MaxTokens
		} else {
			cfg.MaxTokens = &endpoint.MaxTokens
		}
		if endpoint.ReasoningEffort != "" {
			cfg.ReasoningEffort = openai.ReasoningEffortLevel(endpoint.ReasoningEffort)
		}
		m, err = openai.NewChatModel(ctx, cfg)
	}
	if err != nil {
		return nil, fmt.Errorf("create model %q: %w", endpoint.Model, err)
	}
	r.models[key] = m
	r.order = append(r.order, key)
	for len(r.order) > modelCacheLimit {
		delete(r.models, r.order[0])
		r.order = r.order[1:]
	}
	return m, nil
}

func retryableModelError(_ context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	var budgetErr *domain.BudgetError
	var rateErr *domain.RateLimitError
	var classed *port.Error
	if errors.As(err, &budgetErr) || errors.As(err, &rateErr) || errors.As(err, &classed) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var apiErr *openai.APIError
	if errors.As(err, &apiErr) {
		switch code := apiErr.HTTPStatusCode; {
		case code == 408, code == 409, code == 429, code >= 500:
			return true
		case code >= 400:
			return false
		}
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	// Unknown provider errors are treated as transient by default, matching
	// Eino's own default retry policy.
	return true
}

// modelSpanHandler records model execution timing and failure status without
// capturing prompts, outputs, tool arguments, or provider error text. Usage is
// only counted for ChatModel component events: the runner also reports the
// final message at the agent level, which would double-count tokens.
func modelSpanHandler(usage *port.Usage, modelError *atomic.Bool, state *runState) callbacks.Handler {
	tracer := otel.Tracer("github.com/fyerfyer/nonoka-im/agent/eino")
	return callbacks.NewHandlerBuilder().
		OnStartFn(func(ctx context.Context, info *callbacks.RunInfo, _ callbacks.CallbackInput) context.Context {
			if info.Component != components.ComponentOfChatModel {
				return ctx
			}
			ctx, span := tracer.Start(ctx, "agent.chat_model.generate", trace.WithAttributes(attribute.String("gen_ai.operation.name", "chat")))
			return context.WithValue(ctx, spanContextKey{}, span)
		}).
		OnEndFn(func(ctx context.Context, info *callbacks.RunInfo, output callbacks.CallbackOutput) context.Context {
			if info.Component != components.ComponentOfChatModel {
				return ctx
			}
			// A subsequent successful attempt clears the error flag; otherwise
			// a model retry that eventually succeeds would leave a stale marker
			// that misclassifies a later tool error as a model error.
			modelError.Store(false)
			recordModelUsage(usage, output)
			state.recordUsage(ctx, *usage)
			if span, ok := ctx.Value(spanContextKey{}).(trace.Span); ok {
				span.End()
			}
			return ctx
		}).
		OnEndWithStreamOutputFn(func(ctx context.Context, info *callbacks.RunInfo, output *schema.StreamReader[callbacks.CallbackOutput]) context.Context {
			if info.Component != components.ComponentOfChatModel {
				output.Close()
				return ctx
			}
			modelError.Store(false)
			for {
				chunk, err := output.Recv()
				if err == io.EOF {
					break
				}
				if err != nil {
					break
				}
				recordModelUsage(usage, chunk)
			}
			output.Close()
			state.recordUsage(ctx, *usage)
			if span, ok := ctx.Value(spanContextKey{}).(trace.Span); ok {
				span.End()
			}
			return ctx
		}).
		OnErrorFn(func(ctx context.Context, info *callbacks.RunInfo, _ error) context.Context {
			if info.Component != components.ComponentOfChatModel {
				return ctx
			}
			modelError.Store(true)
			if span, ok := ctx.Value(spanContextKey{}).(trace.Span); ok {
				span.SetStatus(codes.Error, "model generation failed")
				span.End()
			}
			return ctx
		}).Build()
}

func recordModelUsage(usage *port.Usage, output callbacks.CallbackOutput) {
	converted := model.ConvCallbackOutput(output)
	if converted == nil {
		return
	}
	if tokens := converted.TokenUsage; tokens != nil {
		usage.InputTokens += tokens.PromptTokens
		usage.OutputTokens += tokens.CompletionTokens
		usage.TotalTokens += tokens.TotalTokens
		return
	}
	if converted.Message != nil && converted.Message.ResponseMeta != nil && converted.Message.ResponseMeta.Usage != nil {
		tokens := converted.Message.ResponseMeta.Usage
		usage.InputTokens += tokens.PromptTokens
		usage.OutputTokens += tokens.CompletionTokens
		usage.TotalTokens += tokens.TotalTokens
	}
}
