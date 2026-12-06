package llm

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
)

type memStore struct {
	mu     sync.Mutex
	nextID uint64
	models map[uint64]domain.Model
	refs   map[uint64]int64
}

func newMemStore() *memStore {
	return &memStore{models: map[uint64]domain.Model{}, refs: map[uint64]int64{}}
}

func (s *memStore) ListModels(_ context.Context, includeDisabled bool) ([]domain.Model, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]domain.Model, 0, len(s.models))
	for _, m := range s.models {
		if !includeDisabled && !m.Enabled {
			continue
		}
		out = append(out, m)
	}
	return out, nil
}

func (s *memStore) GetModel(_ context.Context, id uint64) (*domain.Model, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.models[id]
	if !ok {
		return nil, domain.ErrModelNotFound
	}
	return &m, nil
}

func (s *memStore) GetModelByProviderKey(_ context.Context, provider, modelKey string) (*domain.Model, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.models {
		if m.Provider == provider && m.ModelKey == modelKey {
			return &m, nil
		}
	}
	return nil, domain.ErrModelNotFound
}

func (s *memStore) CreateModel(_ context.Context, model domain.Model) (*domain.Model, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.models {
		if m.Provider == model.Provider && m.ModelKey == model.ModelKey {
			return nil, domain.ErrModelExists
		}
	}
	s.nextID++
	model.ID = s.nextID
	s.models[model.ID] = model
	return &model, nil
}

func (s *memStore) UpdateModel(_ context.Context, id uint64, update domain.ModelUpdate) (*domain.Model, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.models[id]
	if !ok {
		return nil, domain.ErrModelNotFound
	}
	m = applyUpdate(m, update)
	s.models[id] = m
	return &m, nil
}

func (s *memStore) DeleteModel(_ context.Context, id uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.models[id]; !ok {
		return domain.ErrModelNotFound
	}
	delete(s.models, id)
	return nil
}

func (s *memStore) ModelReferenceCount(_ context.Context, id uint64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refs[id], nil
}

type allowAuthorizer struct{}

func (allowAuthorizer) CanManagePlatform(context.Context, int64) error      { return nil }
func (allowAuthorizer) SetPlatformAdmin(context.Context, int64, bool) error { return nil }

func newTestService(t *testing.T) (*Service, *memStore) {
	t.Helper()
	store := newMemStore()
	svc := NewService(store, allowAuthorizer{}, StaticKeyResolver{"PROVIDER_KEY": "sk-test"}, Config{
		AllowedKeyRefs: []string{"PROVIDER_KEY"},
	})
	return svc, store
}

func TestCreateUpdateDeleteModel(t *testing.T) {
	svc, store := newTestService(t)
	ctx := context.Background()
	enabled, curated := true, true
	created, err := svc.CreateModel(ctx, 1, domain.ModelInput{
		ModelKey: "deepseek-flash", Provider: "deepseek",
		BaseURL: "https://api.deepseek.com/v1", KeyRef: "PROVIDER_KEY",
		ContextWindow: 1_048_576, MaxOutputTokens: 8192,
		Enabled: enabled, Curated: curated,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.MaxTokensField != domain.MaxTokensFieldMaxTokens || created.DisplayName != "deepseek-flash" {
		t.Fatalf("defaults = %+v", created)
	}
	if _, err := svc.CreateModel(ctx, 1, domain.ModelInput{
		ModelKey: "deepseek-flash", Provider: "deepseek", BaseURL: "https://x/v1",
	}); !errors.Is(err, domain.ErrModelExists) {
		t.Fatalf("duplicate error = %v", err)
	}

	disabled := false
	if _, err := svc.UpdateModel(ctx, 1, created.ID, domain.ModelUpdate{Enabled: &disabled}); err != nil {
		t.Fatalf("update: %v", err)
	}
	check, err := store.GetModel(ctx, created.ID)
	if err != nil || check.Enabled {
		t.Fatalf("model after disable: %+v %v", check, err)
	}

	store.refs[created.ID] = 1
	if err := svc.DeleteModel(ctx, 1, created.ID); !errors.Is(err, ErrModelInUse) {
		t.Fatalf("referenced delete error = %v", err)
	}
	store.refs[created.ID] = 0
	if err := svc.DeleteModel(ctx, 1, created.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
}

func TestBootstrapSeedsAndResolves(t *testing.T) {
	store := newMemStore()
	svc := NewService(store, allowAuthorizer{}, StaticKeyResolver{"PROVIDER_KEY": "sk-test"}, Config{
		AllowedKeyRefs: []string{"PROVIDER_KEY"},
		Seed: SeedConfig{
			Enabled: true, Provider: "deepseek", BaseURL: "https://api.deepseek.com/v1",
			KeyRef: "PROVIDER_KEY", ModelKey: "deepseek-flash", DisplayName: "DeepSeek Flash",
			MaxTokensField: domain.MaxTokensFieldMaxTokens, ContextWindow: 1_048_576, MaxOutputTokens: 8192,
		},
	})
	model, err := svc.Bootstrap(context.Background())
	if err != nil || model == nil {
		t.Fatalf("bootstrap: %+v %v", model, err)
	}
	if !model.Enabled || !model.Curated {
		t.Fatalf("seed not enabled/curated: %+v", model)
	}

	endpoint, err := svc.ResolveForRun(context.Background(), 1, int64(model.ID))
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if endpoint.APIKey != "sk-test" || endpoint.BaseURL != "https://api.deepseek.com/v1" ||
		endpoint.Model != "deepseek-flash" || endpoint.MaxTokensField != domain.MaxTokensFieldMaxTokens {
		t.Fatalf("endpoint = %+v", endpoint)
	}

	disabled := false
	if _, err := svc.UpdateModel(context.Background(), 1, model.ID, domain.ModelUpdate{Enabled: &disabled}); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if _, err := svc.ResolveForRun(context.Background(), 1, int64(model.ID)); !errors.Is(err, domain.ErrModelDisabled) {
		t.Fatalf("disabled resolve error = %v", err)
	}
}

func TestResolveForRunMissingKey(t *testing.T) {
	store := newMemStore()
	svc := NewService(store, allowAuthorizer{}, StaticKeyResolver{}, Config{
		AllowedKeyRefs: []string{"MISSING_KEY"},
	})
	id := uint64(1)
	store.models[id] = domain.Model{
		ID: id, ModelKey: "m", Provider: "p", BaseURL: "https://example.com/v1",
		KeyRef: "MISSING_KEY", MaxTokensField: domain.MaxTokensFieldMaxTokens,
		Enabled: true, Curated: true,
	}
	if _, err := svc.ResolveForRun(context.Background(), 1, int64(id)); !errors.Is(err, ErrKeyMissing) {
		t.Fatalf("missing key error = %v", err)
	}
}

func TestResolveForRunAllowsMissingKeyForFakeRuntime(t *testing.T) {
	store := newMemStore()
	svc := NewService(store, allowAuthorizer{}, StaticKeyResolver{}, Config{
		AllowedKeyRefs:  []string{"MISSING_KEY"},
		AllowMissingKey: true,
	})
	id := uint64(1)
	store.models[id] = domain.Model{
		ID: id, ModelKey: "m", Provider: "p", BaseURL: "https://example.com/v1",
		KeyRef: "MISSING_KEY", MaxTokensField: domain.MaxTokensFieldMaxTokens,
		Enabled: true, Curated: true,
	}
	endpoint, err := svc.ResolveForRun(context.Background(), 1, int64(id))
	if err != nil {
		t.Fatalf("resolve with missing key allowed: %v", err)
	}
	if endpoint.APIKey != "" {
		t.Fatalf("fake-runtime endpoint API key = %q, want empty", endpoint.APIKey)
	}
}

func TestProbeOpenAICompatibleProvider(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.Header.Get("Authorization") != "Bearer sk-test" {
			http.Error(w, "bad request", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"deepseek-flash","owned_by":"deepseek","context_window":1048576,"max_output_tokens":393216,"input_modalities":["text","image"]}]}`))
	}))
	defer srv.Close()

	svc, _ := newTestService(t)
	models, err := svc.Probe(context.Background(), 1, "deepseek", srv.URL+"/v1", "PROVIDER_KEY")
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	if len(models) != 1 || models[0].ModelKey != "deepseek-flash" || !models[0].SupportsVision {
		t.Fatalf("models = %+v", models)
	}
	if !svc.KeyConfigured("PROVIDER_KEY") || svc.KeyConfigured("MISSING") {
		t.Fatal("KeyConfigured mismatch")
	}
}

func TestKeyRefAllowlistRejectsGenericSecrets(t *testing.T) {
	svc, _ := newTestService(t)
	ctx := context.Background()
	_, err := svc.CreateModel(ctx, 1, domain.ModelInput{
		ModelKey: "bad", Provider: "fixture", BaseURL: "https://example.com/v1", KeyRef: "POSTGRES_DSN",
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("generic secret key_ref accepted: %v", err)
	}
	created, err := svc.CreateModel(ctx, 1, domain.ModelInput{
		ModelKey: "ok", Provider: "fixture", BaseURL: "https://example.com/v1", KeyRef: "PROVIDER_KEY",
	})
	if err != nil {
		t.Fatalf("allowed key_ref rejected: %v", err)
	}
	badRef := "AGENT_SECRET_KEY"
	if _, err := svc.UpdateModel(ctx, 1, created.ID, domain.ModelUpdate{KeyRef: &badRef}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("generic secret update accepted: %v", err)
	}
	if _, err := svc.Probe(ctx, 1, "fixture", "https://example.com/v1", "POSTGRES_DSN"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("probe with generic secret accepted: %v", err)
	}
	if svc.KeyConfigured("POSTGRES_DSN") {
		t.Fatal("disallowed key_ref reported as configured")
	}
}

func TestResolveForRunRejectsLegacyDisallowedKeyRef(t *testing.T) {
	store := newMemStore()
	svc := NewService(store, allowAuthorizer{}, StaticKeyResolver{"POSTGRES_DSN": "secret"}, Config{})
	id := uint64(1)
	store.models[id] = domain.Model{
		ID: id, ModelKey: "m", Provider: "p", BaseURL: "https://example.com/v1",
		KeyRef: "POSTGRES_DSN", MaxTokensField: domain.MaxTokensFieldMaxTokens,
		Enabled: true, Curated: true,
	}
	if _, err := svc.ResolveForRun(context.Background(), 1, int64(id)); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("legacy disallowed key_ref resolved: %v", err)
	}
}

func TestBootstrapRejectsDisallowedKeyRef(t *testing.T) {
	store := newMemStore()
	svc := NewService(store, allowAuthorizer{}, StaticKeyResolver{"POSTGRES_DSN": "secret"}, Config{Seed: SeedConfig{
		Enabled: true, Provider: "deepseek", BaseURL: "https://api.deepseek.com/v1",
		KeyRef: "POSTGRES_DSN", ModelKey: "deepseek-flash",
	}})
	if _, err := svc.Bootstrap(context.Background()); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("bootstrap accepted generic secret key_ref: %v", err)
	}
}

func TestConfigFromEnvAllowedKeyRefs(t *testing.T) {
	t.Setenv("LLM_ALLOWED_KEY_REFS", " DEEPSEEK_API_KEY , CUSTOM_PROVIDER_API_KEY ")
	cfg := ConfigFromEnv()
	if got := strings.Join(cfg.AllowedKeyRefs, ","); got != "DEEPSEEK_API_KEY,CUSTOM_PROVIDER_API_KEY" {
		t.Fatalf("allowed refs = %q", got)
	}
	t.Setenv("LLM_ALLOWED_KEY_REFS", "")
	svc := NewService(newMemStore(), allowAuthorizer{}, StaticKeyResolver{}, ConfigFromEnv())
	found := false
	for _, ref := range svc.Config.AllowedKeyRefs {
		if ref == "DEEPSEEK_API_KEY" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("default allowlist missing DEEPSEEK_API_KEY: %v", svc.Config.AllowedKeyRefs)
	}
}
