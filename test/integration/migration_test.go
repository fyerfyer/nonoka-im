package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	platformdata "github.com/fyerfyer/nonoka-im/internal/data/platform"
	"github.com/fyerfyer/nonoka-im/internal/llm"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const migrationAdminDSN = "host=127.0.0.1 user=postgres password=root dbname=postgres port=5433 sslmode=disable TimeZone=Asia/Shanghai"

type migrationAuthorizer struct{}

func (migrationAuthorizer) CanManagePlatform(context.Context, int64) error      { return nil }
func (migrationAuthorizer) SetPlatformAdmin(context.Context, int64, bool) error { return nil }

// TestAgentMigration_DirectProviderUpgrade verifies the 011 -> latest path:
// legacy "<provider>/<model>" keys are collapsed to the upstream model id,
// agent references stay valid, a legacy row without a direct endpoint is
// disabled, and an operator can repair it with the new admin API.
func TestAgentMigration_DirectProviderUpgrade(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	ctx := t.Context()

	admin, err := sql.Open("pgx", migrationAdminDSN)
	if err != nil {
		t.Fatalf("open admin db: %v", err)
	}
	defer admin.Close()
	name := fmt.Sprintf("nonoka_mig_%d", time.Now().UnixNano())
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create scratch database: %v", err)
	}
	defer func() {
		_, _ = admin.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	}()

	dsn := "host=127.0.0.1 user=postgres password=root dbname=" + name + " port=5433 sslmode=disable TimeZone=Asia/Shanghai"
	raw, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open scratch db: %v", err)
	}
	defer raw.Close()

	goose.SetBaseFS(os.DirFS("../../internal/data"))
	if err := goose.SetDialect("postgres"); err != nil {
		t.Fatalf("set dialect: %v", err)
	}
	goose.SetLogger(goose.NopLogger())
	if err := goose.UpToContext(ctx, raw, "migrations", 11); err != nil {
		t.Fatalf("migrate to 011: %v", err)
	}

	seed := []string{
		`INSERT INTO model_services (name, base_url) VALUES ('legacy', 'http://legacy')`,
		`INSERT INTO model_models (service_id, model_key, display_name, enabled) VALUES (1, 'deepseek/deepseek-chat', 'Legacy Chat', true)`,
		`INSERT INTO agents (bot_user_id, owner_user_id, name, status, current_version, draft_instruction, draft_model_id, draft_tools, draft_revision)
		 VALUES (1001, 1001, 'Legacy Agent', 'published', 1, 'be helpful', 1, '[]', 1)`,
		`INSERT INTO agent_versions (agent_id, version, instruction, tools, model_id, model_service_id, model_key)
		 VALUES (1, 1, 'be helpful', '[]', 1, 1, 'deepseek/deepseek-chat')`,
	}
	for _, stmt := range seed {
		if _, err := raw.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	if err := goose.UpContext(ctx, raw, "migrations"); err != nil {
		t.Fatalf("migrate to latest: %v", err)
	}

	gormDB, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatalf("open gorm: %v", err)
	}
	defer func() {
		if sqlDB, err := gormDB.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}()
	store := platformdata.NewStore(gormDB)
	svc := llm.NewService(store, migrationAuthorizer{}, llm.StaticKeyResolver{
		"DEEPSEEK_API_KEY": "sk-test",
	}, llm.Config{})

	var got struct {
		ID        int64
		ModelKey  string
		Provider  string
		BaseURL   string
		KeyRef    string
		Enabled   bool
		Curated   bool
		GatewayDB bool
	}
	if err := gormDB.Raw(`SELECT id, model_key, provider, base_url, key_ref, enabled, curated
		FROM model_catalog WHERE id = 1`).Scan(&got).Error; err != nil {
		t.Fatalf("read repaired catalog row: %v", err)
	}
	if got.ModelKey != "deepseek-chat" || got.Provider != "deepseek" {
		t.Fatalf("catalog row = %+v", got)
	}
	if got.BaseURL != "" || got.Enabled || got.Curated {
		t.Fatalf("legacy row without endpoint should be disabled: %+v", got)
	}

	var gatewayColumn bool
	if err := gormDB.Raw(`SELECT EXISTS (
		SELECT 1 FROM information_schema.columns
		WHERE table_name = 'model_catalog' AND column_name = 'gateway_model_key'
	)`).Scan(&gatewayColumn).Error; err != nil {
		t.Fatalf("check old column: %v", err)
	}
	if gatewayColumn {
		t.Fatal("gateway_model_key column still exists")
	}

	var draftID, versionModelID int64
	if err := gormDB.Raw(`SELECT draft_model_id FROM agents WHERE id = 1`).Scan(&draftID).Error; err != nil {
		t.Fatalf("read agent: %v", err)
	}
	if err := gormDB.Raw(`SELECT model_id FROM agent_versions WHERE agent_id = 1`).Scan(&versionModelID).Error; err != nil {
		t.Fatalf("read version: %v", err)
	}
	if draftID != got.ID || versionModelID != got.ID {
		t.Fatalf("agent references moved: draft=%d version=%d want=%d", draftID, versionModelID, got.ID)
	}

	// Operator repairs the legacy row through the new admin surface.
	baseURL := "https://api.deepseek.com/v1"
	keyRef := "DEEPSEEK_API_KEY"
	maxTokensField := domain.MaxTokensFieldMaxTokens
	enabled, curated := true, true
	if _, err := svc.UpdateModel(ctx, 1, uint64(got.ID), domain.ModelUpdate{
		BaseURL: &baseURL, KeyRef: &keyRef, MaxTokensField: &maxTokensField,
		Enabled: &enabled, Curated: &curated,
	}); err != nil {
		t.Fatalf("repair model: %v", err)
	}
	endpoint, err := svc.ResolveForRun(ctx, 1, got.ID)
	if err != nil {
		t.Fatalf("resolve repaired model: %v", err)
	}
	if endpoint.BaseURL != baseURL || endpoint.Model != "deepseek-chat" || endpoint.APIKey != "sk-test" {
		t.Fatalf("endpoint = %+v", endpoint)
	}

	var dropped int
	if err := gormDB.Raw(`SELECT count(*) FROM information_schema.tables
		WHERE table_name IN ('agent_gateway_keys','platform_gateway_keys','gateway_key_cleanup')`).Scan(&dropped).Error; err != nil {
		t.Fatalf("check dropped key tables: %v", err)
	}
	if dropped != 0 {
		t.Fatalf("%d legacy key tables still exist", dropped)
	}
}
