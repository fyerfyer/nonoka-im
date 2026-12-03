package integration

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
)

// TestAgentModelConfigLifecycle verifies the direct-provider model catalog:
// agents reference only model_id, admin-only routing fields never reach regular
// users, catalog CRUD is validated, and referenced models cannot be deleted.
func TestAgentModelConfigLifecycle(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()

	token, userID := registerAndLogin(t, "agent-model-owner", "pass123456")
	if err := ts.openFGA.SetPlatformAdmin(t.Context(), userID, true); err != nil {
		t.Fatalf("grant platform admin: %v", err)
	}

	// Old per-agent model credentials are no longer accepted.
	badResp := httpPostAuth(t, testBaseURL+"/v1/agents", token, map[string]any{
		"name":        "bad-url-agent",
		"instruction": "test",
		"base_url":    "https://example.com/v1",
		"api_key":     "sk-test-secret-123",
	})
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for per-agent base_url/api_key, got %d", badResp.StatusCode)
	}

	listResp := httpGet(t, testBaseURL+"/v1/models", token)
	listBody, _ := io.ReadAll(listResp.Body)
	listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK {
		t.Fatalf("list models: %d: %s", listResp.StatusCode, listBody)
	}
	if containsSecret(listBody) {
		t.Fatalf("model catalog leaked credentials: %s", listBody)
	}
	if !containsString(listBody, "http://fixture.invalid/v1") || !containsString(listBody, "TEST_LLM_API_KEY") {
		t.Fatalf("admin catalog missing direct provider fields: %s", listBody)
	}
	var catalog struct {
		Models []struct {
			ID            int64  `json:"id"`
			ModelKey      string `json:"modelKey"`
			Provider      string `json:"provider"`
			BaseURL       string `json:"baseUrl"`
			KeyRef        string `json:"keyRef"`
			KeyConfigured bool   `json:"keyConfigured"`
			Enabled       bool   `json:"enabled"`
			Curated       bool   `json:"curated"`
		} `json:"models"`
		CanManage bool `json:"canManage"`
	}
	if err := json.Unmarshal(listBody, &catalog); err != nil || len(catalog.Models) == 0 {
		t.Fatalf("decode model catalog: %v (%s)", err, listBody)
	}
	if !catalog.CanManage {
		t.Fatal("platform admin should be able to manage the catalog")
	}
	model := catalog.Models[0]
	if model.BaseURL != "http://fixture.invalid/v1" || model.KeyRef != "TEST_LLM_API_KEY" || !model.KeyConfigured {
		t.Fatalf("admin model fields = %+v", model)
	}

	// Non-admin catalog hides disabled/uncurated models and admin-only fields.
	tokenUser, _ := registerAndLogin(t, "agent-model-user", "pass123456")
	userResp := httpGet(t, testBaseURL+"/v1/models", tokenUser)
	userBody, _ := io.ReadAll(userResp.Body)
	userResp.Body.Close()
	if userResp.StatusCode != http.StatusOK || containsSecret(userBody) ||
		containsString(userBody, "fixture.invalid") || containsString(userBody, "TEST_LLM_API_KEY") {
		t.Fatalf("non-admin catalog leaked admin fields: %d %s", userResp.StatusCode, userBody)
	}

	// Probe an OpenAI-compatible provider without writing the catalog.
	probeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer sk-test" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"fixture-probe","owned_by":"fixture","context_window":8192,"max_output_tokens":2048,"input_modalities":["text","image"]}]}`))
	}))
	defer probeSrv.Close()
	probeResp := httpPostAuth(t, testBaseURL+"/v1/models/probe", token, map[string]any{
		"provider": "fixture", "baseUrl": probeSrv.URL + "/v1", "keyRef": "TEST_LLM_API_KEY",
	})
	probeBody, _ := io.ReadAll(probeResp.Body)
	probeResp.Body.Close()
	if probeResp.StatusCode != http.StatusOK {
		t.Fatalf("probe: %d: %s", probeResp.StatusCode, probeBody)
	}
	if !containsString(probeBody, "fixture-probe") || !containsString(probeBody, `"supportsVision":true`) {
		t.Fatalf("probe response = %s", probeBody)
	}

	// Create a second model and delete it (unreferenced).
	createModelResp := httpPostAuth(t, testBaseURL+"/v1/models", token, map[string]any{
		"modelKey": "fixture-extra", "provider": "fixture",
		"baseUrl": "http://fixture.invalid/v1", "keyRef": "TEST_LLM_API_KEY",
		"displayName": "Fixture Extra", "contextWindow": 8192, "maxOutputTokens": 2048,
	})
	createModelBody, _ := io.ReadAll(createModelResp.Body)
	createModelResp.Body.Close()
	if createModelResp.StatusCode != http.StatusOK {
		t.Fatalf("create model: %d: %s", createModelResp.StatusCode, createModelBody)
	}
	var extra struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(createModelBody, &extra); err != nil || extra.ID == 0 {
		t.Fatalf("decode created model: %v %s", err, createModelBody)
	}
	delExtra := httpDoAuth(t, http.MethodDelete, testBaseURL+"/v1/models/"+strconv.FormatInt(extra.ID, 10), token, nil)
	delExtra.Body.Close()
	if delExtra.StatusCode != http.StatusOK {
		t.Fatalf("delete unreferenced model: %d", delExtra.StatusCode)
	}

	// Curation toggles a model without touching provider configuration.
	curateResp := httpPatchAuth(t, testBaseURL+"/v1/models/"+strconv.FormatInt(model.ID, 10), token, map[string]any{
		"displayName": "Fixture Curated", "enabled": true, "recommended": true,
	})
	curateBody, _ := io.ReadAll(curateResp.Body)
	curateResp.Body.Close()
	if curateResp.StatusCode != http.StatusOK {
		t.Fatalf("curate model: %d: %s", curateResp.StatusCode, curateBody)
	}

	createResp := httpPostAuth(t, testBaseURL+"/v1/agents", token, map[string]any{
		"name":        "model-agent",
		"instruction": "you are a fixture-backed agent",
		"modelId":     model.ID,
		"maxTokens":   1024,
	})
	body, _ := io.ReadAll(createResp.Body)
	createResp.Body.Close()
	if createResp.StatusCode != http.StatusOK {
		t.Fatalf("create agent failed: status %d: %s", createResp.StatusCode, body)
	}
	if containsSecret(body) || containsString(body, "fixture.invalid") {
		t.Fatalf("agent response leaked model provider details: %s", body)
	}
	var created struct {
		ID    int64 `json:"id"`
		Draft struct {
			ModelID   int64 `json:"modelId"`
			MaxTokens int   `json:"maxTokens"`
			Revision  int64 `json:"revision"`
		} `json:"draft"`
	}
	if err := json.Unmarshal(body, &created); err != nil || created.ID == 0 {
		t.Fatalf("decode created agent failed: %v", err)
	}
	if created.Draft.ModelID != model.ID || created.Draft.MaxTokens != 1024 {
		t.Fatalf("draft model reference mismatch: %+v", created.Draft)
	}

	pubResp := httpPostAuth(t, testBaseURL+"/v1/agents/"+strconv.FormatInt(created.ID, 10)+"/publish", token, map[string]any{"revision": created.Draft.Revision})
	pubBody, _ := io.ReadAll(pubResp.Body)
	pubResp.Body.Close()
	if pubResp.StatusCode != http.StatusOK {
		t.Fatalf("publish failed: status %d: %s", pubResp.StatusCode, pubBody)
	}
	if containsSecret(pubBody) || containsString(pubBody, "baseUrl") {
		t.Fatalf("publish response leaked provider details: %s", pubBody)
	}

	// A model referenced by a published version must not be deleted.
	delReferenced := httpDoAuth(t, http.MethodDelete, testBaseURL+"/v1/models/"+strconv.FormatInt(model.ID, 10), token, nil)
	delReferenced.Body.Close()
	if delReferenced.StatusCode != http.StatusConflict {
		t.Fatalf("delete referenced model status = %d, want 409", delReferenced.StatusCode)
	}
}

func containsSecret(body []byte) bool {
	return containsString(body, "sk-test-secret-123") || containsString(body, "apiKeyEnc") || containsString(body, "sk-bf-test")
}

func containsString(body []byte, needle string) bool {
	return len(needle) > 0 && len(body) >= len(needle) && (string(body) == needle || indexOf(body, needle) >= 0)
}

func indexOf(body []byte, needle string) int {
	for i := 0; i+len(needle) <= len(body); i++ {
		if string(body[i:i+len(needle)]) == needle {
			return i
		}
	}
	return -1
}
