package agentlive

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// TestBifrostInferenceContract is the opt-in live check for the boundary that
// unit fakes cannot prove: a per-Agent Bifrost virtual key must authenticate
// both the OpenAI-compatible model listing and a real chat completion. It also
// documents the two model identifiers involved:
//
//   - model_catalog.model_key is what Nonoka curates (e.g. "deepseek/chat").
//   - Bifrost's gateway model id is what /v1/models returns and what the
//     inference request's "model" field must contain.
//
// Run with a real stack:
//
//	NONOKA_BIFROST_LIVE=1 BIFROST_URL=http://127.0.0.1:8088 \
//	BIFROST_VIRTUAL_KEY=sk-bf-... BIFROST_MODEL=deepseek/chat \
//	go test ./test/agentlive -run TestBifrostInferenceContract -v
func TestBifrostInferenceContract(t *testing.T) {
	if os.Getenv("NONOKA_BIFROST_LIVE") != "1" {
		t.Skip("Bifrost live contract disabled; set NONOKA_BIFROST_LIVE=1")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("BIFROST_URL")), "/")
	virtualKey := strings.TrimSpace(os.Getenv("BIFROST_VIRTUAL_KEY"))
	model := strings.TrimSpace(os.Getenv("BIFROST_MODEL"))
	if baseURL == "" || virtualKey == "" || model == "" {
		t.Fatal("BIFROST_URL, BIFROST_VIRTUAL_KEY and BIFROST_MODEL are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 1. The virtual key is accepted by the OpenAI-compatible model listing.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/models", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("x-bf-vk", virtualKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("list models: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list models status=%d body=%s", resp.StatusCode, body)
	}
	var models struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &models); err != nil {
		t.Fatalf("decode models: %v body=%s", err, body)
	}
	found := false
	for _, m := range models.Data {
		if m.ID == model {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("gateway model %q not present in /v1/models: %s", model, body)
	}

	// 2. A real inference call uses the same virtual key and gateway model id.
	payload, _ := json.Marshal(map[string]any{
		"model": model,
		"messages": []map[string]string{
			{"role": "user", "content": "Reply with exactly: OK"},
		},
		"max_tokens": 16,
	})
	req, err = http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-bf-vk", virtualKey)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("chat completion: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode == http.StatusPaymentRequired || resp.StatusCode == http.StatusTooManyRequests {
		t.Logf("provider budget/rate limit surfaced as %d: %s", resp.StatusCode, body)
		return
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("chat completion status=%d body=%s", resp.StatusCode, body)
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode completion: %v body=%s", err, body)
	}
	if len(out.Choices) == 0 {
		t.Fatalf("completion has no choices: %s", body)
	}
	if strings.TrimSpace(out.Choices[0].Message.Content) == "" {
		t.Fatalf("completion content is empty: %s", body)
	}
	fmt.Println("bifrost inference content:", out.Choices[0].Message.Content)
}
