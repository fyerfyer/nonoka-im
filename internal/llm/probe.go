package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Probe discovers the models exposed by a provider's OpenAI-compatible
// GET /v1/models endpoint. It never writes the catalog and never returns the
// provider credential.
func (s *Service) Probe(ctx context.Context, userID int64, provider, baseURL, keyRef string) ([]ProbeModel, error) {
	if err := s.requireAdmin(ctx, userID); err != nil {
		return nil, err
	}
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("%w: base_url is required", ErrInvalidInput)
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return nil, fmt.Errorf("%w: base_url must be an http(s) URL", ErrInvalidInput)
	}
	key, err := s.resolveKey(keyRef)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/models", nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	req.Header.Set("Accept", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	client := &http.Client{Timeout: probeTimeout}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrProviderUnavailable, err)
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, fmt.Errorf("%w: read response: %v", ErrProviderUnavailable, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%w: status %d: %s", ErrProviderRejected, resp.StatusCode, providerErrorText(payload))
	}

	var body struct {
		Data []struct {
			ID              string   `json:"id"`
			OwnedBy         string   `json:"owned_by"`
			ContextWindow   int      `json:"context_window"`
			MaxOutputTokens int      `json:"max_output_tokens"`
			InputModalities []string `json:"input_modalities"`
		} `json:"data"`
	}
	if err := json.Unmarshal(payload, &body); err != nil {
		return nil, fmt.Errorf("%w: decode response: %v", ErrProviderUnavailable, err)
	}
	out := make([]ProbeModel, 0, len(body.Data))
	for _, item := range body.Data {
		if strings.TrimSpace(item.ID) == "" {
			continue
		}
		out = append(out, ProbeModel{
			ModelKey: item.ID, OwnedBy: item.OwnedBy,
			ContextWindow: item.ContextWindow, MaxOutputTokens: item.MaxOutputTokens,
			SupportsVision: containsString(item.InputModalities, "image"),
		})
	}
	return out, nil
}

func providerErrorText(payload []byte) string {
	var body struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if json.Unmarshal(payload, &body) == nil {
		if body.Error.Message != "" {
			return body.Error.Message
		}
		if body.Message != "" {
			return body.Message
		}
	}
	text := strings.TrimSpace(string(payload))
	if len(text) > 300 {
		text = text[:300]
	}
	if text == "" {
		return "empty response"
	}
	return text
}

func containsString(values []string, want string) bool {
	for _, v := range values {
		if strings.EqualFold(v, want) {
			return true
		}
	}
	return false
}
