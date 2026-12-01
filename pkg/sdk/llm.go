package sdk

import (
	"context"
	"fmt"
	"net/http"
)

// ModelsResource manages the direct-provider model catalog. Provider
// credentials are referenced by KeyRef and are never returned as values.
type ModelsResource struct {
	http *apiTransport
}

// List returns curated models. canManage is true for platform admins, who also
// see disabled/uncurated rows and admin-only provider fields.
func (r *ModelsResource) List(ctx context.Context) ([]Model, bool, error) {
	var reply struct {
		Models    []Model `json:"models"`
		CanManage bool    `json:"canManage"`
	}
	if err := r.http.doJSON(ctx, http.MethodGet, "/v1/models", nil, nil, &reply, true); err != nil {
		return nil, false, err
	}
	return reply.Models, reply.CanManage, nil
}

// Create adds a model to the catalog. Platform admin only.
func (r *ModelsResource) Create(ctx context.Context, input ModelInput) (*Model, error) {
	var out Model
	if err := r.http.doJSON(ctx, http.MethodPost, "/v1/models", nil, input, &out, false); err != nil {
		return nil, err
	}
	return &out, nil
}

// Update edits one catalog entry. Platform admin only.
func (r *ModelsResource) Update(ctx context.Context, id int64, input ModelUpdate) (*Model, error) {
	var out Model
	if err := r.http.doJSON(ctx, http.MethodPatch, fmt.Sprintf("/v1/models/%d", id), nil, input, &out, false); err != nil {
		return nil, err
	}
	return &out, nil
}

// Delete removes an unreferenced catalog entry. Platform admin only.
func (r *ModelsResource) Delete(ctx context.Context, id int64) error {
	return r.http.doJSON(ctx, http.MethodDelete, fmt.Sprintf("/v1/models/%d", id), nil, nil, nil, false)
}

// Probe calls the provider's OpenAI-compatible /v1/models endpoint without
// writing the catalog. It is useful for validating base_url/key_ref and
// discovering the provider's current model IDs.
func (r *ModelsResource) Probe(ctx context.Context, provider, baseURL, keyRef string) ([]ProbeModel, bool, error) {
	var reply struct {
		Models        []ProbeModel `json:"models"`
		KeyConfigured bool         `json:"keyConfigured"`
	}
	body := map[string]string{"provider": provider, "baseUrl": baseURL, "keyRef": keyRef}
	if err := r.http.doJSON(ctx, http.MethodPost, "/v1/models/probe", nil, body, &reply, false); err != nil {
		return nil, false, err
	}
	return reply.Models, reply.KeyConfigured, nil
}
