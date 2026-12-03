package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"time"
)

type FilesResource struct {
	http *apiTransport
}

// Upload sends a multipart file and returns the stored attachment metadata.
func (r *FilesResource) Upload(ctx context.Context, name string, content []byte) (*UploadedFile, error) {
	if name == "" {
		name = "unnamed"
	}
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", name)
	if err != nil {
		return nil, err
	}
	if _, err := part.Write(content); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.http.BaseURL+"/v1/files", &body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req.Header.Set("Accept", "application/json")
	resp, err := r.http.doRequest(req)
	if err != nil {
		return nil, requestError(ctx, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, decodeAPIError(resp)
	}
	var out UploadedFile
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}
	if out.URL != "" && !strings.HasPrefix(out.URL, "http") {
		out.URL = r.http.BaseURL + out.URL
	}
	return &out, nil
}

// Download fetches an attachment after server-side authorization.
func (r *FilesResource) Download(ctx context.Context, fileID string) ([]byte, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.http.BaseURL+"/v1/files/"+fileID, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := r.http.doRequest(req)
	if err != nil {
		return nil, "", requestError(ctx, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, "", decodeAPIError(resp)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, "", ctxErr
		}
		return nil, "", err
	}
	return data, resp.Header.Get("Content-Type"), nil
}

// Sign returns a short-TTL URL that browsers can use without an Authorization
// header. The download endpoint still re-checks file authorization.
func (r *FilesResource) Sign(ctx context.Context, fileID string) (string, time.Time, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.http.BaseURL+"/v1/files/"+fileID+"/sign", nil)
	if err != nil {
		return "", time.Time{}, err
	}
	resp, err := r.http.doRequest(req)
	if err != nil {
		return "", time.Time{}, requestError(ctx, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return "", time.Time{}, decodeAPIError(resp)
	}
	var out struct {
		URL       string    `json:"url"`
		ExpiresAt time.Time `json:"expiresAt"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", time.Time{}, ctxErr
		}
		return "", time.Time{}, err
	}
	// Normalize like Upload so callers can use the URL directly without
	// knowing whether the API returned an absolute or relative path.
	if out.URL != "" && !strings.HasPrefix(out.URL, "http") {
		out.URL = r.http.BaseURL + out.URL
	}
	return out.URL, out.ExpiresAt, nil
}

func (r *FilesResource) Share(ctx context.Context, fileID string, userIDs []int64, enabled bool) error {
	payload, _ := json.Marshal(map[string]any{"user_ids": userIDs, "enabled": enabled})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.http.BaseURL+"/v1/files/"+fileID+"/share", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.http.doRequest(req)
	if err != nil {
		return requestError(ctx, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return decodeAPIError(resp)
	}
	return nil
}
