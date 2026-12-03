package integration

import (
	"fmt"
	"net/http"
	"testing"
)

// TestSecurity_MessageAndAuthPolicy covers the client-facing validation that
// moved into the IM application layer: platform-only message types, malformed
// media, and weak registration credentials must fail before Kafka.
func TestSecurity_MessageAndAuthPolicy(t *testing.T) {
	ts := setupTestServer(t, false)
	defer ts.stop()

	health := httpGet(t, testBaseURL+"/healthz", "")
	health.Body.Close()
	assertStatusCode(t, health, http.StatusOK)
	ready := httpGet(t, testBaseURL+"/readyz", "")
	ready.Body.Close()
	assertStatusCode(t, ready, http.StatusOK)

	weak := httpPost(t, testBaseURL+"/v1/auth/register", map[string]string{
		"username": "ab",
		"password": "pass123456",
	})
	weak.Body.Close()
	assertStatusCode(t, weak, http.StatusBadRequest)

	shortPassword := httpPost(t, testBaseURL+"/v1/auth/register", map[string]string{
		"username": "security-user",
		"password": "short",
	})
	shortPassword.Body.Close()
	assertStatusCode(t, shortPassword, http.StatusBadRequest)

	token, userID := registerAndLogin(t, "security-user", "pass123456")
	topic := fmt.Sprintf("p2p_%d_%d", userID, userID)

	card := httpPostWithToken(t, testBaseURL+"/v1/message/send", token, map[string]any{
		"topic":       topic,
		"msgType":     5,
		"content":     []byte(`{"approval_id":1}`),
		"clientMsgId": "security-card",
	})
	defer card.Body.Close()
	assertStatusCode(t, card, http.StatusBadRequest)

	invalidMedia := httpPostWithToken(t, testBaseURL+"/v1/message/send", token, map[string]any{
		"topic":       topic,
		"msgType":     2,
		"content":     []byte(`{"file_id":"../etc/passwd"}`),
		"clientMsgId": "security-media",
	})
	defer invalidMedia.Body.Close()
	assertStatusCode(t, invalidMedia, http.StatusBadRequest)
}
