package httpclient

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/internal/messaging"
)

// Client posts messages through the Gateway internal HTTP API on behalf of a
// bot. Credentials are supplied by a callback so messaging stays independent
// of the agent run-context helpers.
type Client struct {
	BaseURL string
	HTTP    *http.Client
	Token   func(ctx context.Context) (string, error)
}

type sendRequest struct {
	Topic       string `json:"topic"`
	ClientMsgID string `json:"client_msg_id"`
	MsgType     int32  `json:"msg_type"`
	// Content is base64 because the proto field is bytes and the HTTP codec
	// unmarshals JSON via protojson, which expects base64 for bytes.
	Content string `json:"content"`
}

// Message types mirrored from api/im/v1 without importing the proto into the
// transport helper.
const (
	MsgTypeText      int32 = 1
	MsgTypeAgentCard int32 = 5
)

func (c *Client) Send(ctx context.Context, topic, content, clientID string) error {
	_, err := c.SendAccepted(ctx, topic, content, clientID)
	return err
}

func (c *Client) SendCard(ctx context.Context, topic, content, clientID string) (int64, error) {
	return c.sendAccepted(ctx, topic, content, clientID, MsgTypeAgentCard)
}

// SendAccepted posts the message once and returns the ACK msg_id when the
// gateway already assigned one. It never waits for the asynchronous receipt
// lookup: callers that need the durable ID can reconcile it later using the
// stable client message ID.
func (c *Client) SendAccepted(ctx context.Context, topic, content, clientID string) (int64, error) {
	return c.sendAccepted(ctx, topic, content, clientID, MsgTypeText)
}

// SendWithReceipt keeps the historical blocking behavior. When the send ACK
// carries no msg_id it long-polls the bot receipt endpoint until the message
// becomes durable (or the bounded attempts are exhausted).
func (c *Client) SendWithReceipt(ctx context.Context, topic, content, clientID string) (int64, error) {
	msgID, token, err := c.post(ctx, topic, content, clientID, MsgTypeText)
	if err != nil {
		return 0, err
	}
	if msgID != 0 {
		return msgID, nil
	}
	return c.lookupMessageID(ctx, topic, clientID, token), nil
}

func (c *Client) sendAccepted(ctx context.Context, topic, content, clientID string, msgType int32) (int64, error) {
	msgID, _, err := c.post(ctx, topic, content, clientID, msgType)
	return msgID, err
}

// post performs one send request and returns the ACK msg_id (zero when the
// gateway only confirms Kafka acceptance) together with the credential used,
// which the blocking receipt path reuses for its lookup.
func (c *Client) post(ctx context.Context, topic, content, clientID string, msgType int32) (int64, string, error) {
	if c == nil || c.BaseURL == "" || c.Token == nil {
		return 0, "", fmt.Errorf("messaging client unavailable")
	}
	body, err := json.Marshal(sendRequest{Topic: topic, ClientMsgID: clientID, MsgType: msgType, Content: base64.StdEncoding.EncodeToString([]byte(content))})
	if err != nil {
		return 0, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/v1/message/send", strings.NewReader(string(body)))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	token, err := c.Token(ctx)
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, "", messaging.Transient(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		err := fmt.Errorf("send reply status %s", resp.Status)
		if transientStatus(resp.StatusCode) {
			return 0, "", messaging.Transient(err)
		}
		return 0, "", err
	}
	var ack struct {
		MsgID int64 `json:"msgId,string"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&ack); err != nil {
		return 0, "", err
	}
	return ack.MsgID, token, nil
}

// transientStatus reports whether an HTTP failure is safe to retry. The
// gateway may legitimately return 502/503/504 while a worker drains or a node
// restarts; other 4xx responses are permanent request errors.
func transientStatus(code int) bool {
	return code == http.StatusRequestTimeout || code == http.StatusTooEarly ||
		code == http.StatusTooManyRequests || code >= 500
}

// lookupMessageID resolves the durable msg_id after the HTTP send ACK, which
// only confirms Kafka acceptance. The internal bot endpoint is a long-poll
// receipt lookup scoped to the bot's own message; it is much cheaper than
// pulling the last 50 messages of the topic.
func (c *Client) lookupMessageID(ctx context.Context, topic, clientID, token string) int64 {
	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	endpoint := fmt.Sprintf("%s/v1/bot/messages/by-client-id/%s?topic=%s&wait=500ms",
		strings.TrimRight(c.BaseURL, "/"), url.PathEscape(clientID), url.QueryEscape(topic))
	for attempt := 0; attempt < 10; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return 0
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := httpClient.Do(req)
		if err == nil {
			if resp.StatusCode == http.StatusOK {
				var message struct {
					MessageID int64 `json:"messageId,string"`
				}
				decodeErr := json.NewDecoder(resp.Body).Decode(&message)
				resp.Body.Close()
				if decodeErr == nil && message.MessageID != 0 {
					return message.MessageID
				}
			} else {
				resp.Body.Close()
				if resp.StatusCode != http.StatusAccepted {
					return 0
				}
			}
		}
		select {
		case <-ctx.Done():
			return 0
		case <-time.After(200 * time.Millisecond):
		}
	}
	return 0
}
