package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"

	"github.com/google/uuid"
)

type sendCacheKey struct {
	topic           string
	clientMessageID string
}

type cachedSend struct {
	result  SendResult
	expires time.Time
}

type MessagesResource struct {
	http   *apiTransport
	client *Client

	mu    sync.Mutex
	cache map[sendCacheKey]cachedSend
}

// Send persists one message with a stable client message ID. Network/429/5xx
// failures are retried with the same ID, so the server deduplicates them.
// NewClientMessageID returns a stable idempotency key for a send.
func NewClientMessageID() string { return uuid.NewString() }

func (r *MessagesResource) Send(ctx context.Context, req SendRequest) (*SendResult, error) {
	clientID := req.ClientMessageID
	if clientID == "" {
		clientID = NewClientMessageID()
	}
	if req.Type == MessageTypeUnspecified {
		req.Type = MessageTypeText
	}
	if cached := r.cached(req.Topic, clientID); cached != nil {
		return cached, nil
	}
	var lastErr error
	if r.client != nil && r.client.Realtime != nil && r.client.Realtime.IsConnected() {
		result, err := r.sendWebSocket(ctx, req, clientID)
		if err == nil && result != nil && result.MessageID != 0 {
			r.remember(req.Topic, clientID, result)
			return result, nil
		}
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, &SendError{ClientMessageID: clientID, Err: err}
			}
			// Only connection-class failures fall back to HTTP. A server
			// validation/authorization error must be returned as-is.
			if !errors.Is(err, ErrNotConnected) && !errors.Is(err, ErrConnectionClosed) && !errors.Is(err, ErrRequestTimeout) {
				return nil, &SendError{ClientMessageID: clientID, Err: err}
			}
			// The WebSocket may have dropped after the client observed it as
			// connected. The same client message ID makes the HTTP fallback
			// idempotent, so retry through the durable API instead of failing.
			lastErr = err
		}
	}
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			delay := time.Duration(1<<attempt) * 250 * time.Millisecond
			var apiErr *APIError
			if errors.As(lastErr, &apiErr) && apiErr.RetryAfter > 0 {
				delay = apiErr.RetryAfter
			}
			if err := sleepContext(ctx, delay); err != nil {
				return nil, err
			}
		}
		var reply v1.SendMessageReply
		err := r.http.doProto(ctx, http.MethodPost, "/v1/message/send", nil, &v1.SendMessageRequest{
			Topic: req.Topic, MsgType: v1.MsgType(req.Type), Content: req.Content,
			ClientMsgId: clientID, MentionedUserIds: req.MentionedUserIDs,
		}, &reply)
		if err == nil {
			result := &SendResult{
				ClientMessageID: reply.GetClientMsgId(), MessageID: reply.GetMsgId(),
				Timestamp: reply.GetTimestamp(), TopicSeq: reply.GetTopicSeq(),
				Confirmed: reply.GetMsgId() != 0,
			}
			r.remember(req.Topic, clientID, result)
			return result, nil
		}
		lastErr = err
		var apiErr *APIError
		if !errors.As(lastErr, &apiErr) || !apiErr.Retryable {
			return nil, &SendError{ClientMessageID: clientID, Err: lastErr}
		}
	}
	return nil, &SendError{ClientMessageID: clientID, Err: lastErr}
}

func (r *MessagesResource) SendText(ctx context.Context, topic, text string) (*SendResult, error) {
	return r.Send(ctx, SendRequest{Topic: topic, Type: MessageTypeText, Content: []byte(text)})
}

func (r *MessagesResource) SendImage(ctx context.Context, topic, url string) (*SendResult, error) {
	return r.SendMedia(ctx, topic, MessageTypeImage, MediaContent{URL: url})
}

func (r *MessagesResource) SendFile(ctx context.Context, topic, url string) (*SendResult, error) {
	return r.SendMedia(ctx, topic, MessageTypeFile, MediaContent{URL: url})
}

// SendMedia sends an IMAGE/FILE message using the server's JSON media
// contract. Prefer the metadata returned by Files.Upload so file_id is
// present and attachment authorization can be established.
func (r *MessagesResource) SendMedia(ctx context.Context, topic string, typ MessageType, media MediaContent) (*SendResult, error) {
	content, err := json.Marshal(media)
	if err != nil {
		return nil, err
	}
	return r.Send(ctx, SendRequest{Topic: topic, Type: typ, Content: content})
}

// GetByClientID resolves one of the caller's own idempotency keys to the
// durable message. It repairs a lost send receipt without scanning history.
func (r *MessagesResource) GetByClientID(ctx context.Context, topic, clientMessageID string) (*SendResult, error) {
	query := url.Values{}
	query.Set("topic", topic)
	query.Set("clientMsgId", clientMessageID)
	var reply v1.SendMessageReply
	if err := r.http.doProto(ctx, http.MethodGet, "/v1/message/by-client-id", query, nil, &reply); err != nil {
		return nil, err
	}
	return &SendResult{
		ClientMessageID: reply.GetClientMsgId(), MessageID: reply.GetMsgId(),
		Timestamp: reply.GetTimestamp(), TopicSeq: reply.GetTopicSeq(),
		Confirmed: reply.GetMsgId() != 0,
	}, nil
}

// SendBatch sends multiple messages through a bounded client-side pipeline.
// Each request keeps (or is assigned) a stable ClientMessageID before it is
// dispatched; retries always reuse it. Results are returned in request order
// and each item carries either its SendResult or its own error. The overall
// error is non-nil only when ctx is canceled before every request could be
// dispatched.
func (r *MessagesResource) SendBatch(ctx context.Context, requests []SendRequest, opts BatchOptions) ([]BatchSendResult, error) {
	if len(requests) == 0 {
		return []BatchSendResult{}, nil
	}
	limit := opts.MaxInFlight
	if limit <= 0 {
		limit = DefaultSendBatchInFlight
	}
	if limit > MaxSendBatchInFlight {
		limit = MaxSendBatchInFlight
	}
	if limit > len(requests) {
		limit = len(requests)
	}

	prepared := make([]SendRequest, len(requests))
	copy(prepared, requests)
	results := make([]BatchSendResult, len(requests))
	for i := range prepared {
		if prepared[i].ClientMessageID == "" {
			prepared[i].ClientMessageID = NewClientMessageID()
		}
		results[i] = BatchSendResult{Index: i, ClientMessageID: prepared[i].ClientMessageID}
	}

	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(limit)
	for worker := 0; worker < limit; worker++ {
		go func() {
			defer wg.Done()
			for index := range jobs {
				result, err := r.Send(ctx, prepared[index])
				results[index].Result = result
				results[index].Err = err
			}
		}()
	}

	dispatched := 0
feed:
	for index := range prepared {
		select {
		case jobs <- index:
			dispatched++
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()

	if dispatched < len(prepared) {
		err := ctx.Err()
		for index := dispatched; index < len(prepared); index++ {
			results[index].Err = err
		}
		return results, err
	}
	return results, nil
}

// Sync pulls messages after afterSeq until the server reports no more pages or
// maxMessages is reached. It is the client-side recovery path after a dropped
// push.
//
// The returned cursor is the highest TopicSeq actually applied, suitable as
// afterSeq for the next Sync. It deliberately does not use the page's NextSeq:
// the pull API treats LastSeq as "fetch messages with seq > LastSeq", while
// NextSeq points one past the last returned message. Resuming from NextSeq
// would skip the first message of the next page.
func (r *MessagesResource) Sync(ctx context.Context, topic string, afterSeq uint64, maxMessages int32) ([]*Message, uint64, error) {
	if maxMessages <= 0 {
		maxMessages = 200
	}
	out := make([]*Message, 0, maxMessages)
	cursor := afterSeq
	seen := make(map[uint64]struct{}, maxMessages)
	for int32(len(out)) < maxMessages {
		pageSize := maxMessages - int32(len(out))
		if pageSize > 100 {
			pageSize = 100
		}
		page, err := r.Pull(ctx, PullRequest{Topic: topic, LastSeq: cursor, Limit: pageSize, Forward: true})
		if err != nil {
			return out, cursor, err
		}
		if len(page.Messages) == 0 {
			break
		}
		applied := cursor
		for _, message := range page.Messages {
			if message == nil || message.TopicSeq <= cursor {
				continue
			}
			if _, duplicate := seen[message.TopicSeq]; duplicate {
				continue
			}
			if int32(len(out)) >= maxMessages {
				break
			}
			seen[message.TopicSeq] = struct{}{}
			out = append(out, message)
			if message.TopicSeq > applied {
				applied = message.TopicSeq
			}
		}
		if applied <= cursor {
			// The server returned only duplicates or messages behind the
			// cursor. Stop instead of spinning on the same page.
			break
		}
		cursor = applied
		if !page.HasMore || int32(len(out)) >= maxMessages {
			break
		}
	}
	return out, cursor, nil
}

func (r *MessagesResource) Pull(ctx context.Context, req PullRequest) (*PullResult, error) {
	if req.Limit <= 0 {
		req.Limit = 20
	}
	query := url.Values{}
	query.Set("topic", req.Topic)
	query.Set("lastSeq", strconv.FormatUint(req.LastSeq, 10))
	query.Set("limit", strconv.Itoa(int(req.Limit)))
	query.Set("endSeq", strconv.FormatUint(req.EndSeq, 10))
	if req.Forward {
		query.Set("forward", "true")
	}
	var reply v1.PullReply
	if err := r.http.doProto(ctx, http.MethodGet, "/v1/message/pull", query, nil, &reply); err != nil {
		return nil, err
	}
	out := make([]*Message, 0, len(reply.GetMessages()))
	for _, item := range reply.GetMessages() {
		out = append(out, &Message{
			ID: item.GetMsgId(), Topic: item.GetTopic(), SenderID: item.GetSenderId(),
			Type: MessageType(item.GetMsgType()), Content: item.GetContent(),
			Timestamp: item.GetTimestamp(), TopicSeq: item.GetTopicSeq(),
			ClientMessageID: item.GetClientMsgId(), Recalled: item.GetRecalled(),
			Status: MessageStatusDelivered,
		})
	}
	return &PullResult{Messages: out, HasMore: reply.GetHasMore(), NextSeq: reply.GetNextSeq()}, nil
}

// Search performs a keyword search inside one topic. It returns
// ErrSearchUnavailable when the deployment has no search backend.
func (r *MessagesResource) Search(ctx context.Context, req SearchRequest) (*SearchResult, error) {
	if req.Limit <= 0 {
		req.Limit = 20
	}
	query := url.Values{}
	query.Set("topic", req.Topic)
	query.Set("query", req.Query)
	query.Set("senderId", strconv.FormatInt(req.SenderID, 10))
	query.Set("since", strconv.FormatInt(req.Since, 10))
	query.Set("until", strconv.FormatInt(req.Until, 10))
	query.Set("hasFile", strconv.FormatBool(req.HasFile))
	query.Set("limit", strconv.Itoa(int(req.Limit)))
	query.Set("offset", strconv.Itoa(int(req.Offset)))
	var reply v1.SearchMessagesReply
	if err := r.http.doProto(ctx, http.MethodGet, "/v1/message/search", query, nil, &reply); err != nil {
		if IsCode(err, "SEARCH_UNAVAILABLE") {
			return nil, fmt.Errorf("%w: %v", ErrSearchUnavailable, err)
		}
		return nil, err
	}
	out := &SearchResult{HasMore: reply.GetHasMore(), Hits: make([]*SearchHit, 0, len(reply.GetMessages()))}
	for _, hit := range reply.GetMessages() {
		out.Hits = append(out.Hits, &SearchHit{
			MessageID: hit.GetMsgId(), Topic: hit.GetTopic(), TopicSeq: hit.GetTopicSeq(),
			SenderID: hit.GetSenderId(), Timestamp: hit.GetTimestamp(),
			MsgType: MessageType(hit.GetMsgType()), HasFile: hit.GetHasFile(), Snippet: hit.GetSnippet(),
		})
	}
	return out, nil
}

// sendWebSocket publishes through the live connection and waits for the
// server's send receipt, which carries the durable msg_id and topic_seq.
func (r *MessagesResource) sendWebSocket(ctx context.Context, req SendRequest, clientID string) (*SendResult, error) {
	receipts, cancel, err := r.client.Realtime.waitSendReceipt(req.Topic, clientID)
	if err != nil {
		return nil, err
	}
	defer cancel()
	packet := &v1.Packet{
		Cmd: v1.Command_CMD_PUBLISH, Seq: r.client.Realtime.nextSeq(),
		Payload: &v1.Packet_SendReq{SendReq: &v1.SendMessageRequest{
			Topic: req.Topic, MsgType: v1.MsgType(req.Type), Content: req.Content,
			ClientMsgId: clientID, MentionedUserIds: req.MentionedUserIDs,
		}},
	}
	if _, err := r.client.Realtime.request(ctx, packet, 5*time.Second); err != nil {
		return nil, err
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			if result := r.lookupSent(ctx, req.Topic, clientID); result != nil {
				return result, nil
			}
			return &SendResult{ClientMessageID: clientID, Timestamp: time.Now().Unix()}, nil
		case receipt, ok := <-receipts:
			if !ok {
				return nil, ErrConnectionClosed
			}
			if receipt != nil {
				return &SendResult{
					ClientMessageID: receipt.ClientMessageID,
					MessageID:       receipt.MessageID,
					TopicSeq:        receipt.TopicSeq,
					Timestamp:       receipt.Timestamp,
					Confirmed:       true,
				}, nil
			}
		}
	}
}

func (r *MessagesResource) cached(topic, clientID string) *SendResult {
	if topic == "" || clientID == "" {
		return nil
	}
	key := sendCacheKey{topic: topic, clientMessageID: clientID}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.cache[key]
	if !ok || time.Now().After(entry.expires) {
		if ok {
			delete(r.cache, key)
		}
		return nil
	}
	copy := entry.result
	return &copy
}

func (r *MessagesResource) remember(topic, clientID string, result *SendResult) {
	if topic == "" || clientID == "" || result == nil || result.MessageID == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cache == nil {
		r.cache = map[sendCacheKey]cachedSend{}
	}
	if len(r.cache) > 4096 {
		now := time.Now()
		for key, entry := range r.cache {
			if now.After(entry.expires) {
				delete(r.cache, key)
			}
		}
	}
	key := sendCacheKey{topic: topic, clientMessageID: clientID}
	r.cache[key] = cachedSend{result: *result, expires: time.Now().Add(30 * time.Second)}
}

// lookupSent is a fallback for a lost send receipt. It asks the server to
// resolve the sender's idempotency key directly instead of scanning pages. The
// message may already be durable while a receipt is still in flight, so a few
// short retries cover the persistence race. A failure returns nil and the
// caller reports an unconfirmed send.
func (r *MessagesResource) lookupSent(ctx context.Context, topic, clientID string) *SendResult {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	delay := 100 * time.Millisecond
	for attempt := 0; attempt < 3; attempt++ {
		result, err := r.GetByClientID(ctx, topic, clientID)
		if err == nil && result != nil && result.MessageID != 0 {
			return result
		}
		if attempt == 2 {
			break
		}
		if err := sleepContext(ctx, delay); err != nil {
			return nil
		}
		delay *= 2
	}
	return nil
}
