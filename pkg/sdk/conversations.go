package sdk

import (
	"container/list"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"

	v1 "github.com/fyerfyer/nonoka-im/api/im/v1"

	"google.golang.org/protobuf/types/known/emptypb"
)

type ConversationsResource struct {
	http     *apiTransport
	messages *MessagesResource

	// clients is a bounded LRU: clientOrder/clientOrderIndex evict the least
	// recently used topic when the cache reaches maxClients. The cache is
	// intentionally small and stores no conversation state beyond callbacks.
	mu               sync.Mutex
	clients          map[string]*ConversationClient
	clientOrder      *list.List
	clientOrderIndex map[string]*list.Element
	maxClients       int
}

type conversationCacheEntry struct {
	topic  string
	client *ConversationClient
}

// initClientsLocked prepares the LRU structures. It also upgrades a resource
// whose clients map was seeded directly, which keeps manually constructed
// clients (mostly tests and embedders) working.
func (r *ConversationsResource) initClientsLocked() {
	if r.clients == nil {
		r.clients = make(map[string]*ConversationClient)
	}
	if r.clientOrder == nil {
		r.clientOrder = list.New()
	}
	if r.clientOrderIndex == nil {
		r.clientOrderIndex = make(map[string]*list.Element, len(r.clients))
		for topic, client := range r.clients {
			entry := &conversationCacheEntry{topic: topic, client: client}
			r.clientOrderIndex[topic] = r.clientOrder.PushBack(entry)
		}
	}
}

// lookupClientLocked returns a cached client and refreshes its LRU position.
// The caller must hold r.mu.
func (r *ConversationsResource) lookupClientLocked(topic string) *ConversationClient {
	if r.clientOrderIndex != nil {
		if element, ok := r.clientOrderIndex[topic]; ok {
			r.clientOrder.MoveToBack(element)
			return element.Value.(*conversationCacheEntry).client
		}
	}
	if r.clientOrderIndex == nil {
		return r.clients[topic]
	}
	return nil
}

func (r *ConversationsResource) List(ctx context.Context, limit int32, offset int64) ([]Conversation, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	query := url.Values{}
	query.Set("limit", strconv.Itoa(int(limit)))
	query.Set("offset", strconv.FormatInt(offset, 10))
	var reply v1.ListConversationsReply
	if err := r.http.doProto(ctx, http.MethodGet, "/v1/conversations", query, nil, &reply); err != nil {
		return nil, false, err
	}
	out := make([]Conversation, 0, len(reply.GetConversations()))
	for _, conv := range reply.GetConversations() {
		out = append(out, Conversation{
			Topic: conv.GetTopic(), Type: conv.GetType(), PeerID: conv.GetPeerId(),
			PeerUsername: conv.GetPeerUsername(), LastMsgPreview: conv.GetLastMsgPreview(),
			LastMsgAt: conv.GetLastMsgAt(), LastSeq: conv.GetLastSeq(),
			LastReadSeq: conv.GetLastReadSeq(), UnreadCount: conv.GetUnreadCount(),
		})
	}
	return out, reply.GetHasMore(), nil
}

func (r *ConversationsResource) MarkRead(ctx context.Context, topic string) error {
	return r.MarkReadUpTo(ctx, topic, 0)
}

// MarkReadUpTo advances the read cursor through upToSeq. Zero means "all
// durable messages at the time of the call". Partial cursors are accounted
// against actual stored messages, not sequence gaps.
func (r *ConversationsResource) MarkReadUpTo(ctx context.Context, topic string, upToSeq uint64) error {
	body := &v1.MarkConversationReadRequest{Topic: topic, UpToSeq: upToSeq}
	return r.http.doProto(ctx, http.MethodPost, fmt.Sprintf("/v1/conversations/%s/read", topic), nil, body, &emptypb.Empty{})
}
