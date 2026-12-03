package sdk

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Client is the single entry point of the SDK. Resources are grouped by
// domain; Realtime is optional and only needed for live events.
type Client struct {
	mu         sync.RWMutex
	cfg        Config
	http       *apiTransport
	dispatcher *eventDispatcher

	// loopDone is closed when dispatchLoop returns. closeTimeout bounds the
	// Close wait; zero uses defaultCloseWait.
	loopDone     chan struct{}
	closeTimeout time.Duration
	closeOnce    sync.Once
	closeErr     error

	Auth          *AuthResource
	Users         *UsersResource
	Conversations *ConversationsResource
	Messages      *MessagesResource
	Groups        *GroupsResource
	Files         *FilesResource
	Agents        *AgentsResource
	Models        *ModelsResource
	Quotas        *QuotasResource
	Audit         *AuditResource
	MCP           *MCPResource
	Skills        *SkillsResource
	Runs          *RunsResource
	Realtime      *RealtimeClient
}

// New creates an SDK client. A BaseURL and a TokenSource (or WithToken) are
// required for authenticated APIs.
func New(cfg Config, opts ...Option) (*Client, error) {
	for _, opt := range opts {
		opt(&cfg)
	}
	cfg = cfg.withDefaults()
	if strings.TrimSpace(cfg.BaseURL) == "" {
		return nil, fmt.Errorf("%w: base URL is required", ErrInvalidConfiguration)
	}
	client := &Client{
		cfg:      cfg,
		http:     newAPITransport(cfg.BaseURL, cfg.HTTPClient, cfg.TokenSource, cfg.UserAgent),
		loopDone: make(chan struct{}),
	}
	client.Messages = &MessagesResource{http: client.http, client: client}
	client.Auth = &AuthResource{http: client.http}
	client.Users = &UsersResource{http: client.http}
	client.Conversations = &ConversationsResource{
		http: client.http, messages: client.Messages, clients: map[string]*ConversationClient{},
		maxClients: DefaultConversationCacheSize,
	}
	client.Groups = &GroupsResource{http: client.http}
	client.Files = &FilesResource{http: client.http}
	client.Agents = &AgentsResource{http: client.http}
	client.Models = &ModelsResource{http: client.http}
	client.Quotas = &QuotasResource{http: client.http}
	client.Audit = &AuditResource{http: client.http}
	client.MCP = &MCPResource{http: client.http}
	client.Skills = &SkillsResource{http: client.http}
	client.Runs = &RunsResource{http: client.http, client: client}
	client.Realtime = newRealtimeClient(cfg, client.http)
	if !cfg.Realtime.InlineDispatch {
		client.dispatcher = newEventDispatcher(
			cfg.Realtime.DispatcherWorkers,
			cfg.Realtime.DispatcherQueue,
			client.dispatchConversationEvent,
			client.Realtime.noteDispatcherDrop,
		)
	}
	go client.dispatchLoop()
	return client, nil
}

// Connect opens the realtime WebSocket connection. It is optional for
// server-side agents that only use HTTP APIs.
func (c *Client) Connect(ctx context.Context) error {
	if c.Realtime == nil {
		return fmt.Errorf("%w: realtime is not configured", ErrInvalidConfiguration)
	}
	return c.Realtime.Connect(ctx)
}

// Close releases the client. It is idempotent and safe to call from multiple
// goroutines: the first call performs the shutdown and later calls return the
// same error.
//
// Close stops realtime reconnect/heartbeat work, closes subscriptions and the
// WebSocket, stops the callback dispatcher, and waits for the realtime pump,
// dispatch loop and dispatcher workers to exit. The wait is bounded by
// defaultCloseWait (currently 2 seconds) so a user callback or hook that
// blocks cannot make Close hang forever; such a callback may still keep its
// own goroutine alive after Close returns. Conversation callbacks and realtime
// hooks must therefore stay short and must not block.
//
// A Client cannot be reused after Close.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		timeout := c.closeTimeout
		if timeout <= 0 {
			timeout = defaultCloseWait
		}
		deadline := time.Now().Add(timeout)
		if c.Realtime != nil {
			c.closeErr = c.Realtime.closeWithTimeout(time.Until(deadline))
		}
		if c.dispatcher != nil {
			c.dispatcher.close()
		}
		// dispatchLoop exits once realtime closes its event subscription. If
		// it was never started (a manually constructed Client) the nil channel
		// is treated as already done.
		waitForDone(c.loopDone, time.Until(deadline))
		if c.dispatcher != nil {
			waitForWaitGroup(&c.dispatcher.done, time.Until(deadline))
		}
		if c.http != nil {
			// The SDK does not own a custom transport's lifecycle, but releasing
			// idle sockets is always safe and matches the documented Close behavior.
			c.http.CloseIdleConnections()
		}
	})
	return c.closeErr
}

// Config returns the effective client configuration. TokenSource is an
// interface and may hold a secret; callers should not log it.
func (c *Client) Config() Config {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cfg
}

// UserID returns the user encoded in the current access token, or zero.
func (c *Client) UserID() int64 {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	source := c.cfg.TokenSource
	c.mu.RUnlock()
	if source == nil {
		return 0
	}
	token, err := source.Token(context.Background())
	if err != nil {
		return 0
	}
	return userIDFromToken(token)
}

// UpdateToken replaces the token source with a fixed token. It is safe to
// call concurrently with in-flight HTTP and realtime operations.
func (c *Client) UpdateToken(token string) {
	source := StaticToken(token)
	c.mu.Lock()
	c.cfg.TokenSource = source
	c.mu.Unlock()
	if c.http != nil {
		c.http.SetTokenSource(source)
	}
	if c.Realtime != nil {
		c.Realtime.setTokenSource(source)
	}
}

// IsConnected reports whether the realtime WebSocket is open and authed.
func (c *Client) IsConnected() bool {
	return c != nil && c.Realtime != nil && c.Realtime.IsConnected()
}

// IsAuthed is an alias for IsConnected; both require a completed auth handshake.
func (c *Client) IsAuthed() bool { return c.IsConnected() }

// ConnectionState returns the last realtime state.
func (c *Client) ConnectionState() string {
	if c == nil || c.Realtime == nil {
		return "uninitialized"
	}
	return c.Realtime.State()
}

// httpClient exposes the authenticated JSON transport to subresources.
func (c *Client) httpClient() *apiTransport { return c.http }
