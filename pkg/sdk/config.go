package sdk

import (
	"net/http"
	"time"
)

const (
	// DefaultDispatcherWorkers is the number of keyed dispatcher workers used
	// for ConversationClient callbacks.
	DefaultDispatcherWorkers = 4
	// DefaultDispatcherQueue is the per-worker callback queue capacity.
	DefaultDispatcherQueue = 256
	// DefaultSubscriberBuffer is the default Realtime event subscription
	// buffer. Use SubscribeWithBuffer to tune slow producers.
	DefaultSubscriberBuffer = 256
	// DefaultConversationCacheSize bounds the topic-scoped ConversationClient
	// cache behind ConversationsResource.Get. The least recently used topic is
	// evicted together with its callbacks.
	DefaultConversationCacheSize = 1024
	// DefaultTopicSeqCacheSize bounds the per-topic gap tracker. The least
	// recently pushed topic is evicted; a later push re-seeds its tracker.
	DefaultTopicSeqCacheSize = 4096
)

// RealtimeConfig controls the WebSocket client. AutoReconnect/AutoAck are
// explicit booleans; use the constructor defaults and override only when
// needed.
type RealtimeConfig struct {
	GatewayURLs []string
	// Origin is sent on the WebSocket handshake. Browser clients set it
	// automatically; server-side SDK clients must set it when the gateway has
	// a non-empty allowed_origins list.
	Origin               string
	DeviceID             string
	HeartbeatInterval    time.Duration
	HeartbeatTimeout     time.Duration
	ReconnectInterval    time.Duration
	MaxReconnectDelay    time.Duration
	MaxReconnectAttempts int
	// DialTimeout bounds one WebSocket handshake attempt. Values <= 0 use 10s.
	DialTimeout          time.Duration
	DisableAutoReconnect bool
	DisableAutoAck       bool

	// InlineDispatch executes ConversationClient callbacks on the SDK event
	// loop instead of the keyed worker pool. It is intended for tests and
	// special cases; leave false for production so a slow callback cannot
	// delay later events.
	InlineDispatch bool
	// DispatcherWorkers is the number of keyed callback workers. Events for
	// one topic always run on the same worker and stay ordered; different
	// topics may run concurrently. Values <= 0 use DefaultDispatcherWorkers.
	DispatcherWorkers int
	// DispatcherQueue is the per-worker bounded callback queue. A full queue
	// drops events, increments RealtimeStats.DroppedEvents and invokes the
	// OnDrop hook. Values <= 0 use DefaultDispatcherQueue.
	DispatcherQueue int
	// Hooks receives optional realtime observability callbacks. Hooks run on
	// SDK event/dispatch goroutines and must never block.
	Hooks RealtimeHooks
}

func DefaultRealtimeConfig() RealtimeConfig {
	return RealtimeConfig{
		DeviceID:          "sdk-default",
		HeartbeatInterval: 30 * time.Second,
		HeartbeatTimeout:  60 * time.Second,
		ReconnectInterval: 1 * time.Second,
		MaxReconnectDelay: 30 * time.Second,
		DialTimeout:       10 * time.Second,
		DispatcherWorkers: DefaultDispatcherWorkers,
		DispatcherQueue:   DefaultDispatcherQueue,
	}
}

// Config configures a Client.
type Config struct {
	BaseURL     string
	TokenSource TokenSource
	// HTTPClient is optional. When nil, the SDK creates a client with
	// Timeout and owns its connection pool. A caller-supplied client is used
	// as-is: Timeout is not applied and the caller keeps ownership of its
	// transport and timeout settings.
	HTTPClient *http.Client
	UserAgent  string
	// Timeout is used only for the HTTP client the SDK creates when
	// HTTPClient is nil. Set HTTPClient.Timeout instead when supplying your
	// own client. Values <= 0 use 30s.
	Timeout  time.Duration
	Realtime RealtimeConfig
}

// Option mutates a Config.
type Option func(*Config)

func WithBaseURL(baseURL string) Option         { return func(c *Config) { c.BaseURL = baseURL } }
func WithToken(token string) Option             { return func(c *Config) { c.TokenSource = StaticToken(token) } }
func WithTokenSource(source TokenSource) Option { return func(c *Config) { c.TokenSource = source } }
func WithHTTPClient(client *http.Client) Option { return func(c *Config) { c.HTTPClient = client } }
func WithUserAgent(agent string) Option         { return func(c *Config) { c.UserAgent = agent } }

// WithTimeout sets the timeout for the HTTP client the SDK creates. It has no
// effect when WithHTTPClient is also used; set that client's Timeout directly.
func WithTimeout(timeout time.Duration) Option { return func(c *Config) { c.Timeout = timeout } }

func WithRealtime(cfg RealtimeConfig) Option { return func(c *Config) { c.Realtime = cfg } }

func (c Config) withDefaults() Config {
	if c.Timeout <= 0 {
		c.Timeout = 30 * time.Second
	}
	if c.HTTPClient == nil {
		c.HTTPClient = &http.Client{Timeout: c.Timeout}
	}
	if c.UserAgent == "" {
		c.UserAgent = "nonoka-sdk-go/1"
	}
	// Fill each field independently. Replacing the whole Realtime struct when
	// DeviceID is empty silently erased GatewayURLs/DisableAutoReconnect and
	// other caller-provided options.
	if c.Realtime.DeviceID == "" {
		c.Realtime.DeviceID = "sdk-default"
	}
	if c.Realtime.HeartbeatInterval <= 0 {
		c.Realtime.HeartbeatInterval = 30 * time.Second
	}
	if c.Realtime.HeartbeatTimeout <= 0 {
		c.Realtime.HeartbeatTimeout = 60 * time.Second
	}
	if c.Realtime.ReconnectInterval <= 0 {
		c.Realtime.ReconnectInterval = time.Second
	}
	if c.Realtime.MaxReconnectDelay <= 0 {
		c.Realtime.MaxReconnectDelay = 30 * time.Second
	}
	if c.Realtime.DialTimeout <= 0 {
		c.Realtime.DialTimeout = 10 * time.Second
	}
	if c.Realtime.DispatcherWorkers <= 0 {
		c.Realtime.DispatcherWorkers = DefaultDispatcherWorkers
	}
	if c.Realtime.DispatcherQueue <= 0 {
		c.Realtime.DispatcherQueue = DefaultDispatcherQueue
	}
	return c
}
