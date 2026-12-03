package runtimecache

import (
	"context"
	"fmt"

	"github.com/fyerfyer/nonoka-im/internal/agent/domain"
	"github.com/fyerfyer/nonoka-im/internal/agent/executor"
	"github.com/fyerfyer/nonoka-im/internal/agent/port"
)

// Store wraps the executor persistence surface and caches agent/version
// reads. All other methods pass through to the durable store.
type Store struct {
	executor.Store
	Cache *Cache
}

func WrapStore(store executor.Store, cache *Cache) *Store {
	if store == nil {
		return nil
	}
	return &Store{Store: store, Cache: cache}
}

func (s *Store) GetAgent(ctx context.Context, id int64) (*domain.Agent, error) {
	value, err := s.Cache.get(ctx, "agent", fmt.Sprintf("agent:%d", id), s.Cache.opts.AgentTTL, func(ctx context.Context) (any, error) {
		return s.Store.GetAgent(ctx, id)
	})
	if err != nil {
		return nil, err
	}
	agent, _ := value.(*domain.Agent)
	if agent == nil {
		return nil, domain.ErrAgentNotFound
	}
	return agent, nil
}

func (s *Store) GetVersion(ctx context.Context, agentID, version int64) (*domain.AgentVersion, error) {
	key := fmt.Sprintf("version:%d:%d", agentID, version)
	value, err := s.Cache.get(ctx, "version", key, s.Cache.opts.AgentTTL, func(ctx context.Context) (any, error) {
		return s.Store.GetVersion(ctx, agentID, version)
	})
	if err != nil {
		return nil, err
	}
	resolved, _ := value.(*domain.AgentVersion)
	if resolved == nil {
		return nil, domain.ErrVersionNotFound
	}
	return resolved, nil
}

// Registry wraps the MCP registry reads used during version resolution.
type Registry struct {
	executor.Registry
	Cache *Cache
}

func WrapRegistry(registry executor.Registry, cache *Cache) *Registry {
	if registry == nil {
		return nil
	}
	return &Registry{Registry: registry, Cache: cache}
}

func (r *Registry) GetServerByID(ctx context.Context, id uint64) (*domain.MCPServer, error) {
	value, err := r.Cache.get(ctx, "mcp", fmt.Sprintf("mcp:%d", id), r.Cache.opts.MCPTTL, func(ctx context.Context) (any, error) {
		return r.Registry.GetServerByID(ctx, id)
	})
	if err != nil {
		return nil, err
	}
	server, _ := value.(*domain.MCPServer)
	if server == nil {
		return nil, domain.ErrMCPNotFound
	}
	return server, nil
}

func (r *Registry) GetTool(ctx context.Context, serverID uint64, name string) (*domain.MCPTool, error) {
	key := fmt.Sprintf("mcp:%d:tool:%s", serverID, name)
	value, err := r.Cache.get(ctx, "mcp", key, r.Cache.opts.MCPTTL, func(ctx context.Context) (any, error) {
		return r.Registry.GetTool(ctx, serverID, name)
	})
	if err != nil {
		return nil, err
	}
	tool, _ := value.(*domain.MCPTool)
	if tool == nil {
		return nil, domain.ErrMCPNotFound
	}
	return tool, nil
}

// Models wraps the model endpoint resolver.
type Models struct {
	executor.ModelResolver
	Cache *Cache
}

func WrapModels(models executor.ModelResolver, cache *Cache) *Models {
	if models == nil {
		return nil
	}
	return &Models{ModelResolver: models, Cache: cache}
}

func (m *Models) ResolveForRun(ctx context.Context, agentID, modelID int64) (port.ModelEndpoint, error) {
	key := fmt.Sprintf("model:%d:%d", agentID, modelID)
	value, err := m.Cache.get(ctx, "model", key, m.Cache.opts.ModelTTL, func(ctx context.Context) (any, error) {
		return m.ModelResolver.ResolveForRun(ctx, agentID, modelID)
	})
	if err != nil {
		return port.ModelEndpoint{}, err
	}
	endpoint, ok := value.(port.ModelEndpoint)
	if !ok {
		return port.ModelEndpoint{}, fmt.Errorf("runtime cache: model endpoint has unexpected type %T", value)
	}
	return endpoint, nil
}
