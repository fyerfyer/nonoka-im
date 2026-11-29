// Package gatewayregistry owns the Redis keys and discovery queries shared by
// the gateway registry, dispatch endpoint and msgworker router. Keeping one
// implementation prevents the two former copies from drifting on TTL, key
// format or session parsing.
package gatewayregistry

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// NodesKey is the Redis set of gateway node IDs.
	NodesKey = "im:gateway:nodes"
	// NodeKeyFormat is the per-node Redis hash; use NodeKey to build it.
	NodeKeyFormat = "im:gateway:%s"
	// SessionChangeChannel is the Redis Pub/Sub channel for session changes.
	SessionChangeChannel = "im:session:changes"
)

// Node is one discovered gateway instance.
type Node struct {
	NodeID    string
	URL       string
	GrpcAddr  string
	ConnCount int
	UpdatedAt time.Time
}

// NodeKey returns the Redis hash key for one gateway node.
func NodeKey(nodeID string) string {
	return fmt.Sprintf(NodeKeyFormat, nodeID)
}

// GetAliveNodes returns gateway nodes whose heartbeat is within the TTL window.
// It uses one SMembers plus a single pipeline of HGetAll calls; the dispatch
// endpoint is hit during reconnect storms, so per-node round-trips multiply.
func GetAliveNodes(ctx context.Context, client redis.UniversalClient, nodeTTL time.Duration) ([]*Node, error) {
	nodeIDs, err := client.SMembers(ctx, NodesKey).Result()
	if err != nil {
		return nil, fmt.Errorf("smembers failed: %w", err)
	}
	if len(nodeIDs) == 0 {
		return nil, nil
	}

	cutoff := time.Now().Add(-nodeTTL).Unix()
	pipe := client.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(nodeIDs))
	for i, id := range nodeIDs {
		cmds[i] = pipe.HGetAll(ctx, NodeKey(id))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("pipeline gateway node metadata: %w", err)
	}

	nodes := make([]*Node, 0, len(nodeIDs))
	for i, id := range nodeIDs {
		vals, err := cmds[i].Result()
		if err != nil || len(vals) == 0 {
			continue
		}
		heartbeat, _ := strconv.ParseInt(vals["heartbeat"], 10, 64)
		if heartbeat < cutoff {
			continue
		}
		conns, _ := strconv.Atoi(vals["conns"])
		nodes = append(nodes, &Node{
			NodeID: id, URL: vals["url"], GrpcAddr: vals["grpc_addr"],
			ConnCount: conns, UpdatedAt: time.Unix(heartbeat, 0),
		})
	}
	return nodes, nil
}

// SessionKey returns the Redis key storing a user's current gateway node.
func SessionKey(userID int64) string {
	return fmt.Sprintf("im:session:{%d}", userID)
}

// DeviceSessionKey returns the Redis hash storing device -> node|conn.
func DeviceSessionKey(userID int64) string {
	return fmt.Sprintf("im:session:{%d}:devices", userID)
}

// SessionValue encodes the node and connection IDs stored in the device hash.
func SessionValue(nodeID, connID string) string {
	return nodeID + "|" + connID
}

// SessionNodeID accepts both the current node|connection format and legacy
// node-only values so rolling upgrades do not interrupt routing.
func SessionNodeID(value string) string {
	nodeID, _, _ := strings.Cut(value, "|")
	return nodeID
}
