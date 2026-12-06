package realtime

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	pb "github.com/fyerfyer/nonoka-im/api/im/v1"
	"github.com/fyerfyer/nonoka-im/internal/metrics"
	"github.com/go-kratos/kratos/v2/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// InternalPushTokenHeader authenticates trusted Agent Worker -> Gateway run
// event pushes. It is deliberately separate from user JWTs.
const InternalPushTokenHeader = "x-nonoka-internal-token"

func internalPushContext(ctx context.Context) context.Context {
	token := os.Getenv("INTERNAL_PUSH_TOKEN")
	if token == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, InternalPushTokenHeader, token)
}

const (
	// maxDynamicConnAge is the maximum lifetime of a dynamically discovered gateway
	// connection. Older connections are closed and recreated to prevent fd leaks
	// when gateway nodes are replaced frequently.
	maxDynamicConnAge = 30 * time.Minute

	// dynamicDialTimeout bounds one dial to a discovered gateway. A terminating
	// gateway pod can remain in the alive-node cache briefly; a short timeout
	// keeps one dead address from holding a push shard.
	dynamicDialTimeout = 2 * time.Second

	// dynamicFailureCooldown suppresses repeated dials to an address that just
	// failed. The router's alive-node cache is also short-lived, so this is a
	// belt-and-braces bound rather than a second discovery system.
	dynamicFailureCooldown = 10 * time.Second

	// dynamicConnGCInterval bounds how often idle/expired dynamic gateway
	// connections and stale cooldowns are reaped. getOrCreateDynamicConn only
	// sees addresses that are still being routed; a replaced gateway that is
	// never selected again otherwise keeps its fd until Close.
	dynamicConnGCInterval = time.Minute
)

// gatewayConn holds a connection to a single gateway node.
type gatewayConn struct {
	addr      string
	client    pb.PushServiceClient
	conn      *grpc.ClientConn
	createdAt time.Time
}

// GatewayPusher pushes messages to online users via Gateway's gRPC PushService.
// It supports two modes:
//  1. Static address list (backward compatible): tries every configured gateway.
//  2. Dynamic routing: when a Router is configured, it resolves each user
//     to the gateway node hosting their device sessions and pushes only to those
//     nodes, avoiding O(#gateways) broadcast amplification.
type GatewayPusher struct {
	// staticConns are pre-configured gateway connections used when no router is set.
	staticConns []*gatewayConn

	// router resolves user -> gateway node using Redis session index.
	router Router

	// dynamicConns are connections to gateway nodes discovered via the router.
	dynamicConns map[string]*gatewayConn // addr -> conn
	// dynamicFailUntil suppresses repeated dials to a gateway address that just
	// failed. A crashed gateway stays in the router through the alive-node
	// cache TTL; without this cooldown every push would wait the dial timeout.
	dynamicFailUntil map[string]time.Time
	dynamicMu        sync.RWMutex
	closed           bool
	// dynamicGCInterval is a test seam; zero means dynamicConnGCInterval.
	dynamicGCInterval time.Duration
	gcStopCh          chan struct{}
	gcDoneCh          chan struct{}
	gcStopOnce        sync.Once

	metrics *metrics.Metrics
	log     *log.Helper
	connMu  sync.RWMutex
}

// NewGatewayPusher creates a new GatewayPusher with support for multiple gateway addresses.
// The provided addresses are used as static fallback when no GatewayRouter is configured.
func NewGatewayPusher(gatewayAddrs []string, logger log.Logger, m ...*metrics.Metrics) (*GatewayPusher, error) {
	if len(gatewayAddrs) == 0 {
		return nil, fmt.Errorf("at least one gateway address is required")
	}

	p := &GatewayPusher{
		log:              log.NewHelper(logger),
		dynamicConns:     make(map[string]*gatewayConn),
		dynamicFailUntil: make(map[string]time.Time),
	}
	if len(m) > 0 {
		p.metrics = m[0]
	}
	p.startDynamicConnGC()

	for _, addr := range gatewayAddrs {
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			p.Close()
			return nil, fmt.Errorf("connect to gateway %s: %w", addr, err)
		}
		p.staticConns = append(p.staticConns, &gatewayConn{
			addr:      addr,
			client:    pb.NewPushServiceClient(conn),
			conn:      conn,
			createdAt: time.Now(),
		})
	}

	return p, nil
}

// SetRouter enables dynamic user-to-node routing. Must be called before the first push.
func (p *GatewayPusher) SetRouter(router Router) {
	p.dynamicMu.Lock()
	defer p.dynamicMu.Unlock()
	p.router = router
}

func (p *GatewayPusher) getRouter() Router {
	p.dynamicMu.RLock()
	defer p.dynamicMu.RUnlock()
	return p.router
}

// PushToUser delivers a message to a single user.
// When a router is configured, it pushes only to the node hosting the user's session.
// If the router fails (e.g., Redis unavailable), it falls back to the static gateway list.
func (p *GatewayPusher) PushToUser(ctx context.Context, userID int64, msg *pb.MessagePush) (int32, error) {
	ctx = internalPushContext(ctx)
	start := time.Now()
	if p.metrics != nil {
		defer func() { p.metrics.ObserveGrpcPushLatency(time.Since(start).Seconds()) }()
		p.metrics.IncPushAttempts()
	}

	if p.getRouter() != nil {
		nodeMap, err := p.getRouter().ResolveUserNodes(ctx, []int64{userID})
		if err != nil {
			p.log.Warnf("router resolve failed, falling back to static gateways: %v", err)
			return p.pushToUserStatic(ctx, userID, msg)
		}
		aliveMap, err := p.getRouter().GetAliveNodesMap(ctx)
		if err != nil {
			p.log.Warnf("router alive nodes failed, falling back to static gateways: %v", err)
			return p.pushToUserStatic(ctx, userID, msg)
		}
		var delivered int32
		for nodeID := range nodeMap {
			node, ok := aliveMap[nodeID]
			if !ok || node.GrpcAddr == "" {
				continue
			}
			gc, err := p.getOrCreateDynamicConn(ctx, node.GrpcAddr)
			if err != nil {
				p.log.Warnf("connect to gateway %s failed: %v", node.GrpcAddr, err)
				continue
			}
			resp, err := gc.client.PushToUser(ctx, &pb.PushToUserRequest{
				UserId:  userID,
				Message: msg,
			})
			if err != nil {
				p.log.Warnf("push to user %d via gateway %s failed: %v", userID, node.GrpcAddr, err)
				p.markDynamicFailure(node.GrpcAddr)
				continue
			}
			delivered += resp.GetDeliveredCount()
		}
		if delivered > 0 {
			return delivered, nil
		}
		return 0, fmt.Errorf("push to user %d failed: no online session or reachable gateway", userID)
	}

	return p.pushToUserStatic(ctx, userID, msg)
}

// PushRunEventsToUser delivers an ordered batch of transient agent run events
// to one user's online devices. It follows the same routing/fallback rules as
// message push.
func (p *GatewayPusher) PushRunEventsToUser(ctx context.Context, userID int64, events []RunEvent) (int32, error) {
	if len(events) == 0 {
		return 0, nil
	}
	ctx = internalPushContext(ctx)
	req := &pb.PushRunEventsToUserRequest{UserId: userID, Events: runEventsToProto(events)}
	if p.getRouter() != nil {
		nodeMap, err := p.getRouter().ResolveUserNodes(ctx, []int64{userID})
		if err == nil {
			aliveMap, aliveErr := p.getRouter().GetAliveNodesMap(ctx)
			if aliveErr == nil {
				var delivered int32
				for nodeID := range nodeMap {
					node, ok := aliveMap[nodeID]
					if !ok || node.GrpcAddr == "" {
						continue
					}
					gc, err := p.getOrCreateDynamicConn(ctx, node.GrpcAddr)
					if err != nil {
						continue
					}
					resp, err := gc.client.PushRunEventsToUser(ctx, req)
					if err == nil {
						delivered += resp.GetDeliveredCount()
					} else {
						p.markDynamicFailure(node.GrpcAddr)
					}
				}
				if delivered > 0 {
					return delivered, nil
				}
				return 0, fmt.Errorf("push run events to user %d failed: no online session", userID)
			}
		}
	}
	p.connMu.RLock()
	conns := make([]*gatewayConn, len(p.staticConns))
	copy(conns, p.staticConns)
	p.connMu.RUnlock()
	var delivered int32
	for _, gc := range conns {
		resp, err := gc.client.PushRunEventsToUser(ctx, req)
		if err == nil {
			delivered += resp.GetDeliveredCount()
		}
	}
	if delivered > 0 {
		return delivered, nil
	}
	return 0, fmt.Errorf("push run events to user %d failed on all gateways", userID)
}

// runEventsToProto converts a batch once so retries/routing reuse the same
// protobuf messages.
func runEventsToProto(events []RunEvent) []*pb.AgentRunEvent {
	out := make([]*pb.AgentRunEvent, len(events))
	for i := range events {
		out[i] = events[i].ToProto()
	}
	return out
}

// PushBotStreamEventToUser delivers a transient external-bot reply stream event
// to one user's online devices.
func (p *GatewayPusher) PushBotStreamEventToUser(ctx context.Context, userID int64, event BotStreamEvent) (int32, error) {
	ctx = internalPushContext(ctx)
	req := &pb.PushBotStreamEventToUserRequest{UserId: userID, Event: event.ToProto()}
	if p.getRouter() != nil {
		nodeMap, err := p.getRouter().ResolveUserNodes(ctx, []int64{userID})
		if err == nil {
			aliveMap, aliveErr := p.getRouter().GetAliveNodesMap(ctx)
			if aliveErr == nil {
				var delivered int32
				for nodeID := range nodeMap {
					node, ok := aliveMap[nodeID]
					if !ok || node.GrpcAddr == "" {
						continue
					}
					gc, err := p.getOrCreateDynamicConn(ctx, node.GrpcAddr)
					if err != nil {
						continue
					}
					resp, err := gc.client.PushBotStreamEventToUser(ctx, req)
					if err == nil {
						delivered += resp.GetDeliveredCount()
					} else {
						p.markDynamicFailure(node.GrpcAddr)
					}
				}
				if delivered > 0 {
					return delivered, nil
				}
				return 0, fmt.Errorf("push bot stream event to user %d failed: no online session", userID)
			}
		}
	}
	p.connMu.RLock()
	conns := make([]*gatewayConn, len(p.staticConns))
	copy(conns, p.staticConns)
	p.connMu.RUnlock()
	var delivered int32
	for _, gc := range conns {
		resp, err := gc.client.PushBotStreamEventToUser(ctx, req)
		if err == nil {
			delivered += resp.GetDeliveredCount()
		}
	}
	if delivered > 0 {
		return delivered, nil
	}
	return 0, fmt.Errorf("push bot stream event to user %d failed on all gateways", userID)
}

// pushToUserStatic pushes to a single user using the static gateway list.
func (p *GatewayPusher) pushToUserStatic(ctx context.Context, userID int64, msg *pb.MessagePush) (int32, error) {

	req := &pb.PushToUserRequest{
		UserId:  userID,
		Message: msg,
	}

	p.connMu.RLock()
	conns := make([]*gatewayConn, len(p.staticConns))
	copy(conns, p.staticConns)
	p.connMu.RUnlock()

	var delivered int32
	for _, gc := range conns {
		resp, err := gc.client.PushToUser(ctx, req)
		if err != nil {
			p.log.Warnf("push to user %d via gateway %s failed: %v", userID, gc.addr, err)
			continue
		}
		delivered += resp.GetDeliveredCount()
	}
	if delivered > 0 {
		return delivered, nil
	}
	return 0, fmt.Errorf("push to user %d failed on all gateways", userID)
}

// BatchPushToUsers delivers a message to multiple users.
// With a router, it groups users by gateway node and pushes only to nodes that
// host at least one target user. Without a router, it falls back to broadcasting
// to all statically configured gateways.
func (p *GatewayPusher) BatchPushToUsers(ctx context.Context, userIDs []int64, msg *pb.MessagePush) (int32, []int64, error) {
	ctx = internalPushContext(ctx)
	if len(userIDs) == 0 {
		return 0, nil, nil
	}
	if p.metrics != nil {
		p.metrics.IncPushAttempts()
		defer func(start time.Time) {
			p.metrics.ObserveGrpcPushLatency(time.Since(start).Seconds())
		}(time.Now())
	}

	if p.getRouter() != nil {
		return p.batchPushWithRouting(ctx, userIDs, msg)
	}

	return p.batchPushStatic(ctx, userIDs, msg)
}

// BatchPushMessages delivers an ordered batch of same-topic messages to a
// shared recipient set. It is the transport counterpart of the gateway's
// internal BatchPushMessages RPC. Messages are sent in slice order so each
// user's connection sees topic_seq order preserved.
func (p *GatewayPusher) BatchPushMessages(ctx context.Context, topic string, msgs []*pb.MessagePush, userIDs []int64) (int32, []int64, error) {
	ctx = internalPushContext(ctx)
	if len(msgs) == 0 || len(userIDs) == 0 {
		return 0, nil, nil
	}
	if p.metrics != nil {
		p.metrics.IncPushBatch()
		p.metrics.ObservePushBatchSize(float64(len(msgs)))
		start := time.Now()
		defer func() {
			p.metrics.ObserveGrpcPushLatency(time.Since(start).Seconds())
		}()
	}

	if p.getRouter() != nil {
		return p.batchPushMessagesWithRouting(ctx, topic, msgs, userIDs)
	}
	return p.batchPushMessagesStatic(ctx, topic, msgs, userIDs)
}

type batchNodePush struct {
	nodeID string
	ids    []int64
}

// batchPushMessagesWithRouting groups recipients by gateway node and sends one
// ordered batch per node. Old gateways that return Unimplemented fall back to
// per-message BatchPushToUsers on that node only.
func (p *GatewayPusher) batchPushMessagesWithRouting(ctx context.Context, topic string, msgs []*pb.MessagePush, userIDs []int64) (int32, []int64, error) {
	aliveNodes, err := p.getRouter().GetAliveNodes(ctx)
	if err != nil {
		p.log.Warnf("router get alive nodes failed, falling back to static gateways: %v", err)
		return p.batchPushMessagesStatic(ctx, topic, msgs, userIDs)
	}

	nodeMap, err := p.getRouter().ResolveUserNodesWithNodes(ctx, userIDs, aliveNodes)
	if err != nil {
		p.log.Warnf("router resolve user nodes failed, falling back to static gateways: %v", err)
		return p.batchPushMessagesStatic(ctx, topic, msgs, userIDs)
	}

	aliveMap := make(map[string]*GatewayNodeInfo, len(aliveNodes))
	for _, n := range aliveNodes {
		aliveMap[n.NodeID] = n
	}

	var totalDelivered int32
	var failedUserIDs []int64
	nodePushes := make([]batchNodePush, 0, len(nodeMap))
	for nodeID, ids := range nodeMap {
		node, ok := aliveMap[nodeID]
		if !ok || node.GrpcAddr == "" {
			p.log.Warnf("no grpc address for gateway node %s, marking %d users failed", nodeID, len(ids))
			failedUserIDs = append(failedUserIDs, ids...)
			continue
		}
		nodePushes = append(nodePushes, batchNodePush{nodeID: nodeID, ids: ids})
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, np := range nodePushes {
		wg.Add(1)
		go func(np batchNodePush) {
			defer wg.Done()
			node := aliveMap[np.nodeID]

			gc, err := p.getOrCreateDynamicConn(ctx, node.GrpcAddr)
			if err != nil {
				p.log.Warnf("connect to gateway %s failed: %v", node.GrpcAddr, err)
				mu.Lock()
				failedUserIDs = append(failedUserIDs, np.ids...)
				mu.Unlock()
				return
			}

			resp, err := gc.client.BatchPushMessages(ctx, &pb.BatchPushMessagesRequest{
				Topic: topic, Messages: msgs, UserIds: np.ids,
			})
			if status.Code(err) == codes.Unimplemented {
				if p.metrics != nil {
					p.metrics.IncPushBatchFallback()
				}
				delivered, failed, fallbackErr := p.batchPushMessagesPerMessage(ctx, gc.client, np.ids, msgs)
				mu.Lock()
				totalDelivered += delivered
				if fallbackErr != nil || len(failed) > 0 {
					failedUserIDs = append(failedUserIDs, failed...)
				}
				mu.Unlock()
				return
			}
			if err != nil {
				p.log.Warnf("batch push messages via gateway %s failed: %v", node.GrpcAddr, err)
				p.markDynamicFailure(node.GrpcAddr)
				mu.Lock()
				failedUserIDs = append(failedUserIDs, np.ids...)
				mu.Unlock()
				return
			}

			mu.Lock()
			totalDelivered += resp.GetTotalDelivered()
			failedUserIDs = append(failedUserIDs, resp.GetFailedUserIds()...)
			mu.Unlock()
		}(np)
	}
	wg.Wait()

	// Users with no online session are intentionally not reported as failed:
	// the message is durable and will be pulled on reconnect.
	return totalDelivered, dedupeIDs(failedUserIDs), nil
}

// batchPushMessagesStatic broadcasts the ordered batch to every statically
// configured gateway. A user is failed only when no gateway accepts the batch.
func (p *GatewayPusher) batchPushMessagesStatic(ctx context.Context, topic string, msgs []*pb.MessagePush, userIDs []int64) (int32, []int64, error) {
	p.connMu.RLock()
	conns := make([]*gatewayConn, len(p.staticConns))
	copy(conns, p.staticConns)
	p.connMu.RUnlock()

	if len(conns) == 0 {
		return 0, userIDs, fmt.Errorf("no gateway connections available")
	}

	if len(conns) == 1 {
		resp, err := conns[0].client.BatchPushMessages(ctx, &pb.BatchPushMessagesRequest{
			Topic: topic, Messages: msgs, UserIds: userIDs,
		})
		if status.Code(err) == codes.Unimplemented {
			if p.metrics != nil {
				p.metrics.IncPushBatchFallback()
			}
			return p.batchPushMessagesPerMessage(ctx, conns[0].client, userIDs, msgs)
		}
		if err != nil {
			return 0, userIDs, fmt.Errorf("batch push messages via gateway %s: %w", conns[0].addr, err)
		}
		return resp.GetTotalDelivered(), resp.GetFailedUserIds(), nil
	}

	userSuccess := make(map[int64]bool, len(userIDs))
	var totalDelivered int32
	anyGatewaySucceeded := false
	for _, gc := range conns {
		resp, err := gc.client.BatchPushMessages(ctx, &pb.BatchPushMessagesRequest{
			Topic: topic, Messages: msgs, UserIds: userIDs,
		})
		if status.Code(err) == codes.Unimplemented {
			if p.metrics != nil {
				p.metrics.IncPushBatchFallback()
			}
			delivered, failed, fallbackErr := p.batchPushMessagesPerMessage(ctx, gc.client, userIDs, msgs)
			if fallbackErr != nil {
				p.log.Warnf("fallback batch push via gateway %s failed: %v", gc.addr, fallbackErr)
				continue
			}
			anyGatewaySucceeded = true
			totalDelivered += delivered
			failedSet := make(map[int64]struct{}, len(failed))
			for _, uid := range failed {
				failedSet[uid] = struct{}{}
			}
			for _, uid := range userIDs {
				if _, failed := failedSet[uid]; !failed {
					userSuccess[uid] = true
				}
			}
			continue
		}
		if err != nil {
			p.log.Warnf("batch push messages via gateway %s failed: %v", gc.addr, err)
			continue
		}
		anyGatewaySucceeded = true
		totalDelivered += resp.GetTotalDelivered()
		failedSet := make(map[int64]struct{}, len(resp.GetFailedUserIds()))
		for _, uid := range resp.GetFailedUserIds() {
			failedSet[uid] = struct{}{}
		}
		for _, uid := range userIDs {
			if _, failed := failedSet[uid]; !failed {
				userSuccess[uid] = true
			}
		}
	}
	if !anyGatewaySucceeded {
		return 0, userIDs, fmt.Errorf("batch push messages failed on every gateway")
	}

	var failedUserIDs []int64
	for _, uid := range userIDs {
		if !userSuccess[uid] {
			failedUserIDs = append(failedUserIDs, uid)
		}
	}
	return totalDelivered, failedUserIDs, nil
}

// batchPushMessagesPerMessage is the rolling-upgrade fallback for a gateway
// that predates BatchPushMessages. Calls are sequential, so each user still
// receives messages in slice order.
func (p *GatewayPusher) batchPushMessagesPerMessage(ctx context.Context, client pb.PushServiceClient, userIDs []int64, msgs []*pb.MessagePush) (int32, []int64, error) {
	var totalDelivered int32
	failedSet := make(map[int64]struct{})
	for _, msg := range msgs {
		resp, err := client.BatchPushToUsers(ctx, &pb.BatchPushToUsersRequest{
			UserIds: userIDs, Message: msg,
		})
		if err != nil {
			return totalDelivered, userIDs, err
		}
		totalDelivered += resp.GetTotalDelivered()
		for _, uid := range resp.GetFailedUserIds() {
			failedSet[uid] = struct{}{}
		}
	}
	failed := make([]int64, 0, len(failedSet))
	for uid := range failedSet {
		failed = append(failed, uid)
	}
	return totalDelivered, failed, nil
}

// batchPushWithRouting groups users by the gateway node that hosts their session
// and sends one batch request per node. Users with no online session are returned
// as failed so the retry queue can handle them later.
// If the router fails (e.g., Redis unavailable), it falls back to static broadcast.
func (p *GatewayPusher) batchPushWithRouting(ctx context.Context, userIDs []int64, msg *pb.MessagePush) (int32, []int64, error) {
	aliveNodes, err := p.getRouter().GetAliveNodes(ctx)
	if err != nil {
		p.log.Warnf("router get alive nodes failed, falling back to static gateways: %v", err)
		return p.batchPushStatic(ctx, userIDs, msg)
	}

	nodeMap, err := p.getRouter().ResolveUserNodesWithNodes(ctx, userIDs, aliveNodes)
	if err != nil {
		p.log.Warnf("router resolve user nodes failed, falling back to static gateways: %v", err)
		return p.batchPushStatic(ctx, userIDs, msg)
	}

	aliveMap := make(map[string]*GatewayNodeInfo, len(aliveNodes))
	for _, n := range aliveNodes {
		aliveMap[n.NodeID] = n
	}

	type nodePush struct {
		nodeID string
		ids    []int64
	}

	var totalDelivered int32
	var failedUserIDs []int64
	nodePushes := make([]nodePush, 0, len(nodeMap))
	for nodeID, ids := range nodeMap {
		node, ok := aliveMap[nodeID]
		if !ok || node.GrpcAddr == "" {
			p.log.Warnf("no grpc address for gateway node %s, marking %d users failed", nodeID, len(ids))
			failedUserIDs = append(failedUserIDs, ids...)
			continue
		}
		nodePushes = append(nodePushes, nodePush{nodeID: nodeID, ids: ids})
	}

	var mu sync.Mutex

	var wg sync.WaitGroup
	for _, np := range nodePushes {
		wg.Add(1)
		go func(np nodePush) {
			defer wg.Done()
			node := aliveMap[np.nodeID]

			gc, err := p.getOrCreateDynamicConn(ctx, node.GrpcAddr)
			if err != nil {
				p.log.Warnf("connect to gateway %s failed: %v", node.GrpcAddr, err)
				mu.Lock()
				failedUserIDs = append(failedUserIDs, np.ids...)
				mu.Unlock()
				return
			}

			resp, err := gc.client.BatchPushToUsers(ctx, &pb.BatchPushToUsersRequest{
				UserIds: np.ids,
				Message: msg,
			})
			if err != nil {
				p.log.Warnf("batch push via gateway %s failed: %v", node.GrpcAddr, err)
				p.markDynamicFailure(node.GrpcAddr)
				mu.Lock()
				failedUserIDs = append(failedUserIDs, np.ids...)
				mu.Unlock()
				return
			}

			mu.Lock()
			totalDelivered += resp.GetTotalDelivered()
			failedUserIDs = append(failedUserIDs, resp.GetFailedUserIds()...)
			mu.Unlock()
		}(np)
	}
	wg.Wait()

	// Users with no online session are deliberately NOT reported as failed:
	// the message is durable and will be pulled on reconnect. Reporting them
	// as failed made MsgWorker enqueue a Redis retry (with full message
	// content) for every offline member of every group message, which grows
	// without bound under group fan-out.

	return totalDelivered, dedupeIDs(failedUserIDs), nil
}

func dedupeIDs(ids []int64) []int64 {
	out := make([]int64, 0, len(ids))
	seen := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// batchPushStatic broadcasts the full user list to every statically configured gateway.
// A user is considered failed only if all gateways report failure.
func (p *GatewayPusher) batchPushStatic(ctx context.Context, userIDs []int64, msg *pb.MessagePush) (int32, []int64, error) {
	p.connMu.RLock()
	conns := make([]*gatewayConn, len(p.staticConns))
	copy(conns, p.staticConns)
	p.connMu.RUnlock()

	if len(conns) == 0 {
		return 0, userIDs, fmt.Errorf("no gateway connections available")
	}

	// If only one gateway, use it directly.
	if len(conns) == 1 {
		req := &pb.BatchPushToUsersRequest{
			UserIds: userIDs,
			Message: msg,
		}
		resp, err := conns[0].client.BatchPushToUsers(ctx, req)
		if err != nil {
			return 0, userIDs, fmt.Errorf("batch push to %d users via gateway %s: %w", len(userIDs), conns[0].addr, err)
		}
		return resp.GetTotalDelivered(), resp.GetFailedUserIds(), nil
	}

	// Multiple gateways: track per-user success across gateways.
	userSuccess := make(map[int64]bool, len(userIDs))
	var totalDelivered int32

	for _, gc := range conns {
		req := &pb.BatchPushToUsersRequest{
			UserIds: userIDs,
			Message: msg,
		}
		resp, err := gc.client.BatchPushToUsers(ctx, req)
		if err != nil {
			p.log.Warnf("batch push via gateway %s failed: %v", gc.addr, err)
			continue
		}
		totalDelivered += resp.GetTotalDelivered()
		failedSet := make(map[int64]struct{}, len(resp.GetFailedUserIds()))
		for _, uid := range resp.GetFailedUserIds() {
			failedSet[uid] = struct{}{}
		}
		for _, uid := range userIDs {
			if _, failed := failedSet[uid]; !failed {
				userSuccess[uid] = true
			}
		}
	}

	var failedUserIDs []int64
	for _, uid := range userIDs {
		if !userSuccess[uid] {
			failedUserIDs = append(failedUserIDs, uid)
		}
	}

	return totalDelivered, failedUserIDs, nil
}

// startDynamicConnGC launches the background connection reaper. It is called
// once by NewGatewayPusher; a nil stop channel (as in literal test pushers)
// simply means no goroutine was started.
func (p *GatewayPusher) startDynamicConnGC() {
	if p.gcStopCh != nil {
		return
	}
	interval := p.dynamicGCInterval
	if interval <= 0 {
		interval = dynamicConnGCInterval
	}
	p.gcStopCh = make(chan struct{})
	p.gcDoneCh = make(chan struct{})
	go p.dynamicConnGCLoop(interval)
}

// stopDynamicConnGC is idempotent and safe to call from Close.
func (p *GatewayPusher) stopDynamicConnGC() {
	if p.gcStopCh == nil {
		return
	}
	p.gcStopOnce.Do(func() { close(p.gcStopCh) })
	if p.gcDoneCh != nil {
		<-p.gcDoneCh
	}
}

func (p *GatewayPusher) dynamicConnGCLoop(interval time.Duration) {
	defer close(p.gcDoneCh)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-p.gcStopCh:
			return
		case now := <-ticker.C:
			p.gcDynamicConns(now)
		}
	}
}

// gcDynamicConns removes dynamic connections that are no longer safe to reuse
// and expired failure cooldowns. Both maps are bounded by the number of gateway
// nodes seen during their retention window, so a linear sweep is cheap.
func (p *GatewayPusher) gcDynamicConns(now time.Time) {
	p.dynamicMu.Lock()
	defer p.dynamicMu.Unlock()
	if p.closed {
		return
	}
	for addr, gc := range p.dynamicConns {
		if p.isDynamicConnUsable(gc) {
			continue
		}
		if gc != nil && gc.conn != nil {
			_ = gc.conn.Close()
		}
		delete(p.dynamicConns, addr)
	}
	for addr, until := range p.dynamicFailUntil {
		if !now.Before(until) {
			delete(p.dynamicFailUntil, addr)
		}
	}
}

// getOrCreateDynamicConn returns an existing gRPC connection to addr or creates one.
// It evicts connections that are shut down or older than maxDynamicConnAge to
// avoid leaking fds when gateway nodes churn. A failed address is suppressed
// briefly so a dead gateway still present in the router cache cannot make every
// push wait for a dial timeout.
func (p *GatewayPusher) getOrCreateDynamicConn(ctx context.Context, addr string) (*gatewayConn, error) {
	p.dynamicMu.RLock()
	gc, ok := p.dynamicConns[addr]
	closed := p.closed
	failUntil := p.dynamicFailUntil[addr]
	p.dynamicMu.RUnlock()
	if closed {
		return nil, fmt.Errorf("gateway pusher is closed")
	}
	if time.Now().Before(failUntil) {
		return nil, fmt.Errorf("gateway %s is cooling down after a dial failure", addr)
	}
	if ok && p.isDynamicConnUsable(gc) {
		return gc, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Dial outside the map lock. A slow/unreachable gateway must not block
	// pushes to every other gateway while one connection is established.
	dialCtx, cancel := context.WithTimeout(ctx, dynamicDialTimeout)
	defer cancel()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		p.markDynamicFailure(addr)
		return nil, fmt.Errorf("dial gateway %s: %w", addr, err)
	}
	conn.Connect()
	for state := conn.GetState(); state != connectivity.Ready; state = conn.GetState() {
		if !conn.WaitForStateChange(dialCtx, state) {
			_ = conn.Close()
			p.markDynamicFailure(addr)
			return nil, fmt.Errorf("dial gateway %s: %w", addr, dialCtx.Err())
		}
	}

	created := &gatewayConn{
		addr:      addr,
		client:    pb.NewPushServiceClient(conn),
		conn:      conn,
		createdAt: time.Now(),
	}
	p.dynamicMu.Lock()
	if p.closed {
		p.dynamicMu.Unlock()
		_ = conn.Close()
		return nil, fmt.Errorf("gateway pusher is closed")
	}
	if existing, ok := p.dynamicConns[addr]; ok {
		if p.isDynamicConnUsable(existing) {
			delete(p.dynamicFailUntil, addr)
			p.dynamicMu.Unlock()
			_ = conn.Close()
			return existing, nil
		}
		_ = existing.conn.Close()
	}
	p.dynamicConns[addr] = created
	delete(p.dynamicFailUntil, addr)
	p.dynamicMu.Unlock()
	return created, nil
}

// markDynamicFailure suppresses dials to addr for a short cooldown.
func (p *GatewayPusher) markDynamicFailure(addr string) {
	if addr == "" {
		return
	}
	p.dynamicMu.Lock()
	p.dynamicFailUntil[addr] = time.Now().Add(dynamicFailureCooldown)
	p.dynamicMu.Unlock()
}

// isDynamicConnUsable reports whether a dynamic connection is healthy enough to reuse.
func (p *GatewayPusher) isDynamicConnUsable(gc *gatewayConn) bool {
	if gc == nil || gc.conn == nil {
		return false
	}
	// Only an already-ready connection is safe to reuse. An Idle/Connecting
	// connection to a replaced pod can absorb a full RPC deadline while gRPC
	// tries to reconnect; redialing a ready address is cheaper than blocking a
	// push shard on a dead one.
	if gc.conn.GetState() != connectivity.Ready {
		return false
	}
	if time.Since(gc.createdAt) > maxDynamicConnAge {
		return false
	}
	return true
}

// PushReceiptToUser delivers a send receipt to a single user.
// If the router is unavailable, it falls back to the static gateway list.
func (p *GatewayPusher) PushReceiptToUser(ctx context.Context, userID int64, receipt *pb.SendReceipt) (int32, error) {
	ctx = internalPushContext(ctx)
	start := time.Now()
	if p.metrics != nil {
		defer func() { p.metrics.ObserveGrpcPushLatency(time.Since(start).Seconds()) }()
		p.metrics.IncPushAttempts()
	}

	if p.getRouter() != nil {
		nodeMap, err := p.getRouter().ResolveUserNodes(ctx, []int64{userID})
		if err != nil {
			p.log.Warnf("router resolve failed, falling back to static gateways: %v", err)
			return p.pushReceiptToUserStatic(ctx, userID, receipt)
		}
		aliveMap, err := p.getRouter().GetAliveNodesMap(ctx)
		if err != nil {
			p.log.Warnf("router alive nodes failed, falling back to static gateways: %v", err)
			return p.pushReceiptToUserStatic(ctx, userID, receipt)
		}
		var delivered int32
		for nodeID := range nodeMap {
			node, ok := aliveMap[nodeID]
			if !ok || node.GrpcAddr == "" {
				continue
			}
			gc, err := p.getOrCreateDynamicConn(ctx, node.GrpcAddr)
			if err != nil {
				p.log.Warnf("connect to gateway %s failed: %v", node.GrpcAddr, err)
				continue
			}
			resp, err := gc.client.PushReceiptToUser(ctx, &pb.PushReceiptToUserRequest{
				UserId:  userID,
				Receipt: receipt,
			})
			if err != nil {
				p.log.Warnf("push receipt to user %d via gateway %s failed: %v", userID, node.GrpcAddr, err)
				p.markDynamicFailure(node.GrpcAddr)
				continue
			}
			delivered += resp.GetDeliveredCount()
		}
		if delivered > 0 {
			return delivered, nil
		}
		return 0, fmt.Errorf("push receipt to user %d failed: no online session or reachable gateway", userID)
	}

	return p.pushReceiptToUserStatic(ctx, userID, receipt)
}

// pushReceiptToUserStatic pushes a receipt to a single user using static gateways.
func (p *GatewayPusher) pushReceiptToUserStatic(ctx context.Context, userID int64, receipt *pb.SendReceipt) (int32, error) {
	req := &pb.PushReceiptToUserRequest{
		UserId:  userID,
		Receipt: receipt,
	}

	p.connMu.RLock()
	conns := make([]*gatewayConn, len(p.staticConns))
	copy(conns, p.staticConns)
	p.connMu.RUnlock()

	var delivered int32
	for _, gc := range conns {
		resp, err := gc.client.PushReceiptToUser(ctx, req)
		if err != nil {
			p.log.Warnf("push receipt to user %d via gateway %s failed: %v", userID, gc.addr, err)
			continue
		}
		delivered += resp.GetDeliveredCount()
	}
	if delivered > 0 {
		return delivered, nil
	}
	return 0, fmt.Errorf("push receipt to user %d failed on all gateways", userID)
}

// BatchPushReceiptToUsers delivers send receipts to multiple users concurrently.
func (p *GatewayPusher) BatchPushReceiptToUsers(ctx context.Context, userIDs []int64, receipt *pb.SendReceipt) (int32, []int64, error) {
	ctx = internalPushContext(ctx)
	if len(userIDs) == 0 {
		return 0, nil, nil
	}

	if p.getRouter() != nil {
		return p.batchPushReceiptsWithRouting(ctx, userIDs, receipt)
	}

	return p.batchPushReceiptsStatic(ctx, userIDs, receipt)
}

// BatchPushReceiptsToUsers delivers multiple distinct receipts to multiple users.
// It is used by the receipt batcher to aggregate short-term receipts for the
// same user into a single gRPC call.
func (p *GatewayPusher) BatchPushReceiptsToUsers(ctx context.Context, items []*pb.ReceiptBatchItem) (int32, []*pb.ReceiptBatchItem, error) {
	ctx = internalPushContext(ctx)
	if len(items) == 0 {
		return 0, nil, nil
	}
	if p.metrics != nil {
		p.metrics.IncPushAttempts()
		defer func(start time.Time) {
			p.metrics.ObserveGrpcPushLatency(time.Since(start).Seconds())
		}(time.Now())
	}

	if p.getRouter() != nil {
		return p.batchPushReceiptsToUsersWithRouting(ctx, items)
	}

	return p.batchPushReceiptsToUsersStatic(ctx, items)
}

// batchPushReceiptsToUsersWithRouting routes each receipt item to the gateway
// node hosting the target user's session.
func (p *GatewayPusher) batchPushReceiptsToUsersWithRouting(ctx context.Context, items []*pb.ReceiptBatchItem) (int32, []*pb.ReceiptBatchItem, error) {
	aliveNodes, err := p.getRouter().GetAliveNodes(ctx)
	if err != nil {
		p.log.Warnf("router get alive nodes failed, falling back to static gateways: %v", err)
		return p.batchPushReceiptsToUsersStatic(ctx, items)
	}

	aliveMap := make(map[string]*GatewayNodeInfo, len(aliveNodes))
	for _, n := range aliveNodes {
		aliveMap[n.NodeID] = n
	}

	// Group items by target user so we can resolve each user once.
	userItems := make(map[int64][]*pb.ReceiptBatchItem)
	userIDs := make([]int64, 0, len(items))
	for _, item := range items {
		uid := item.GetUserId()
		if _, ok := userItems[uid]; !ok {
			userIDs = append(userIDs, uid)
		}
		userItems[uid] = append(userItems[uid], item)
	}

	nodeMap, err := p.getRouter().ResolveUserNodesWithNodes(ctx, userIDs, aliveNodes)
	if err != nil {
		p.log.Warnf("router resolve user nodes failed, falling back to static gateways: %v", err)
		return p.batchPushReceiptsToUsersStatic(ctx, items)
	}

	type nodePush struct {
		nodeID string
		items  []*pb.ReceiptBatchItem
	}

	onlineUserSet := make(map[int64]struct{}, len(userIDs))
	nodePushes := make([]nodePush, 0, len(nodeMap))
	var totalDelivered int32
	var failedItems []*pb.ReceiptBatchItem
	for nodeID, ids := range nodeMap {
		node, ok := aliveMap[nodeID]
		if !ok || node.GrpcAddr == "" {
			// The user has a live session hash but the node has no usable
			// gRPC address. Mark those receipts failed so the caller retries.
			for _, uid := range ids {
				onlineUserSet[uid] = struct{}{}
				failedItems = append(failedItems, userItems[uid]...)
			}
			continue
		}
		var npItems []*pb.ReceiptBatchItem
		for _, uid := range ids {
			onlineUserSet[uid] = struct{}{}
			npItems = append(npItems, userItems[uid]...)
		}
		if len(npItems) > 0 {
			nodePushes = append(nodePushes, nodePush{nodeID: nodeID, items: npItems})
		}
	}

	var mu sync.Mutex

	var wg sync.WaitGroup
	for _, np := range nodePushes {
		wg.Add(1)
		go func(np nodePush) {
			defer wg.Done()
			node := aliveMap[np.nodeID]

			gc, err := p.getOrCreateDynamicConn(ctx, node.GrpcAddr)
			if err != nil {
				p.log.Warnf("connect to gateway %s failed: %v", node.GrpcAddr, err)
				mu.Lock()
				failedItems = append(failedItems, np.items...)
				mu.Unlock()
				return
			}

			resp, err := gc.client.BatchPushReceiptsToUsers(ctx, &pb.BatchPushReceiptsToUsersRequest{
				Items: np.items,
			})
			if err != nil {
				p.log.Warnf("batch push receipts via gateway %s failed: %v", node.GrpcAddr, err)
				p.markDynamicFailure(node.GrpcAddr)
				mu.Lock()
				failedItems = append(failedItems, np.items...)
				mu.Unlock()
				return
			}

			mu.Lock()
			totalDelivered += resp.GetTotalDelivered()
			failedItems = append(failedItems, resp.GetFailedItems()...)
			mu.Unlock()
		}(np)
	}
	wg.Wait()

	// Any item whose user is not online is a hard failure.
	for _, item := range items {
		if _, ok := onlineUserSet[item.GetUserId()]; !ok {
			failedItems = append(failedItems, item)
		}
	}

	return totalDelivered, failedItems, nil
}

// batchPushReceiptsToUsersStatic broadcasts receipt items to every statically
// configured gateway. An item is considered failed only if all gateways report
// failure for that user.
func (p *GatewayPusher) batchPushReceiptsToUsersStatic(ctx context.Context, items []*pb.ReceiptBatchItem) (int32, []*pb.ReceiptBatchItem, error) {
	p.connMu.RLock()
	conns := make([]*gatewayConn, len(p.staticConns))
	copy(conns, p.staticConns)
	p.connMu.RUnlock()

	if len(conns) == 0 {
		return 0, items, fmt.Errorf("no gateway connections available")
	}

	// Track per-user success. Same user may appear multiple times with different receipts.
	itemSuccess := make(map[int]bool, len(items))
	var totalDelivered int32

	for _, gc := range conns {
		resp, err := gc.client.BatchPushReceiptsToUsers(ctx, &pb.BatchPushReceiptsToUsersRequest{
			Items: items,
		})
		if err != nil {
			p.log.Warnf("batch push receipts via gateway %s failed: %v", gc.addr, err)
			continue
		}
		totalDelivered += resp.GetTotalDelivered()
		failedSet := make(map[int64]struct{}, len(resp.GetFailedItems()))
		for _, fi := range resp.GetFailedItems() {
			failedSet[fi.GetUserId()] = struct{}{}
		}
		for i, item := range items {
			if _, failed := failedSet[item.GetUserId()]; !failed {
				itemSuccess[i] = true
			}
		}
	}

	var failedItems []*pb.ReceiptBatchItem
	for i, item := range items {
		if !itemSuccess[i] {
			failedItems = append(failedItems, item)
		}
	}

	return totalDelivered, failedItems, nil
}

// batchPushReceiptsWithRouting routes receipt batches to the gateway nodes that
// host the target users' sessions.
// If the router fails (e.g., Redis unavailable), it falls back to static broadcast.
func (p *GatewayPusher) batchPushReceiptsWithRouting(ctx context.Context, userIDs []int64, receipt *pb.SendReceipt) (int32, []int64, error) {
	aliveNodes, err := p.getRouter().GetAliveNodes(ctx)
	if err != nil {
		p.log.Warnf("router get alive nodes failed, falling back to static gateways: %v", err)
		return p.batchPushReceiptsStatic(ctx, userIDs, receipt)
	}

	nodeMap, err := p.getRouter().ResolveUserNodesWithNodes(ctx, userIDs, aliveNodes)
	if err != nil {
		p.log.Warnf("router resolve user nodes failed, falling back to static gateways: %v", err)
		return p.batchPushReceiptsStatic(ctx, userIDs, receipt)
	}

	aliveMap := make(map[string]*GatewayNodeInfo, len(aliveNodes))
	for _, n := range aliveNodes {
		aliveMap[n.NodeID] = n
	}

	onlineUserSet := make(map[int64]struct{}, len(userIDs))
	for _, ids := range nodeMap {
		for _, uid := range ids {
			onlineUserSet[uid] = struct{}{}
		}
	}

	var totalDelivered int32
	var failedUserIDs []int64
	var mu sync.Mutex

	type nodePush struct {
		nodeID string
		ids    []int64
	}

	nodePushes := make([]nodePush, 0, len(nodeMap))
	for nodeID, ids := range nodeMap {
		node, ok := aliveMap[nodeID]
		if !ok || node.GrpcAddr == "" {
			failedUserIDs = append(failedUserIDs, ids...)
			continue
		}
		nodePushes = append(nodePushes, nodePush{nodeID: nodeID, ids: ids})
	}

	var wg sync.WaitGroup
	for _, np := range nodePushes {
		wg.Add(1)
		go func(np nodePush) {
			defer wg.Done()
			node := aliveMap[np.nodeID]

			gc, err := p.getOrCreateDynamicConn(ctx, node.GrpcAddr)
			if err != nil {
				p.log.Warnf("connect to gateway %s failed: %v", node.GrpcAddr, err)
				mu.Lock()
				failedUserIDs = append(failedUserIDs, np.ids...)
				mu.Unlock()
				return
			}

			resp, err := gc.client.BatchPushReceiptToUsers(ctx, &pb.BatchPushReceiptToUsersRequest{
				UserIds: np.ids,
				Receipt: receipt,
			})
			if err != nil {
				p.log.Warnf("batch push receipts via gateway %s failed: %v", node.GrpcAddr, err)
				p.markDynamicFailure(node.GrpcAddr)
				mu.Lock()
				failedUserIDs = append(failedUserIDs, np.ids...)
				mu.Unlock()
				return
			}

			mu.Lock()
			totalDelivered += resp.GetTotalDelivered()
			failedUserIDs = append(failedUserIDs, resp.GetFailedUserIds()...)
			mu.Unlock()
		}(np)
	}
	wg.Wait()

	for _, uid := range userIDs {
		if _, ok := onlineUserSet[uid]; !ok {
			failedUserIDs = append(failedUserIDs, uid)
		}
	}

	return totalDelivered, failedUserIDs, nil
}

// batchPushReceiptsStatic broadcasts receipt batches to every statically configured gateway.
func (p *GatewayPusher) batchPushReceiptsStatic(ctx context.Context, userIDs []int64, receipt *pb.SendReceipt) (int32, []int64, error) {
	p.connMu.RLock()
	conns := make([]*gatewayConn, len(p.staticConns))
	copy(conns, p.staticConns)
	p.connMu.RUnlock()

	if len(conns) == 0 {
		return 0, userIDs, fmt.Errorf("no gateway connections available")
	}

	// If only one gateway, use it directly.
	if len(conns) == 1 {
		req := &pb.BatchPushReceiptToUsersRequest{
			UserIds: userIDs,
			Receipt: receipt,
		}
		resp, err := conns[0].client.BatchPushReceiptToUsers(ctx, req)
		if err != nil {
			return 0, userIDs, fmt.Errorf("batch push receipts to %d users via gateway %s: %w", len(userIDs), conns[0].addr, err)
		}
		return resp.GetTotalDelivered(), resp.GetFailedUserIds(), nil
	}

	// Multiple gateways: track per-user success across gateways.
	userSuccess := make(map[int64]bool, len(userIDs))
	var totalDelivered int32

	for _, gc := range conns {
		req := &pb.BatchPushReceiptToUsersRequest{
			UserIds: userIDs,
			Receipt: receipt,
		}
		resp, err := gc.client.BatchPushReceiptToUsers(ctx, req)
		if err != nil {
			p.log.Warnf("batch push receipts via gateway %s failed: %v", gc.addr, err)
			continue
		}
		totalDelivered += resp.GetTotalDelivered()
		failedSet := make(map[int64]struct{}, len(resp.GetFailedUserIds()))
		for _, uid := range resp.GetFailedUserIds() {
			failedSet[uid] = struct{}{}
		}
		for _, uid := range userIDs {
			if _, failed := failedSet[uid]; !failed {
				userSuccess[uid] = true
			}
		}
	}

	var failedUserIDs []int64
	for _, uid := range userIDs {
		if !userSuccess[uid] {
			failedUserIDs = append(failedUserIDs, uid)
		}
	}

	return totalDelivered, failedUserIDs, nil
}

// Close closes all gRPC connections.
func (p *GatewayPusher) Close() error {
	p.stopDynamicConnGC()

	p.connMu.Lock()
	for _, gc := range p.staticConns {
		if gc.conn != nil {
			_ = gc.conn.Close()
		}
	}
	p.staticConns = nil
	p.connMu.Unlock()

	p.dynamicMu.Lock()
	p.closed = true
	for _, gc := range p.dynamicConns {
		if gc.conn != nil {
			_ = gc.conn.Close()
		}
	}
	p.dynamicConns = make(map[string]*gatewayConn)
	p.dynamicFailUntil = make(map[string]time.Time)
	p.dynamicMu.Unlock()

	return nil
}

// Pusher pushes messages and receipts to online users via Gateway.
// It is implemented by GatewayPusher and can be mocked in tests.
type Pusher interface {
	PushToUser(ctx context.Context, userID int64, msg *pb.MessagePush) (int32, error)
	BatchPushToUsers(ctx context.Context, userIDs []int64, msg *pb.MessagePush) (int32, []int64, error)
	PushReceiptToUser(ctx context.Context, userID int64, receipt *pb.SendReceipt) (int32, error)
	BatchPushReceiptToUsers(ctx context.Context, userIDs []int64, receipt *pb.SendReceipt) (int32, []int64, error)
	BatchPushReceiptsToUsers(ctx context.Context, items []*pb.ReceiptBatchItem) (int32, []*pb.ReceiptBatchItem, error)
	Close() error
}
