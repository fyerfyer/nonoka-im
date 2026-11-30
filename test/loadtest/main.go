package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	v1 "nonoka-im/api/im/v1"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

var (
	mode           = flag.String("mode", "raw", "Client mode: raw (bare WebSocket) or sdk (pkg/sdk HTTP + WS + RunStream)")
	chatMode       = flag.String("chat-mode", "p2p", "Conversation mode: p2p or group")
	baseURL        = flag.String("base-url", "http://127.0.0.1:8000", "HTTP API base URL")
	wsURL          = flag.String("ws-url", "ws://127.0.0.1:8000/ws", "WebSocket gateway URL")
	gateways       = flag.String("gateways", "", "Comma-separated list of WebSocket gateway URLs; overrides -ws-url")
	users          = flag.Int("users", 100, "Total number of users in the run (across all shards when -shard-count > 1)")
	duration       = flag.Duration("duration", 30*time.Second, "Load test duration")
	msgRate        = flag.Float64("msg-rate", 1.0, "Messages per second per user")
	msgSize        = flag.Int("msg-size", 128, "Message content size in bytes")
	timeout        = flag.Duration("timeout", 10*time.Second, "Request timeout")
	warmup         = flag.Duration("warmup", 2*time.Second, "Warmup duration before measuring")
	outFile        = flag.String("out", "", "Optional JSON report output file")
	tokensFile     = flag.String("tokens-file", "", "Optional CSV file with userID,token pairs; skips register/login")
	tokensOut      = flag.String("tokens-out", "", "Optional CSV file to write generated userID,token pairs after registration/login")
	setupOnly      = flag.Bool("setup-only", false, "Register/login users, write userID,token pairs to -tokens-out, then exit without connecting")
	setupConc      = flag.Int("setup-concurrency", 5, "Concurrent register/login and connect requests during setup")
	cooldown       = flag.Duration("cooldown", 0, "Keep clients connected after the measured window to drain in-flight ACKs/pushes/receipts (0 disables)")
	reconnectEvery = flag.Duration("reconnect-every", 0, "SDK mode: force a reconnect storm at this interval (0 disables)")
	sdkPipeline    = flag.Bool("sdk-pipeline", false, "SDK mode: allow multiple in-flight sends per user")
	sdkInflight    = flag.Int("sdk-inflight", 0, "SDK mode: max in-flight sends per user (0 = auto from msg-rate)")
	reconnectUsers = flag.Int("reconnect-users", 1, "SDK mode: users reconnected per storm interval")

	smooth  = flag.Bool("smooth", true, "Spread sends with absolute deadlines and a global phase (false = legacy per-user ticker)")
	autoAck = flag.Bool("auto-ack", false, "Raw mode: send CMD_ACK for every CMD_NOTIFY, matching SDK/Web auto-ack behavior")

	shardIndex = flag.Int("shard-index", 0, "This process's shard index [0, shard-count); selects tokens where original index % shard-count == shard-index")
	shardCount = flag.Int("shard-count", 1, "Number of load-generator shards sharing the token pool and group topic")

	groupTopic    = flag.String("group-topic", "", "Existing group topic to send into; skips group creation (required for multi-process group runs)")
	groupSetup    = flag.Bool("group-setup", false, "Create one group from every user in -tokens-file, write -group-topic-out, then exit without WebSockets")
	groupTopicOut = flag.String("group-topic-out", "", "Optional file to write the created (or shared) group topic to")
)

var loadStarts = &sync.Map{}

type tokenRecord struct {
	userID int64
	token  string
	// index is the original position in the full token pool. Sharding and the
	// smooth scheduler phase use this value, never the local shard position.
	index int
}

type client struct {
	userID      int64
	token       string
	globalIndex int
	conn        *websocket.Conn
	seq         atomic.Uint64
	writeMu     sync.Mutex

	// packetCh decouples raw WebSocket reads from protobuf parsing/statistics.
	packetCh chan []byte

	// scheduler is the measured-window scheduler (nil during warmup).
	scheduler *sendScheduler

	// Latency slices are only touched by processLoop and main after shutdown.
	ackLatencies     []float64
	pushLatencies    []float64
	receiptLatencies []float64

	// processLoop completion signal.
	doneCh chan struct{}
}

func main() {
	flag.Parse()
	fmt.Printf("Nonoka IM Load Test\n")
	fmt.Printf("Mode: %s, ChatMode: %s, BaseURL: %s, WS: %s, Users: %d, Duration: %s, MsgRate: %.2f/s, MsgSize: %d\n",
		*mode, *chatMode, *baseURL, *wsURL, *users, *duration, *msgRate, *msgSize)
	fmt.Printf("Scheduler: smooth=%t, Shard: %d/%d\n", *smooth, *shardIndex, *shardCount)

	if *users < 1 {
		fmt.Println("need at least 1 user")
		os.Exit(1)
	}
	if *setupConc < 1 {
		fmt.Println("-setup-concurrency must be >= 1")
		os.Exit(2)
	}
	if *msgRate <= 0 {
		fmt.Println("-msg-rate must be > 0")
		os.Exit(2)
	}
	if *shardCount < 1 {
		fmt.Println("-shard-count must be >= 1")
		os.Exit(2)
	}
	if *shardIndex < 0 || *shardIndex >= *shardCount {
		fmt.Printf("-shard-index must be in [0, %d) for -shard-count %d\n", *shardCount, *shardCount)
		os.Exit(2)
	}

	if *groupSetup {
		runGroupSetup()
		return
	}

	if *setupOnly {
		runSetupOnly()
		return
	}

	if *users < 2 {
		fmt.Println("need at least 2 users")
		os.Exit(1)
	}

	if *chatMode != "p2p" && *chatMode != "group" {
		fmt.Printf("unknown -chat-mode %q (want p2p or group)\n", *chatMode)
		os.Exit(2)
	}
	if *shardCount > 1 && *chatMode == "p2p" {
		fmt.Println("-chat-mode p2p does not support -shard-count > 1; use -chat-mode group with -group-topic")
		os.Exit(2)
	}
	if *groupTopic != "" && *chatMode != "group" {
		fmt.Println("-group-topic requires -chat-mode group")
		os.Exit(2)
	}
	if *shardCount > 1 && *chatMode == "group" && *groupTopic == "" {
		fmt.Println("multi-process group mode requires -group-topic; create one group first with -group-setup")
		os.Exit(2)
	}

	wsURLs := parseGatewayURLs(*wsURL, *gateways)
	if len(wsURLs) == 0 {
		fmt.Println("no WebSocket gateway URLs provided")
		os.Exit(1)
	}
	switch *mode {
	case "sdk":
		runSDKLoad(wsURLs)
	case "raw":
		runRawLoad(wsURLs)
	default:
		fmt.Printf("unknown -mode %q (want raw or sdk)\n", *mode)
		os.Exit(2)
	}
}

// runSetupOnly registers/logs in users and exits. It deliberately never opens
// a WebSocket: bcrypt and login cost stays outside the measured window, and a
// later run can reuse the generated tokens with -tokens-file.
func runSetupOnly() {
	if *tokensOut == "" {
		fmt.Println("-setup-only requires -tokens-out <file>")
		os.Exit(2)
	}
	fmt.Printf("Setup-only: registering/logging in %d users via %s (concurrency %d)\n",
		*users, *baseURL, *setupConc)
	creds, authFailures := setupUsers(*users)
	ready := countReadyTokens(creds)
	if err := writeTokensFile(*tokensOut, creds); err != nil {
		fmt.Printf("write tokens file: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Setup complete: %d/%d users ready (%d auth failures); tokens written to %s\n",
		ready, *users, authFailures, *tokensOut)
	if ready < *users {
		os.Exit(1)
	}
}

// loadCredentials returns the token subset assigned to this process. Generated
// tokens are also written to -tokens-out when requested so the expensive setup
// can be reused. totalUsers is the logical run size used by the shard selector
// and the smooth scheduler phase.
func loadCredentials() (creds []tokenRecord, authFailures int64, totalUsers int) {
	var pool []tokenRecord
	if *tokensFile != "" {
		var err error
		pool, err = readTokensFile(*tokensFile)
		if err != nil {
			fmt.Printf("read tokens file: %v\n", err)
			os.Exit(1)
		}
		if len(pool) == 0 {
			fmt.Printf("tokens file %s contains no userID,token pairs\n", *tokensFile)
			os.Exit(1)
		}
		if len(pool) < *users {
			fmt.Printf("warning: tokens file %s has %d usable tokens, %d users requested; extra users will be inactive\n",
				*tokensFile, len(pool), *users)
		}
		fmt.Printf("Loaded %d tokens from %s\n", len(pool), *tokensFile)
	} else {
		fmt.Println("Registering and logging in users...")
		pool, authFailures = setupUsers(*users)
	}

	if *tokensOut != "" {
		if err := writeTokensFile(*tokensOut, pool); err != nil {
			fmt.Printf("write tokens file: %v\n", err)
			os.Exit(1)
		}
	}

	totalUsers = *users
	if totalUsers > len(pool) {
		totalUsers = len(pool)
	}
	if totalUsers < 1 {
		fmt.Println("no usable tokens")
		os.Exit(1)
	}

	creds = selectShardTokens(pool, totalUsers, *shardIndex, *shardCount)
	if len(creds) == 0 {
		fmt.Printf("shard %d/%d has no tokens (total users %d); reduce -shard-count or add tokens\n",
			*shardIndex, *shardCount, totalUsers)
		os.Exit(1)
	}
	if *shardCount > 1 {
		fmt.Printf("Shard %d/%d: %d of %d users assigned to this process\n",
			*shardIndex, *shardCount, len(creds), totalUsers)
	}
	return creds, authFailures, totalUsers
}

// selectShardTokens keeps the tokens whose original pool index belongs to this
// shard. The global index is preserved for scheduler phasing and client_msg_id
// uniqueness.
func selectShardTokens(pool []tokenRecord, totalUsers, idx, count int) []tokenRecord {
	if count < 1 {
		count = 1
	}
	out := make([]tokenRecord, 0, (totalUsers+count-1)/count)
	for i := 0; i < totalUsers; i++ {
		if i%count != idx {
			continue
		}
		rec := pool[i]
		if rec.token == "" {
			continue
		}
		rec.index = i
		out = append(out, rec)
	}
	return out
}

func setupUsers(n int) ([]tokenRecord, int64) {
	creds := make([]tokenRecord, n)
	httpClient := &http.Client{Timeout: *timeout}
	sem := make(chan struct{}, *setupConc)
	var authFailures, finished int64
	runID := time.Now().UnixNano()
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			username := fmt.Sprintf("loaduser-%d-%d", idx, runID)
			password := "loadtest-password"
			c := &client{}
			if err := c.registerAndLogin(httpClient, username, password); err != nil {
				fmt.Printf("user %d register/login failed: %v\n", idx, err)
				atomic.AddInt64(&authFailures, 1)
			} else {
				// Each goroutine writes a unique index; no further
				// synchronization is required.
				creds[idx] = tokenRecord{userID: c.userID, token: c.token, index: idx}
			}
			if done := atomic.AddInt64(&finished, 1); n >= 100 && done%100 == 0 {
				fmt.Printf("  setup progress: %d/%d\n", done, n)
			}
		}(i)
	}
	wg.Wait()
	return creds, atomic.LoadInt64(&authFailures)
}

func countReadyTokens(creds []tokenRecord) int {
	ready := 0
	for _, rec := range creds {
		if rec.token != "" {
			ready++
		}
	}
	return ready
}

// readTokensFile accepts userID,token lines, skipping blank lines and lines
// starting with '#'.
func readTokensFile(path string) ([]tokenRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var creds []tokenRecord
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, ",", 2)
		if len(parts) != 2 {
			continue
		}
		uid, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
		token := strings.TrimSpace(parts[1])
		if err != nil || uid <= 0 || token == "" {
			continue
		}
		creds = append(creds, tokenRecord{userID: uid, token: token, index: len(creds)})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return creds, nil
}

// writeTokensFile writes an atomically-replaced, owner-only token file. Users
// whose setup failed (empty token) are skipped.
func writeTokensFile(path string, creds []tokenRecord) error {
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp, err := os.CreateTemp(dir, ".loadtest-tokens-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()

	w := bufio.NewWriter(tmp)
	written := 0
	for _, rec := range creds {
		if rec.token == "" {
			continue
		}
		if _, err := fmt.Fprintf(w, "%d,%s\n", rec.userID, rec.token); err != nil {
			_ = tmp.Close()
			return err
		}
		written++
	}
	if err := w.Flush(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if written == 0 {
		return fmt.Errorf("no usable tokens to write")
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	fmt.Printf("Wrote %d tokens to %s\n", written, path)
	return nil
}

func runRawLoad(wsURLs []string) {
	creds, authFailures, totalUsers := loadCredentials()
	assigned := len(creds)
	fmt.Printf("WebSocket gateways: %v\n", wsURLs)
	fmt.Printf("Users: %d assigned to this process (total %d, shard %d/%d)\n",
		assigned, totalUsers, *shardIndex, *shardCount)

	clients := make([]*client, assigned)
	var connectFailures int64
	connectSem := make(chan struct{}, *setupConc)
	var connectWg sync.WaitGroup
	for i, rec := range creds {
		connectWg.Add(1)
		go func(idx int, rec tokenRecord) {
			defer connectWg.Done()
			connectSem <- struct{}{}
			defer func() { <-connectSem }()

			c := &client{userID: rec.userID, token: rec.token, globalIndex: rec.index}
			c.packetCh = make(chan []byte, 4096)
			c.doneCh = make(chan struct{})
			if err := c.connectAndAuth(wsURLs[rec.index%len(wsURLs)]); err != nil {
				fmt.Printf("user %d connect/auth failed: %v\n", rec.index, err)
				atomic.AddInt64(&connectFailures, 1)
				return
			}
			clients[idx] = c
		}(i, rec)
	}
	connectWg.Wait()

	active := 0
	for _, c := range clients {
		if c != nil {
			active++
		}
	}
	fmt.Printf("Active clients: %d/%d (assigned to this process)\n", active, assigned)
	if active < 1 || (*chatMode == "p2p" && active < 2) {
		fmt.Println("not enough active clients")
		os.Exit(1)
	}

	groupTopicResolved := ""
	if *chatMode == "group" {
		memberIDs := make([]int64, 0, active)
		token := ""
		for _, c := range clients {
			if c != nil {
				memberIDs = append(memberIDs, c.userID)
				if token == "" {
					token = c.token
				}
			}
		}
		var err error
		groupTopicResolved, err = resolveGroupTopic(context.Background(), token, memberIDs)
		if err != nil {
			fmt.Printf("create loadtest group: %v\n", err)
			os.Exit(1)
		}
	}

	// Start readers and processors for all clients.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var totalSent, totalAcked, totalPushed, totalReceipts, sendFailures int64

	var processWg sync.WaitGroup
	for _, c := range clients {
		if c != nil {
			go c.readLoop(ctx)
			processWg.Add(1)
			go c.processLoop(ctx, &processWg, &totalAcked, &totalPushed, &totalReceipts)
		}
	}

	interval := sendInterval(*msgRate)

	// Warmup: send messages without measuring.
	fmt.Println("Warming up...")
	warmupStart := time.Now()
	warmupCtx, warmupCancel := context.WithTimeout(ctx, *warmup)
	var warmupWg sync.WaitGroup
	for i, c := range clients {
		if c == nil {
			continue
		}
		sched := newSendScheduler(warmupStart, *warmup, interval, c.globalIndex, totalUsers, *smooth)
		warmupWg.Add(1)
		go func(idx int, cl *client, s *sendScheduler) {
			defer warmupWg.Done()
			cl.sendLoop(warmupCtx, s, idx, clients, groupTopicResolved, true, &totalSent, &sendFailures)
		}(i, c, sched)
	}
	warmupWg.Wait()
	warmupCancel()

	// Reset counters, latencies and warmup timestamps after warmup.
	atomic.StoreInt64(&totalSent, 0)
	atomic.StoreInt64(&totalAcked, 0)
	atomic.StoreInt64(&totalPushed, 0)
	atomic.StoreInt64(&totalReceipts, 0)
	atomic.StoreInt64(&sendFailures, 0)
	loadStarts.Range(func(key, _ any) bool {
		loadStarts.Delete(key)
		return true
	})
	for _, c := range clients {
		if c != nil {
			c.resetLatencies()
		}
	}

	fmt.Println("Load test running...")
	testStart := time.Now()
	testCtx, testCancel := context.WithTimeout(ctx, *duration)
	var testWg sync.WaitGroup
	for i, c := range clients {
		if c == nil {
			continue
		}
		sched := newSendScheduler(testStart, *duration, interval, c.globalIndex, totalUsers, *smooth)
		c.scheduler = sched
		testWg.Add(1)
		go func(idx int, cl *client, s *sendScheduler) {
			defer testWg.Done()
			cl.sendLoop(testCtx, s, idx, clients, groupTopicResolved, false, &totalSent, &sendFailures)
		}(i, c, sched)
	}
	testWg.Wait()
	testCancel()

	measured := takeCounters(&totalSent, &totalAcked, &totalPushed, &totalReceipts, &sendFailures)
	if *cooldown > 0 {
		fmt.Printf("Cooling down for %s (clients stay connected so in-flight ACKs/pushes/receipts can arrive)...\n", *cooldown)
		time.Sleep(*cooldown)
	}

	// Allow in-flight packets to arrive.
	time.Sleep(5 * time.Second)

	// Close connections to unblock readLoop so processLoop can drain quickly.
	for _, c := range clients {
		if c != nil {
			c.conn.Close()
		}
	}
	cancel()

	// Wait for process loops to drain pending packets before collecting stats.
	processWg.Wait()

	// Collect latencies and scheduler outcomes.
	var ack, push, receipt []float64
	var schedulers []*sendScheduler
	for _, c := range clients {
		if c == nil {
			continue
		}
		ack = append(ack, c.ackLatencies...)
		push = append(push, c.pushLatencies...)
		receipt = append(receipt, c.receiptLatencies...)
		schedulers = append(schedulers, c.scheduler)
	}
	final := takeCounters(&totalSent, &totalAcked, &totalPushed, &totalReceipts, &sendFailures)

	report := newSummary(active, totalUsers, assigned, 0, authFailures, connectFailures,
		final, ack, push, receipt, collectSchedulerStats(schedulers))
	if *cooldown > 0 {
		report.CooldownSec = (*cooldown).Seconds()
		report.CooldownDrain = &cooldownReport{
			DurationSec: (*cooldown).Seconds(),
			Measured:    measured,
			After:       final,
		}
	}

	printReport(report)
	printCooldownDrain(report)

	if *outFile != "" {
		data, _ := json.MarshalIndent(report, "", "  ")
		_ = os.WriteFile(*outFile, data, 0644)
		fmt.Printf("Report written to %s\n", *outFile)
	}
}

func parseGatewayURLs(defaultURL, gatewaysFlag string) []string {
	if gatewaysFlag == "" {
		return []string{defaultURL}
	}
	parts := strings.Split(gatewaysFlag, ",")
	urls := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			urls = append(urls, p)
		}
	}
	if len(urls) == 0 {
		return []string{defaultURL}
	}
	return urls
}

func (c *client) registerAndLogin(hc *http.Client, username, password string) error {
	// Register (ignore conflict if already exists). Retry transient auth
	// failures; setup is bounded so a 1s server timeout can still trip.
	regBody, _ := json.Marshal(map[string]string{"username": username, "password": password})
	for attempt := 0; attempt < 4; attempt++ {
		resp, err := hc.Post(*baseURL+"/v1/auth/register", "application/json", bytes.NewReader(regBody))
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
			break
		}
		time.Sleep(time.Duration(attempt+1) * 300 * time.Millisecond)
	}

	// Login.
	loginBody, _ := json.Marshal(map[string]string{"username": username, "password": password, "deviceId": "loadtest"})
	var lastStatus int
	for attempt := 0; attempt < 4; attempt++ {
		resp, err := hc.Post(*baseURL+"/v1/auth/login", "application/json", bytes.NewReader(loginBody))
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		lastStatus = resp.StatusCode
		if resp.StatusCode == http.StatusOK {
			var reply v1.LoginReply
			if err := protojson.Unmarshal(body, &reply); err != nil {
				return err
			}
			c.userID = reply.UserId
			c.token = reply.Token
			return nil
		}
		if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
			break
		}
		time.Sleep(time.Duration(attempt+1) * 300 * time.Millisecond)
	}
	return fmt.Errorf("login status %d", lastStatus)
}

func (c *client) connectAndAuth(wsURL string) error {
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
		ReadBufferSize:   8192,
		WriteBufferSize:  8192,
	}
	conn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		return err
	}
	c.conn = conn

	seq := c.nextSeq()
	authReq := &v1.Packet{
		Cmd: v1.Command_CMD_AUTH,
		Seq: seq,
		Payload: &v1.Packet_AuthReq{
			AuthReq: &v1.AuthRequest{
				Token:    c.token,
				DeviceId: "loadtest",
			},
		},
	}
	if err := c.writePacket(authReq); err != nil {
		return err
	}

	for {
		_ = c.conn.SetReadDeadline(time.Now().Add(*timeout))
		_, data, err := c.conn.ReadMessage()
		_ = c.conn.SetReadDeadline(time.Time{})
		if err != nil {
			return err
		}
		var pkt v1.Packet
		if err := proto.Unmarshal(data, &pkt); err != nil {
			continue
		}
		if pkt.Cmd == v1.Command_CMD_AUTH && pkt.Seq == seq {
			resp := pkt.GetAuthResp()
			if resp == nil || !resp.Success {
				return fmt.Errorf("auth failed")
			}
			return nil
		}
	}
}

func (c *client) sendLoop(ctx context.Context, sched *sendScheduler, idx int, clients []*client, groupTopic string, warmup bool, totalSent, sendFailures *int64) {
	defer sched.Close()

	content := make([]byte, *msgSize)
	for i := range content {
		content[i] = byte('a' + i%26)
	}

	for {
		if !sched.Wait(ctx) {
			return
		}
		if ctx.Err() != nil {
			return
		}

		receiver := c.pickReceiver(idx, clients)
		if groupTopic == "" && receiver == nil {
			continue
		}

		seq := c.nextSeq()
		clientMsgID := fmt.Sprintf("load-%d-%d-%d", c.globalIndex, time.Now().UnixNano(), seq)
		topic := groupTopic
		if topic == "" {
			topic = fmt.Sprintf("p2p_%d_%d", min(c.userID, receiver.userID), max(c.userID, receiver.userID))
		}

		pkt := &v1.Packet{
			Cmd: v1.Command_CMD_PUBLISH,
			Seq: seq,
			Payload: &v1.Packet_SendReq{
				SendReq: &v1.SendMessageRequest{
					Topic:       topic,
					MsgType:     v1.MsgType_MSG_TYPE_TEXT,
					Content:     content,
					ClientMsgId: clientMsgID,
				},
			},
		}

		start := time.Now()
		if !warmup {
			loadStarts.Store(clientMsgID, start)
		}
		if err := c.writePacket(pkt); err != nil {
			atomic.AddInt64(sendFailures, 1)
			loadStarts.Delete(clientMsgID)
			continue
		}
		atomic.AddInt64(totalSent, 1)
	}
}

// readLoop only reads raw WebSocket frames and forwards them to packetCh.
// This keeps the hot read path as light as possible.
func (c *client) readLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			close(c.packetCh)
			return
		default:
		}

		_ = c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		_, data, err := c.conn.ReadMessage()
		_ = c.conn.SetReadDeadline(time.Time{})
		if err != nil {
			close(c.packetCh)
			return
		}

		buf := make([]byte, len(data))
		copy(buf, data)
		select {
		case c.packetCh <- buf:
		case <-ctx.Done():
			close(c.packetCh)
			return
		}
	}
}

// processLoop parses packets and records statistics. It runs independently of
// readLoop to avoid blocking the WebSocket read path.
func (c *client) processLoop(ctx context.Context, wg *sync.WaitGroup, totalAcked, totalPushed, totalReceipts *int64) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case data, ok := <-c.packetCh:
			if !ok {
				return
			}
			c.handlePacket(data, totalAcked, totalPushed, totalReceipts)
		}
	}
}

func (c *client) handlePacket(data []byte, totalAcked, totalPushed, totalReceipts *int64) {
	var pkt v1.Packet
	if err := proto.Unmarshal(data, &pkt); err != nil {
		return
	}

	switch pkt.Cmd {
	case v1.Command_CMD_PUBLISH:
		reply := pkt.GetSendReply()
		if reply != nil {
			if start, ok := loadStarts.Load(reply.ClientMsgId); ok {
				c.recordAck(time.Since(start.(time.Time)).Seconds())
				atomic.AddInt64(totalAcked, 1)
			}
		}
	case v1.Command_CMD_NOTIFY_BATCH:
		batch := pkt.GetNotifyBatch()
		if batch == nil {
			return
		}
		acks := make([]*v1.AckRequest, 0, len(batch.GetMessages()))
		for _, push := range batch.GetMessages() {
			if push == nil {
				continue
			}
			if start, ok := loadStarts.Load(push.GetClientMsgId()); ok {
				c.recordPush(time.Since(start.(time.Time)).Seconds())
				atomic.AddInt64(totalPushed, 1)
			}
			if *autoAck {
				acks = append(acks, &v1.AckRequest{
					MsgId: push.GetMsgId(), Topic: push.GetTopic(), TopicSeq: push.GetTopicSeq(),
				})
			}
		}
		if len(acks) > 0 {
			c.sendAckBatch(acks)
		}
	case v1.Command_CMD_SEND_RECEIPT:
		receipt := pkt.GetSendReceipt()
		if receipt != nil {
			if start, ok := loadStarts.Load(receipt.ClientMsgId); ok {
				c.recordReceipt(time.Since(start.(time.Time)).Seconds())
				atomic.AddInt64(totalReceipts, 1)
			}
		}
	}
}

func (c *client) writePacket(pkt *v1.Packet) error {
	data, err := proto.Marshal(pkt)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.conn.WriteMessage(websocket.BinaryMessage, data)
}

func (c *client) nextSeq() uint64 {
	return c.seq.Add(1)
}

// sendAck mirrors SDK/Web auto-ack: every delivered notification is
// acknowledged to the gateway. It is opt-in so raw throughput runs can be
// compared with and without the ACK/backfill load.
func (c *client) sendAck(push *v1.MessagePush) {
	if push == nil {
		return
	}
	pkt := &v1.Packet{
		Cmd: v1.Command_CMD_ACK,
		Seq: c.nextSeq(),
		Payload: &v1.Packet_AckReq{AckReq: &v1.AckRequest{
			MsgId: push.GetMsgId(), Topic: push.GetTopic(), TopicSeq: push.GetTopicSeq(),
		}},
	}
	if err := c.writePacket(pkt); err != nil {
		return
	}
}

func (c *client) sendAckBatch(acks []*v1.AckRequest) {
	if len(acks) == 0 {
		return
	}
	pkt := &v1.Packet{
		Cmd: v1.Command_CMD_ACK_BATCH,
		Seq: c.nextSeq(),
		Payload: &v1.Packet_AckBatchReq{AckBatchReq: &v1.AckBatchRequest{
			Acks: acks,
		}},
	}
	if err := c.writePacket(pkt); err != nil {
		return
	}
}

func (c *client) pickReceiver(idx int, clients []*client) *client {
	// Send to the next user in the ring.
	target := (idx + 1) % len(clients)
	for attempts := 0; attempts < len(clients); attempts++ {
		if clients[target] != nil && clients[target].userID != c.userID {
			return clients[target]
		}
		target = (target + 1) % len(clients)
	}
	return nil
}

func (c *client) recordAck(sec float64) {
	c.ackLatencies = append(c.ackLatencies, sec*1000)
}

func (c *client) recordPush(sec float64) {
	c.pushLatencies = append(c.pushLatencies, sec*1000)
}

func (c *client) recordReceipt(sec float64) {
	c.receiptLatencies = append(c.receiptLatencies, sec*1000)
}

func (c *client) resetLatencies() {
	c.ackLatencies = c.ackLatencies[:0]
	c.pushLatencies = c.pushLatencies[:0]
	c.receiptLatencies = c.receiptLatencies[:0]
}

func min(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
