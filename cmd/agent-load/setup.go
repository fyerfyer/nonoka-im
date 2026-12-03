package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fyerfyer/nonoka-im/pkg/sdk"
)

const setupStateVersion = 1

// setupState is the reusable description of one generated workload. It
// contains access tokens, so files are written with mode 0600.
type setupState struct {
	Version    int          `json:"version"`
	BaseURL    string       `json:"baseUrl,omitempty"`
	CreatedAt  time.Time    `json:"createdAt"`
	ModelID    int64        `json:"modelId"`
	ModelKey   string       `json:"modelKey,omitempty"`
	HotAgents  int          `json:"hotAgents"`
	AgentCount int          `json:"agentCount"`
	Users      []stateUser  `json:"users"`
	Agents     []stateAgent `json:"agents"`
}

type stateUser struct {
	Index     int    `json:"index"`
	UserID    int64  `json:"userId"`
	Username  string `json:"username,omitempty"`
	Token     string `json:"token"`
	AgentID   int64  `json:"agentId"`
	BotUserID int64  `json:"botUserId"`
	Topic     string `json:"topic"`
}

type stateAgent struct {
	ID          int64  `json:"id"`
	BotUserID   int64  `json:"botUserId"`
	OwnerUserID int64  `json:"ownerUserId"`
	Name        string `json:"name,omitempty"`
}

// agentPlan decides how many agents to create and how users map onto them.
// -agents wins when set; otherwise -hot-agents selects a shared pool. A
// hot-agent count of 0 (or >= users) means one agent per user.
type agentPlan struct {
	Count     int
	PerUser   bool
	HotAgents int
}

func planAgents(users, agents, hotAgents int) agentPlan {
	if agents > 0 {
		return agentPlan{Count: agents}
	}
	if hotAgents <= 0 || hotAgents >= users {
		return agentPlan{Count: users, PerUser: true}
	}
	return agentPlan{Count: hotAgents, HotAgents: hotAgents}
}

func (p agentPlan) agentIndex(userIndex int) int {
	if p.PerUser {
		return userIndex
	}
	return userIndex % p.Count
}

func (p agentPlan) ownerIndex(agentIndex, users int) int {
	return agentIndex % users
}

func setupAll(ctx context.Context, o options) (*setupState, error) {
	started := time.Now()
	tag := strconv.FormatInt(started.UnixNano(), 10)
	logf("setup: registering/logging in %d users via %s (concurrency %d)", o.Users, o.BaseURL, o.SetupConcurrency)

	users := make([]stateUser, o.Users)
	var finished int64
	err := concurrentEach(o.Users, o.SetupConcurrency, func(i int) error {
		user, err := setupUser(ctx, o, tag, i)
		if err != nil {
			return fmt.Errorf("user %d: %w", i, err)
		}
		users[i] = user
		if done := atomic.AddInt64(&finished, 1); o.Users >= 16 && done%16 == 0 {
			logf("setup: %d/%d users ready", done, o.Users)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("register/login: %w", err)
	}

	clients := make([]*sdk.Client, o.Users)
	closeClients := func() {
		for _, client := range clients {
			if client != nil {
				_ = client.Close()
			}
		}
	}
	defer closeClients()
	for i := range users {
		client, err := sdk.New(sdk.Config{
			BaseURL:     o.BaseURL,
			TokenSource: sdk.StaticToken(users[i].Token),
			Timeout:     30 * time.Second,
		})
		if err != nil {
			return nil, fmt.Errorf("sdk client for user %d: %w", i, err)
		}
		clients[i] = client
	}

	models, _, err := clients[0].Models.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list models: %w", err)
	}
	model, err := pickModel(models, o.ModelID)
	if err != nil {
		return nil, err
	}
	logf("setup: using model %d (%s, provider=%s, supportsTools=%t, curated=%t)",
		model.ID, model.ModelKey, model.Provider, model.SupportsTools, model.Curated)

	plan := planAgents(o.Users, o.Agents, o.HotAgents)
	logf("setup: creating %d agent(s) for %d user(s) (one per user=%t, hot pool=%d)",
		plan.Count, o.Users, plan.PerUser, plan.HotAgents)

	agents := make([]stateAgent, plan.Count)
	var agentsDone int64
	err = concurrentEach(plan.Count, o.SetupConcurrency, func(i int) error {
		ownerIndex := plan.ownerIndex(i, o.Users)
		owner := users[ownerIndex]
		name := fmt.Sprintf("agent-load-%s-%d", tag, i)
		agent, err := clients[ownerIndex].Agents.Create(ctx, sdk.AgentInput{
			Name:        name,
			Description: "Synthetic agent created by cmd/agent-load.",
			Instruction: "Reply briefly.",
			ModelID:     model.ID,
			MaxTokens:   128,
		})
		if err != nil {
			return fmt.Errorf("create agent %d as user %d: %w", i, owner.UserID, err)
		}
		revision := draftRevision(agent)
		if revision == 0 {
			agent, err = clients[ownerIndex].Agents.Get(ctx, agent.ID)
			if err != nil {
				return fmt.Errorf("get agent %d: %w", i, err)
			}
			revision = draftRevision(agent)
		}
		if revision == 0 {
			return fmt.Errorf("agent %d has no draft revision", i)
		}
		if _, err := clients[ownerIndex].Agents.Publish(ctx, agent.ID, revision, "agent-load"); err != nil {
			return fmt.Errorf("publish agent %d: %w", i, err)
		}
		agents[i] = stateAgent{
			ID: agent.ID, BotUserID: agent.BotUserID,
			OwnerUserID: agent.OwnerUserID, Name: agent.Name,
		}
		if done := atomic.AddInt64(&agentsDone, 1); plan.Count >= 8 && done%8 == 0 {
			logf("setup: %d/%d agents published", done, plan.Count)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("create/publish agents: %w", err)
	}

	// The agent worker re-checks CanUseAgent for the actor. A shared agent must
	// therefore be granted to every non-owner user that will message it;
	// otherwise the run is cancelled with access_revoked before it starts.
	if !plan.PerUser {
		type shareJob struct {
			userIndex  int
			agentIndex int
		}
		jobs := make([]shareJob, 0, o.Users)
		for userIndex := range users {
			agentIndex := plan.agentIndex(userIndex)
			if agents[agentIndex].OwnerUserID == users[userIndex].UserID {
				continue
			}
			jobs = append(jobs, shareJob{userIndex: userIndex, agentIndex: agentIndex})
		}
		logf("setup: sharing %d agent/user pair(s) for the shared pool", len(jobs))
		err = concurrentEach(len(jobs), o.SetupConcurrency, func(i int) error {
			job := jobs[i]
			ownerIndex := plan.ownerIndex(job.agentIndex, o.Users)
			target := strconv.FormatInt(users[job.userIndex].UserID, 10)
			if err := clients[ownerIndex].Agents.Share(ctx, agents[job.agentIndex].ID, "user", target, "viewer", true); err != nil {
				return fmt.Errorf("share agent %d with user %d: %w", agents[job.agentIndex].ID, users[job.userIndex].UserID, err)
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("share agents: %w", err)
		}
	}

	for i := range users {
		agent := agents[plan.agentIndex(i)]
		users[i].AgentID = agent.ID
		users[i].BotUserID = agent.BotUserID
		users[i].Topic = sdk.P2PTopic(users[i].UserID, agent.BotUserID)
	}

	effectiveHotAgents := plan.HotAgents
	if !plan.PerUser && effectiveHotAgents == 0 {
		effectiveHotAgents = plan.Count
	}
	return &setupState{
		Version:    setupStateVersion,
		BaseURL:    o.BaseURL,
		CreatedAt:  started,
		ModelID:    model.ID,
		ModelKey:   model.ModelKey,
		HotAgents:  effectiveHotAgents,
		AgentCount: plan.Count,
		Users:      users,
		Agents:     agents,
	}, nil
}

func setupUser(ctx context.Context, o options, tag string, index int) (stateUser, error) {
	username := fmt.Sprintf("agentload-%s-%d", tag, index)
	client, err := sdk.New(sdk.Config{BaseURL: o.BaseURL, Timeout: 30 * time.Second})
	if err != nil {
		return stateUser{}, err
	}
	defer func() { _ = client.Close() }()

	err = retrySDK(ctx, 4, func() error {
		_, err := client.Auth.Register(ctx, username, o.Password)
		if err != nil && sdk.IsConflict(err) {
			return nil
		}
		return err
	})
	if err != nil {
		return stateUser{}, fmt.Errorf("register %s: %w", username, err)
	}

	var pair *sdk.TokenPair
	err = retrySDK(ctx, 4, func() error {
		p, err := client.Auth.Login(ctx, username, o.Password, "agent-load")
		if err == nil {
			pair = p
		}
		return err
	})
	if err != nil {
		return stateUser{}, fmt.Errorf("login %s: %w", username, err)
	}
	if pair == nil || pair.UserID <= 0 || pair.Token == "" {
		return stateUser{}, fmt.Errorf("login %s returned no usable token", username)
	}
	return stateUser{Index: index, UserID: pair.UserID, Username: username, Token: pair.Token}, nil
}

func pickModel(models []sdk.Model, want int64) (*sdk.Model, error) {
	if want > 0 {
		for i := range models {
			if models[i].ID != want {
				continue
			}
			if !models[i].Enabled {
				return nil, fmt.Errorf("model %d is disabled", want)
			}
			if !models[i].Curated {
				return nil, fmt.Errorf("model %d is not curated; agent creation requires a curated model", want)
			}
			return &models[i], nil
		}
		return nil, fmt.Errorf("model %d is not in the enabled catalog", want)
	}
	if len(models) == 0 {
		return nil, errors.New("model catalog is empty; start the agent-worker so it can bootstrap the catalog")
	}
	// Prefer a curated tool-enabled model: Publish rejects non-curated models
	// and tool-enabled models exercise the normal agent configuration.
	var curated *sdk.Model
	for i := range models {
		m := &models[i]
		if !m.Enabled {
			continue
		}
		if m.Curated && m.SupportsTools {
			return m, nil
		}
		if m.Curated && curated == nil {
			curated = m
		}
	}
	if curated != nil {
		return curated, nil
	}
	for i := range models {
		if models[i].Enabled {
			logf("warning: model %d (%s) is enabled but not curated; agent creation may fail", models[i].ID, models[i].ModelKey)
			return &models[i], nil
		}
	}
	return nil, errors.New("no enabled model in the catalog; start the agent-worker so it can bootstrap the catalog")
}

func draftRevision(agent *sdk.Agent) int64 {
	if agent == nil || agent.Draft == nil {
		return 0
	}
	return agent.Draft.Revision
}

func concurrentEach(n, limit int, fn func(int) error) error {
	if n <= 0 {
		return nil
	}
	if limit < 1 {
		limit = 1
	}
	sem := make(chan struct{}, limit)
	errCh := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if err := fn(index); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	return <-errCh
}

func retrySDK(ctx context.Context, attempts int, fn func() error) error {
	var last error
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		last = fn()
		if last == nil {
			return nil
		}
		if attempt+1 >= attempts || !sdk.Retryable(last) {
			return last
		}
		delay := time.Duration(attempt+1) * 250 * time.Millisecond
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return last
}

func writeState(path string, state *setupState) error {
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp, err := os.CreateTemp(dir, ".agent-load-state-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

func readState(path string) (*setupState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var state setupState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	if state.Version != 0 && state.Version != setupStateVersion {
		return nil, fmt.Errorf("unsupported state version %d (want %d)", state.Version, setupStateVersion)
	}
	if len(state.Users) == 0 {
		return nil, fmt.Errorf("%s contains no users", path)
	}
	if len(state.Agents) == 0 {
		return nil, fmt.Errorf("%s contains no agents", path)
	}
	return &state, nil
}
