// Command agent-load is an end-to-end load generator for the Nonoka Agent
// platform. It registers users through the public SDK, creates and shares
// published agents, sends P2P messages to an agent bot, and measures the time
// from send attempt to the terminal agent run event delivered over WebSocket.
//
// The generator only uses pkg/sdk: it never talks to Kafka, MongoDB,
// PostgreSQL or internal packages directly.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

type options struct {
	BaseURL     string
	Gateways    string
	GatewayURLs []string
	Users       int
	Agents      int
	HotAgents   int
	Rate        float64
	Duration    time.Duration
	Warmup      time.Duration
	Cooldown    time.Duration
	Password    string
	ModelID     int64

	SetupConcurrency int
	Out              string
	StateFile        string
	SetupOnly        bool
	JSON             bool
}

func defaultOptions() options {
	return options{
		BaseURL:          "http://127.0.0.1:8000",
		Gateways:         "ws://127.0.0.1:8000/ws",
		Users:            32,
		Agents:           0,
		HotAgents:        1,
		Rate:             0.5,
		Duration:         30 * time.Second,
		Warmup:           5 * time.Second,
		Cooldown:         5 * time.Second,
		Password:         "pass123456",
		SetupConcurrency: 4,
	}
}

func main() {
	o := defaultOptions()
	flag.StringVar(&o.BaseURL, "base-url", o.BaseURL, "HTTP API base URL")
	flag.StringVar(&o.Gateways, "gateways", o.Gateways, "Comma-separated WebSocket gateway URLs")
	flag.IntVar(&o.Users, "users", o.Users, "Number of load users")
	flag.IntVar(&o.Agents, "agents", o.Agents, "Total agents to create (0 = derive from -hot-agents)")
	flag.IntVar(&o.HotAgents, "hot-agents", o.HotAgents, "Shared agents users are distributed across (0 or >= users = one per user)")
	flag.Float64Var(&o.Rate, "rate", o.Rate, "Messages per second per user")
	flag.DurationVar(&o.Duration, "duration", o.Duration, "Measured window")
	flag.DurationVar(&o.Warmup, "warmup", o.Warmup, "Warmup window before measuring")
	flag.DurationVar(&o.Cooldown, "cooldown", o.Cooldown, "Post-window drain window before reporting")
	flag.StringVar(&o.Password, "password", o.Password, "Password for generated users")
	flag.Int64Var(&o.ModelID, "model-id", o.ModelID, "Model catalog ID (0 = first enabled curated model)")
	flag.IntVar(&o.SetupConcurrency, "setup-concurrency", o.SetupConcurrency, "Concurrent setup/connect requests")
	flag.StringVar(&o.Out, "out", o.Out, "Write the JSON report to this path")
	flag.StringVar(&o.StateFile, "state-file", o.StateFile, "JSON setup state to reuse; -setup-only writes it")
	flag.BoolVar(&o.SetupOnly, "setup-only", o.SetupOnly, "Register users, create agents, write -state-file and exit")
	flag.BoolVar(&o.JSON, "json", o.JSON, "Print a compact JSON report to stdout")
	flag.Parse()

	if err := o.validate(); err != nil {
		fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, o); err != nil {
		fatal(err)
	}
}

func (o *options) validate() error {
	if strings.TrimSpace(o.BaseURL) == "" {
		return errors.New("-base-url is required")
	}
	o.BaseURL = strings.TrimRight(strings.TrimSpace(o.BaseURL), "/")
	if o.Users < 1 {
		return errors.New("-users must be >= 1")
	}
	if o.Agents < 0 {
		return errors.New("-agents must be >= 0")
	}
	if o.HotAgents < 0 {
		return errors.New("-hot-agents must be >= 0")
	}
	if o.Rate <= 0 {
		return errors.New("-rate must be > 0")
	}
	if o.Duration <= 0 {
		return errors.New("-duration must be > 0")
	}
	if o.Warmup < 0 {
		return errors.New("-warmup must be >= 0")
	}
	if o.Cooldown < 0 {
		return errors.New("-cooldown must be >= 0")
	}
	if o.SetupConcurrency < 1 {
		return errors.New("-setup-concurrency must be >= 1")
	}
	if o.SetupOnly && o.StateFile == "" {
		return errors.New("-setup-only requires -state-file")
	}
	o.GatewayURLs = splitCSV(o.Gateways)
	if len(o.GatewayURLs) == 0 {
		return errors.New("-gateways must contain at least one WebSocket URL")
	}
	return nil
}

func run(ctx context.Context, o options) error {
	var state *setupState
	if !o.SetupOnly && o.StateFile != "" {
		loaded, err := readState(o.StateFile)
		switch {
		case err == nil:
			state = loaded
			logf("reusing setup state %s (%d users, %d agents)", o.StateFile, len(state.Users), len(state.Agents))
			if state.BaseURL != "" && strings.TrimRight(state.BaseURL, "/") != strings.TrimRight(o.BaseURL, "/") {
				logf("warning: state was created for %s but -base-url is %s; tokens only work on the same stack", state.BaseURL, o.BaseURL)
			}
			if o.Agents == 0 && state.HotAgents != o.HotAgents {
				logf("warning: state topology uses hot_agents=%d; -hot-agents=%d is ignored while reusing state", state.HotAgents, o.HotAgents)
			}
			if o.Agents > 0 && state.AgentCount != o.Agents {
				logf("warning: state topology created %d agents; -agents=%d is ignored while reusing state", state.AgentCount, o.Agents)
			}
			if o.ModelID > 0 && o.ModelID != state.ModelID {
				logf("warning: state was created with model %d; -model-id=%d is ignored while reusing state", state.ModelID, o.ModelID)
			}
		case errors.Is(err, fs.ErrNotExist):
			logf("state file %s not found; running setup", o.StateFile)
		default:
			return fmt.Errorf("read state file: %w", err)
		}
	}

	if o.SetupOnly {
		st, err := setupAll(ctx, o)
		if err != nil {
			return err
		}
		if err := writeState(o.StateFile, st); err != nil {
			return err
		}
		logf("setup complete: %d users, %d agents, model %d (%s); state written to %s (mode 0600)",
			len(st.Users), len(st.Agents), st.ModelID, st.ModelKey, o.StateFile)
		return nil
	}

	if state == nil {
		st, err := setupAll(ctx, o)
		if err != nil {
			return err
		}
		state = st
		if o.StateFile != "" {
			if err := writeState(o.StateFile, state); err != nil {
				return err
			}
			logf("setup state written to %s; reuse it with -state-file (JWT TTL is typically 1h)", o.StateFile)
		}
	}

	st, err := state.forUsers(o.Users)
	if err != nil {
		return err
	}
	report, err := runLoad(ctx, o, st)
	if err != nil {
		return err
	}

	if o.Out != "" {
		if err := writeReport(o.Out, report); err != nil {
			return err
		}
		logf("report written to %s", o.Out)
	}
	if o.JSON {
		data, err := json.Marshal(report)
		if err != nil {
			return err
		}
		fmt.Println(string(data))
		return nil
	}
	printHuman(os.Stdout, report)
	return nil
}

func (s *setupState) forUsers(n int) (*setupState, error) {
	if n < 1 {
		return nil, errors.New("need at least one user")
	}
	if len(s.Users) < n {
		return nil, fmt.Errorf("state file has %d users but -users=%d; rerun setup with at least %d users", len(s.Users), n, n)
	}
	cp := *s
	cp.Users = append([]stateUser(nil), s.Users[:n]...)
	for _, u := range cp.Users {
		if u.UserID <= 0 || u.Token == "" || u.AgentID <= 0 || u.BotUserID <= 0 || u.Topic == "" {
			return nil, fmt.Errorf("state user %d is incomplete (userId=%d agentId=%d botUserId=%d topic=%q); rerun setup",
				u.Index, u.UserID, u.AgentID, u.BotUserID, u.Topic)
		}
	}
	return &cp, nil
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "agent-load: %v\n", err)
	os.Exit(1)
}
