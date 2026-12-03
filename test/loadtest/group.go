package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fyerfyer/nonoka-im/pkg/sdk"
)

// runGroupSetup creates one group containing every user in -tokens-file and
// writes the topic to -group-topic-out. It never opens a WebSocket: the
// coordinator work happens before any measured shard starts.
func runGroupSetup() {
	if *tokensFile == "" {
		fmt.Println("-group-setup requires -tokens-file <userID,token CSV>")
		os.Exit(2)
	}
	if *groupTopicOut == "" {
		fmt.Println("-group-setup requires -group-topic-out <file>")
		os.Exit(2)
	}

	creds, err := readTokensFile(*tokensFile)
	if err != nil {
		fmt.Printf("read tokens file: %v\n", err)
		os.Exit(1)
	}
	if len(creds) < 2 {
		fmt.Printf("tokens file %s has %d usable users; a group needs at least 2\n", *tokensFile, len(creds))
		os.Exit(1)
	}

	memberIDs := make([]int64, 0, len(creds))
	for _, rec := range creds {
		memberIDs = append(memberIDs, rec.userID)
	}

	fmt.Printf("Group setup: creating one group with %d users from %s via %s\n",
		len(memberIDs), *tokensFile, *baseURL)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	topic, err := createGroupTopic(ctx, creds[0].token, memberIDs)
	if err != nil {
		fmt.Printf("create loadtest group: %v\n", err)
		os.Exit(1)
	}
	if err := writeGroupTopicFile(*groupTopicOut, topic); err != nil {
		fmt.Printf("write group topic: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Group setup complete: topic=%s members=%d written to %s\n",
		topic, len(memberIDs), *groupTopicOut)
}

// resolveGroupTopic returns -group-topic unchanged when the caller shares a
// group created by -group-setup, or creates a group from the users connected
// by this process. Newly created topics are written to -group-topic-out when
// set so a coordinator can reuse them.
func resolveGroupTopic(ctx context.Context, token string, memberIDs []int64) (string, error) {
	if *groupTopic != "" {
		fmt.Printf("Using shared group topic: %s (%d local members)\n", *groupTopic, len(memberIDs))
		if *groupTopicOut != "" {
			if err := writeGroupTopicFile(*groupTopicOut, *groupTopic); err != nil {
				return "", fmt.Errorf("write group topic: %w", err)
			}
		}
		return *groupTopic, nil
	}

	topic, err := createGroupTopic(ctx, token, memberIDs)
	if err != nil {
		return "", err
	}
	fmt.Printf("Group topic: %s (%d members)\n", topic, len(memberIDs))
	if *groupTopicOut != "" {
		if err := writeGroupTopicFile(*groupTopicOut, topic); err != nil {
			return "", fmt.Errorf("write group topic: %w", err)
		}
	}
	return topic, nil
}

func createGroupTopic(ctx context.Context, token string, memberIDs []int64) (string, error) {
	client, err := sdk.New(
		sdk.Config{BaseURL: *baseURL, TokenSource: sdk.StaticToken(token)},
		sdk.WithTimeout(2*time.Minute),
	)
	if err != nil {
		return "", err
	}
	defer client.Close()
	group, err := client.Groups.Create(ctx, fmt.Sprintf("loadtest-group-%d", time.Now().UnixNano()), memberIDs)
	if err != nil {
		return "", err
	}
	return group.Topic, nil
}

// writeGroupTopicFile writes a single topic string atomically, matching the
// token-file write style (temp file + rename).
func writeGroupTopicFile(path, topic string) error {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return fmt.Errorf("empty group topic")
	}
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp, err := os.CreateTemp(dir, ".loadtest-group-topic-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()

	if _, err := fmt.Fprintf(tmp, "%s\n", topic); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	fmt.Printf("Wrote group topic to %s\n", path)
	return nil
}
