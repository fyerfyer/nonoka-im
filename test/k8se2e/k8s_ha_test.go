// Package k8se2e contains opt-in end-to-end checks against the multi-node kind
// HA lab. The default `go test ./...` run skips them; set NONOKA_K8S_E2E=1
// after `make k8s-up` (or scripts/k8s-up.sh) to execute them.
package k8se2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	defaultContext   = "kind-nonoka-ha"
	defaultNamespace = "nonoka"
	defaultBaseURL   = "http://127.0.0.1:18000"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

func requireEnv(t *testing.T) {
	t.Helper()
	if os.Getenv("NONOKA_K8S_E2E") != "1" {
		t.Skip("set NONOKA_K8S_E2E=1 after starting the multi-node kind lab")
	}
	if _, err := exec.LookPath("kubectl"); err != nil {
		t.Skip("kubectl not found in PATH")
	}
}

func kubectl(t *testing.T, ctx context.Context, args ...string) string {
	t.Helper()
	contextName := envDefault("NONOKA_K8S_CONTEXT", defaultContext)
	ns := envDefault("NONOKA_K8S_NAMESPACE", defaultNamespace)
	full := append([]string{"--context", contextName, "-n", ns}, args...)
	cmd := exec.CommandContext(ctx, "kubectl", full...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("kubectl %v: %v\n%s", args, err, out)
	}
	return string(out)
}

func envDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// expectedNodes reads NONOKA_K8S_EXPECTED_NODES so the same smoke test works
// for the multi-node HA lab and smaller lab profiles.
func expectedNodes() int {
	raw := envDefault("NONOKA_K8S_EXPECTED_NODES", "4")
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 4
	}
	return n
}

// expectedComponents reads NONOKA_K8S_COMPONENTS (comma-separated). IM-only
// profiles can set "gateway,msgworker"; the full HA lab uses the default.
func expectedComponents() []string {
	raw := envDefault("NONOKA_K8S_COMPONENTS", "gateway,msgworker,agent-worker,bot-worker")
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if name := strings.TrimSpace(part); name != "" {
			out = append(out, name)
		}
	}
	return out
}

func httpGet(t *testing.T, ctx context.Context, url string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s = %d: %s", url, resp.StatusCode, body)
	}
}

// TestK8sHALabSmoke verifies the cluster shape and the public health endpoints.
// It is intentionally read-only and cheap enough to run after every lab start.
func TestK8sHALabSmoke(t *testing.T) {
	requireEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	nodes := kubectl(t, ctx, "get", "nodes", "-o", "jsonpath={.items[*].status.conditions[?(@.type==\"Ready\")].status}")
	ready := strings.Fields(nodes)
	if want := expectedNodes(); len(ready) != want {
		t.Fatalf("expected %d Ready nodes, got %d (%q)", want, len(ready), nodes)
	}
	for _, status := range ready {
		if status != "True" {
			t.Fatalf("node readiness = %q, want all True", ready)
		}
	}

	for _, component := range expectedComponents() {
		out := kubectl(t, ctx, "get", "deployment",
			"-l", "app.kubernetes.io/component="+component,
			"-o", "jsonpath={.items[*].status.availableReplicas}")
		fields := strings.Fields(out)
		if len(fields) == 0 {
			t.Fatalf("%s deployment has no available replicas (%q)", component, out)
		}
		for _, field := range fields {
			n, err := strconv.Atoi(field)
			if err != nil || n < 1 {
				t.Fatalf("%s deployment available replicas = %q", component, out)
			}
		}
	}

	for _, path := range []string{"/healthz", "/readyz"} {
		httpGet(t, ctx, strings.TrimRight(envDefault("NONOKA_K8S_BASE_URL", defaultBaseURL), "/")+path)
	}

	for _, kind := range []string{"poddisruptionbudget", "horizontalpodautoscaler", "ingress", "networkpolicy"} {
		out := kubectl(t, ctx, "get", kind, "-o", "name")
		if strings.TrimSpace(out) == "" {
			t.Fatalf("expected at least one %s in namespace %s", kind, defaultNamespace)
		}
	}
}

// TestK8sHADrills runs the cheap, deterministic drills. Heavy drills (node
// drain, HPA, ingress, agent kill) stay in scripts/k8s-ha-drill.sh so they can
// be scheduled explicitly; set NONOKA_K8S_E2E_DRILLS=all to run them here too.
func TestK8sHADrills(t *testing.T) {
	requireEnv(t)
	root := repoRoot(t)
	script := filepath.Join(root, "scripts", "k8s-ha-drill.sh")
	if _, err := os.Stat(script); err != nil {
		t.Skipf("drill script not present: %v", err)
	}

	drills := []string{"pdb", "topology"}
	rawDrills := strings.TrimSpace(os.Getenv("NONOKA_K8S_E2E_DRILLS"))
	switch {
	case rawDrills == "all":
		drills = []string{"pdb", "topology", "drain", "rollout", "hpa", "ingress", "netpol", "agent"}
	case rawDrills != "":
		drills = drills[:0]
		for _, part := range strings.Split(rawDrills, ",") {
			if name := strings.TrimSpace(part); name != "" {
				drills = append(drills, name)
			}
		}
	}

	for _, drill := range drills {
		drill := drill
		t.Run(drill, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", script, drill)
			cmd.Dir = root
			contextName := envDefault("NONOKA_K8S_CONTEXT", defaultContext)
			namespace := envDefault("NONOKA_K8S_NAMESPACE", defaultNamespace)
			clusterName := strings.TrimPrefix(contextName, "kind-")
			cmd.Env = append(os.Environ(),
				"NONOKA_K8S_CONTEXT="+contextName,
				"NONOKA_K8S_NAMESPACE="+namespace,
				"KUBE_CONTEXT="+contextName,
				"NAMESPACE="+namespace,
				"CLUSTER_NAME="+clusterName,
			)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("drill %s failed: %v\n%s", drill, err, out)
			}
			fmt.Printf("drill %s passed\n", drill)
		})
	}
}
