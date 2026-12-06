package architecture

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const module = "github.com/fyerfyer/nonoka-im"

// dependencyRule is one row of the architecture matrix. A package must not
// import any forbidden prefix, either directly (direct=true) or anywhere in
// its transitive dependency graph.
type dependencyRule struct {
	name      string
	packages  []string
	forbidden []string
	direct    bool
	reason    string
}

// dependencyMatrix is the authoritative list of forbidden dependency edges.
// Keep entries grouped by the layer that owns the boundary, and prefer
// transitive checks unless a legitimate deep dependency would make the rule
// meaningless.
var dependencyMatrix = []dependencyRule{
	{
		name: "service/no-storage-or-gateway",
		packages: []string{
			module + "/internal/service",
		},
		forbidden: []string{
			module + "/internal/data",
			module + "/internal/im/storage",
			module + "/internal/im/consumer",
			module + "/internal/im/push",
			module + "/internal/gateway",
			module + "/internal/agent/eino",
			module + "/internal/agent/mcp",
			module + "/internal/agent/tools/builtin",
			module + "/internal/bot/delivery",
			module + "/internal/bot/stream",
		},
		reason: "transport adapters convert DTOs and call app/biz; storage, gateway internals and runtime adapters belong below them. Generated api/* protos are the service's DTO layer and are intentionally allowed.",
	},
	{
		name: "agent-app/no-adapters",
		packages: []string{
			module + "/internal/agent/app/...",
		},
		// internal/realtime is the shared run-stream contract (RunEvent,
		// RunEventSink), not a storage/transport adapter, so it is allowed.
		forbidden: []string{
			module + "/internal/agent/eino",
			module + "/internal/agent/adapters",
			module + "/internal/agent/bootstrap",
			module + "/internal/agent/executor",
			module + "/internal/agent/worker",
			module + "/internal/agent/store",
			module + "/internal/agent/runtimecache",
			module + "/internal/agent/tools/builtin",
			module + "/internal/agent/mcp",
			module + "/internal/data",
			module + "/internal/im/storage",
			module + "/internal/service",
			module + "/internal/gateway",
			module + "/internal/httpapi",
		},
		reason: "agent usecases depend on domain/port contracts; Eino, MCP, storage and transport adapters implement those contracts.",
	},
	{
		name: "agent-app/no-generated-api",
		packages: []string{
			module + "/internal/agent/app/...",
		},
		forbidden: []string{
			module + "/api",
		},
		direct: true,
		reason: "agent usecases exchange domain/port types, not wire DTOs. Transitive proto imports via the shared realtime contract are allowed.",
	},
	{
		name: "im-app/no-adapters",
		packages: []string{
			module + "/internal/im/app",
		},
		forbidden: []string{
			module + "/internal/im/storage",
			module + "/internal/im/consumer",
			module + "/internal/im/push",
			module + "/internal/data",
			module + "/internal/authz",
			module + "/internal/service",
			module + "/internal/gateway",
			module + "/internal/httpapi",
		},
		reason: "IM usecases own sequencing and fan-out decisions; Mongo, Kafka, push and authorization are adapters.",
	},
	{
		name: "gateway/no-storage",
		packages: []string{
			module + "/internal/gateway",
		},
		forbidden: []string{
			module + "/internal/data",
			module + "/internal/im/storage",
			module + "/internal/service",
		},
		reason: "the WebSocket gateway routes messages through im/app ports and must not read storage directly.",
	},
	{
		name: "kafka/no-storage-drivers",
		packages: []string{
			module + "/internal/kafka",
		},
		forbidden: []string{
			"gorm.io",
			"go.mongodb.org/mongo-driver",
			"github.com/jackc/pgx",
		},
		reason: "the shared Kafka transport classifies only the driver-free transient sentinel; storage adapters translate Mongo/Postgres failures before they reach the consumer.",
	},
	{
		name: "data/no-transport",
		packages: []string{
			module + "/internal/data/...",
		},
		forbidden: []string{
			module + "/internal/httpapi",
			module + "/internal/service",
			module + "/internal/gateway",
			module + "/api",
		},
		reason: "repositories implement domain/port interfaces and must not depend on HTTP, generated API types or gateway code.",
	},
	{
		name: "domain/pure",
		packages: []string{
			module + "/internal/agent/domain",
			module + "/internal/im/domain",
			module + "/internal/bot/domain",
		},
		forbidden: []string{
			"gorm.io",
			"go.mongodb.org/mongo-driver",
			"cloudwego/eino",
			"net/http",
			module + "/api",
			module + "/internal/data",
			module + "/internal/service",
			module + "/internal/gateway",
			module + "/internal/agent/app",
			module + "/internal/agent/eino",
			module + "/internal/im/storage",
			module + "/internal/realtime",
		},
		reason: "domain entities are pure: no ORM/driver/runtime/transport/framework types.",
	},
	{
		name: "agent-port/pure",
		packages: []string{
			module + "/internal/agent/port",
		},
		forbidden: []string{
			"gorm.io",
			"go.mongodb.org/mongo-driver",
			"cloudwego/eino",
			"net/http",
			module + "/api",
			module + "/internal/data",
			module + "/internal/agent/eino",
			module + "/internal/service",
		},
		reason: "runtime ports are owned by the application and stay adapter-agnostic.",
	},
	{
		name: "realtime/shared-contract",
		packages: []string{
			module + "/internal/realtime",
		},
		forbidden: []string{
			module + "/internal/data",
			module + "/internal/im/storage",
			module + "/internal/service",
			module + "/internal/gateway",
		},
		reason: "the shared realtime contract is imported by both IM and agent workers; it must not pull storage or transport adapters into either side.",
	},
	{
		name: "messaging/contracts-only",
		packages: []string{
			module + "/internal/messaging",
		},
		forbidden: []string{
			module + "/internal/data",
			module + "/internal/im/storage",
			module + "/internal/msgworker",
		},
		reason: "the messaging root package holds cross-service DTOs; adapters live in messaging/* subpackages.",
	},
	{
		name: "bot-app/no-adapters",
		packages: []string{
			module + "/internal/bot/app",
		},
		forbidden: []string{
			module + "/internal/data",
			module + "/internal/bot/adapters",
			module + "/internal/bot/delivery",
			module + "/internal/bot/stream",
			module + "/internal/service",
			"gorm.io",
			"go.mongodb.org/mongo-driver",
		},
		reason: "bot usecases depend on ports; HTTP webhook delivery and Redis streams are adapters.",
	},
	{
		name: "llm/no-adapters",
		packages: []string{
			module + "/internal/llm",
		},
		forbidden: []string{
			module + "/internal/agent/eino",
			module + "/internal/data",
			module + "/internal/service",
		},
		reason: "model catalog and endpoint resolution are platform usecases, not runtime or transport adapters.",
	},
	{
		name: "agent-skillspec/pure",
		packages: []string{
			module + "/internal/agent/skillspec",
		},
		forbidden: []string{
			module + "/internal/agent/eino",
			module + "/internal/data",
			"gorm.io",
			"go.mongodb.org/mongo-driver",
			"net/http",
		},
		reason: "SKILL.md parsing/validation is a pure library.",
	},
	{
		name: "agent-bootstrap/no-data",
		packages: []string{
			module + "/internal/agent/bootstrap",
		},
		forbidden: []string{
			module + "/internal/data",
		},
		reason: "bootstrap seeds catalogs through ports; it must not reach into repository implementations.",
	},
	{
		name: "agent-data/no-im-data",
		packages: []string{
			module + "/internal/data/agent",
		},
		forbidden: []string{
			module + "/internal/data/im",
		},
		reason: "data subdomains stay independent and share domain/port types instead of importing each other's stores.",
	},
}

func TestDependencyMatrix(t *testing.T) {
	for _, rule := range dependencyMatrix {
		rule := rule
		t.Run(rule.name, func(t *testing.T) {
			if rule.reason == "" {
				t.Fatalf("architecture rule %q has no rationale", rule.name)
			}
			for _, pkg := range expandPackages(t, rule.packages) {
				assertNoDeps(t, pkg, rule.direct, rule.name, rule.forbidden...)
			}
		})
	}
}

func TestSDKPublicAPIHasNoProtoTypes(t *testing.T) {
	dir := filepath.Join(repoRoot(t), "pkg", "sdk")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	type parsedFile struct {
		file    *ast.File
		aliases map[string]bool
	}
	var files []parsedFile
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		aliases := map[string]bool{}
		for _, spec := range file.Imports {
			importPath := strings.Trim(spec.Path.Value, `"`)
			if !strings.HasPrefix(importPath, module+"/api/") {
				continue
			}
			alias := filepath.Base(importPath)
			if spec.Name != nil {
				alias = spec.Name.Name
			}
			aliases[alias] = true
		}
		files = append(files, parsedFile{file: file, aliases: aliases})
	}

	check := func(aliases map[string]bool, expr ast.Expr) {
		ast.Inspect(expr, func(node ast.Node) bool {
			selector, ok := node.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := selector.X.(*ast.Ident)
			if ok && aliases[ident.Name] {
				t.Errorf("pkg/sdk public API exposes %s.%s", ident.Name, selector.Sel.Name)
			}
			return true
		})
	}
	for _, parsed := range files {
		for _, decl := range parsed.file.Decls {
			switch typed := decl.(type) {
			case *ast.FuncDecl:
				if typed.Name.IsExported() {
					check(parsed.aliases, typed.Type)
				}
			case *ast.GenDecl:
				for _, spec := range typed.Specs {
					switch item := spec.(type) {
					case *ast.TypeSpec:
						if item.Name.IsExported() {
							check(parsed.aliases, item.Type)
						}
					case *ast.ValueSpec:
						exported := false
						for _, name := range item.Names {
							exported = exported || name.IsExported()
						}
						if exported && item.Type != nil {
							check(parsed.aliases, item.Type)
						}
					}
				}
			}
		}
	}
}

// expandPackages resolves go-list patterns such as .../internal/data/... into
// concrete import paths while leaving ordinary import paths untouched.
func expandPackages(t *testing.T, patterns []string) []string {
	t.Helper()
	var out []string
	for _, pattern := range patterns {
		pattern := pattern
		if !strings.Contains(pattern, "...") {
			out = append(out, pattern)
			continue
		}
		cmd := exec.Command("go", "list", pattern)
		cmd.Dir = repoRoot(t)
		raw, err := cmd.Output()
		if err != nil {
			t.Fatalf("go list %s: %v", pattern, err)
		}
		out = append(out, strings.Fields(string(raw))...)
	}
	return out
}

// packageDeps returns the transitive import graph of one package.
func packageDeps(t *testing.T, pkg string) []string {
	t.Helper()
	cmd := exec.Command("go", "list", "-deps", pkg)
	cmd.Dir = repoRoot(t)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -deps %s: %v", pkg, err)
	}
	return strings.Fields(string(out))
}

// packageImports returns the direct imports of one package.
func packageImports(t *testing.T, pkg string) []string {
	t.Helper()
	cmd := exec.Command("go", "list", "-f", `{{join .Imports "\n"}}`, pkg)
	cmd.Dir = repoRoot(t)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list -f imports %s: %v", pkg, err)
	}
	return strings.Fields(string(out))
}

func assertNoDeps(t *testing.T, pkg string, direct bool, rule string, forbidden ...string) {
	t.Helper()
	imports := packageDeps(t, pkg)
	if direct {
		imports = packageImports(t, pkg)
	}
	for _, dep := range imports {
		for _, prefix := range forbidden {
			if dep == prefix || strings.HasPrefix(dep, prefix+"/") {
				t.Errorf("rule %s: %s must not depend on %s (found %s)", rule, pkg, prefix, dep)
			}
		}
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}
