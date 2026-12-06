GOHOSTOS:=$(shell go env GOHOSTOS)
GOPATH:=$(shell go env GOPATH)
VERSION=$(shell git describe --tags --always)

# Bearer token the integration tests use against the preshared-authenticated
# OpenFGA test container (docker-compose.test.yml). Only test recipes set it;
# it must NOT be exported globally, otherwise `make demo` would inject the
# test token into the demo stack and break OpenFGA auth there.
TEST_OPENFGA_TOKEN := OPENFGA_API_TOKEN=nonoka-openfga-test-key

# Upper bound for `make test-deps-up`; OpenFGA is behind a one-shot readiness
# barrier, so --wait now covers every long-running dependency.
TEST_DEPS_WAIT_TIMEOUT ?= 300

# Full integration suite budget. The suite shares one host with kind/Compose
# labs and can exceed 30m on a loaded developer machine without a code failure.
INTEGRATION_TIMEOUT ?= 45m

ifeq ($(GOHOSTOS), windows)
	#the `find.exe` is different from `find` in bash/shell.
	#to see https://docs.microsoft.com/en-us/windows-server/administration/windows-commands/find.
	#changed to use git-bash.exe to run find cli or other cli friendly, caused of every developer has a Git.
	#Git_Bash= $(subst cmd\,bin\bash.exe,$(dir $(shell where git)))
	Git_Bash=$(subst \,/,$(subst cmd\,bin\bash.exe,$(dir $(shell where git))))
	INTERNAL_PROTO_FILES=$(shell $(Git_Bash) -c "find internal -name *.proto")
	API_PROTO_FILES=$(shell $(Git_Bash) -c "find api -name *.proto")
else
	INTERNAL_PROTO_FILES=$(shell find internal -name *.proto)
	API_PROTO_FILES=$(shell find api -name *.proto)
endif

.PHONY: init
# init env
init:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	go install github.com/go-kratos/kratos/cmd/kratos/v2@latest
	go install github.com/go-kratos/kratos/cmd/protoc-gen-go-http/v2@latest
	go install github.com/google/gnostic/cmd/protoc-gen-openapi@latest
	go install github.com/google/wire/cmd/wire@latest

.PHONY: config
# generate internal proto
config:
	protoc --proto_path=./internal \
	       --proto_path=./third_party \
 	       --go_out=paths=source_relative:./internal \
	       $(INTERNAL_PROTO_FILES)

.PHONY: api
# generate api proto
api:
	protoc --proto_path=./api \
	       --proto_path=./third_party \
 	       --go_out=paths=source_relative:./api \
 	       --go-http_out=paths=source_relative:./api \
 	       --go-grpc_out=paths=source_relative:./api \
	       --openapi_out=fq_schema_naming=true,default_response=false:. \
	       $(API_PROTO_FILES)

.PHONY: search-reindex
# rebuild the optional Meilisearch message index from MongoDB
search-reindex:
	@go run ./cmd/search-index -conf ./configs/config.yaml

.PHONY: im-retention
# opt-in IM history purge; set RETENTION_DAYS and optionally RETENTION_DRY_RUN=1
im-retention:
	@go run ./cmd/im-retention -conf ./configs/config.yaml \
		-days $${RETENTION_DAYS:-0} $${RETENTION_DRY_RUN:+--dry-run} $${RETENTION_ARGS:-}

.PHONY: agent-bench
# run the Agent queue/claim/poll lab benchmark (starts and stops test deps)
agent-bench:
	@./scripts/agent-perf.sh

.PHONY: agent-replica-bench
# start the scale stack with fake runtime and N agent-worker replicas
agent-replica-bench:
	@REPLICAS=$${REPLICAS:-4} ./scripts/agent-replica-bench.sh

.PHONY: agent-load
# run the end-to-end Agent load generator against an already running stack
agent-load:
	@go run ./cmd/agent-load $(ARGS)

.PHONY: agent-replica-matrix
# run the 2/4/8/16 x 64/128 replica matrix (fake runtime; local lab numbers)
agent-replica-matrix:
	@./scripts/agent-replica-matrix.sh

.PHONY: db-budget
# check PostgreSQL pool budget across app replicas and print PgBouncer sizing
db-budget:
	@./scripts/db-budget.sh $(ARGS)

.PHONY: test-deps-up test-deps-down
# start test dependencies (postgres, redis, kafka, openfga) and wait for health.
# The openfga readiness barrier is one-shot; Docker Compose --wait treats an
# exited one-shot as a failure when it has no dependent service, so wait for
# the long-running dependencies first and run the barrier explicitly.
TEST_DEPS_SERVICES := postgres-test redis-test mongodb-test kafka-test meilisearch-test openfga-test

test-deps-up:
	@docker compose -f docker-compose.test.yml up -d --wait --wait-timeout $(TEST_DEPS_WAIT_TIMEOUT) $(TEST_DEPS_SERVICES)
	@docker compose -f docker-compose.test.yml run --rm --no-deps openfga-ready-test

# stop test dependencies
test-deps-down:
	@docker compose -f docker-compose.test.yml down -v

.PHONY: test-release-gate
# release gate: claim fencing, stale-run recovery, outbox outage, shutdown release, search/citations
test-release-gate: test-deps-up
	@$(TEST_OPENFGA_TOKEN) go test -v ./test/integration/... -run 'TestAgentRun_|TestAgentQueue_|TestOutbox_KafkaOutageNoLoss|TestReleaseRunOnShutdown|TestMessageSearch|TestAgentSearchTool' -count=1 -timeout 600s; \
	status=$$?; $(MAKE) test-deps-down; exit $$status

.PHONY: test-auth
# run auth integration tests
test-auth:
	@$(TEST_OPENFGA_TOKEN) go test -v ./test/integration/... -run 'TestAuth|TestAuthz|TestSecurity' -count=1 -timeout 180s

.PHONY: test-gateway
# run gateway basic integration tests (no concurrent, no kafka)
test-gateway:
	@$(TEST_OPENFGA_TOKEN) go test -v ./test/integration/... -run 'TestGateway_' -skip 'TestGateway_(Concurrent|Kafka|MixedTraffic|Broadcast_Concurrent|Connection_Reliability|RedisSession)' -count=1 -timeout 180s

.PHONY: test-gateway-concurrent
# run gateway concurrent / stress / reliability tests
test-gateway-concurrent:
	@$(TEST_OPENFGA_TOKEN) go test -v ./test/integration/... -run 'TestGateway_(Concurrent|MixedTraffic|Broadcast_Concurrent|Connection_Reliability|RedisSession)' -count=1 -timeout 180s

.PHONY: test-kafka
# run kafka integration tests (requires test-deps-up)
test-kafka:
	@$(TEST_OPENFGA_TOKEN) go test -v ./test/integration/... -run 'TestGateway_Kafka' -count=1 -timeout 180s

.PHONY: test-arch
# run package-boundary architecture tests
test-arch:
	@go test ./test/architecture/... -count=1

.PHONY: test-bots
# run external bot API / webhook delivery integration tests
test-bots:
	@$(TEST_OPENFGA_TOKEN) go test -v ./test/integration/... -run 'TestBotAPI_|TestBotDelivery_' -count=1 -timeout 120s

.PHONY: test-sdk-import
# prove an external module can import github.com/fyerfyer/nonoka-im/pkg/sdk
test-sdk-import:
	@./scripts/sdk-import-smoke.sh

.PHONY: msgworker-recover
# bounded msgworker stall recovery; dry-run by default (ARGS="--execute" to run)
msgworker-recover:
	@./scripts/msgworker-recover.sh $(ARGS)

.PHONY: alert-rules-test
# parse and assert deploy/observability/alerts.yml (python3 + PyYAML)
alert-rules-test:
	@./scripts/alert-rules-test.sh

.PHONY: test-sdk
# run SDK unit + end-to-end tests
test-sdk:
	@go test ./pkg/sdk/... -count=1
	@$(TEST_OPENFGA_TOKEN) go test -v ./test/integration/... -run 'TestSDK' -count=1 -timeout 240s

.PHONY: test-race
# run concurrency-sensitive packages with the race detector
test-race:
	@go test -p 1 -race \
		./internal/httpapi/... ./internal/server/... ./internal/realtime/... \
		./internal/gateway/... ./internal/kafka/... \
		./internal/im/app/... ./internal/im/consumer/... ./internal/im/storage/mongo/... \
		./internal/im/seq/... ./internal/im/group/... \
		./internal/data/... ./internal/service/... ./internal/bot/... ./internal/agent/... \
		./pkg/sdk/... -count=1 -timeout 600s

.PHONY: test-unit
# run unit tests (still uses real test infrastructure where a test requires it)
test-unit:
	@echo "\n========================================"
	@echo "=== Running Unit Tests               ==="
	@echo "========================================"
	@go test -p 1 ./internal/... ./pkg/... -count=1 -timeout 300s

.PHONY: test-reliability
# run the Phase 0 reliability scenarios (claim races, approvals, deletion, bot push)
test-reliability:
	@$(TEST_OPENFGA_TOKEN) go test -v ./test/integration/... -run 'TestAgentRun_|TestAgentApproval_|TestMsgWorker_BotRecipients|TestAgentDelete' -count=1 -timeout 240s

.PHONY: test
# run all integration tests once against the real test stack, then clean up
test: test-deps-up
	@$(MAKE) test-arch || { $(MAKE) test-deps-down; exit 1; }
	@$(MAKE) test-unit || { $(MAKE) test-deps-down; exit 1; }
	@$(MAKE) test-race || { $(MAKE) test-deps-down; exit 1; }
	@echo "\n========================================"
	@echo "=== Running Full Integration Suite    ==="
	@echo "========================================"
	@$(TEST_OPENFGA_TOKEN) go test -p 1 ./test/integration/... ./test/loadtest/... -count=1 -timeout $(INTEGRATION_TIMEOUT); \
	status=$$?; $(MAKE) test-deps-down; exit $$status

.PHONY: loadtest
# build the WebSocket load generator (bin/loadtest)
loadtest:
	@mkdir -p bin && go build -o bin/loadtest ./test/loadtest

.PHONY: perf-baseline
# run the standard P2P/group matrix against a running stack (see test/loadtest/README.md)
perf-baseline: loadtest
	@./scripts/loadtest-baseline.sh

.PHONY: build tools
# build production binaries into bin/
build:
	@mkdir -p bin/
	@go build -ldflags "-X main.Version=$(VERSION)" -o ./bin/ \
		./cmd/nonoka-im ./cmd/msgworker ./cmd/agent-worker ./cmd/bot-worker ./cmd/nonoka-migrate

# build developer/benchmark tools into bin/
tools:
	@mkdir -p bin/
	@go build -o ./bin/ \
		./test/loadtest ./cmd/agent-load ./cmd/agent-bench ./cmd/mongo-bench

.PHONY: compose-config
# validate every compose wrapper and standalone topology without starting containers
compose-config:
	@set -e; \
	for f in docker-compose.yml docker-compose.scale.yml docker-compose.cluster.yml docker-compose.test.yml; do \
		echo "==> $$f"; docker compose -f $$f config --quiet; \
	done; \
	for f in deploy/compose/demo.yml deploy/compose/scale.yml deploy/compose/cluster.yml deploy/compose/test.yml \
		deploy/compose/kafka-ha.yml deploy/compose/redis-sentinel.yml deploy/compose/mongo-sharded.yml; do \
		echo "==> $$f"; docker compose -f $$f config --quiet; \
	done; \
	echo "==> docker-compose.scale.yml (pgbouncer profile)"; \
	docker compose -f docker-compose.scale.yml --profile pgbouncer config --quiet

K8S_CHART ?= deploy/helm/nonoka-im
HELM ?= helm

.PHONY: k8s-lint k8s-chart-test
# lint/render every Helm profile plus component/HA/NetworkPolicy edge cases
k8s-lint: k8s-chart-test

# chart assertion tests (requires helm; no cluster or Docker needed)
k8s-chart-test:
	@K8S_CHART=$(K8S_CHART) HELM=$(HELM) ./scripts/k8s-chart-test.sh

.PHONY: k8s-up
# create the multi-node kind HA lab (Calico/metrics-server/Traefik + app)
k8s-up:
	@./scripts/k8s-up.sh $(ARGS)

.PHONY: k8s-down
# delete the HA lab (ARGS="--keep-cluster" or "--keep-namespace")
k8s-down:
	@./scripts/k8s-down.sh $(ARGS)

.PHONY: k8s-kind-up
# build/load the image and install the Helm chart on a single-node kind lab
k8s-kind-up:
	@MODE=single ./scripts/k8s-up.sh $(ARGS)

.PHONY: k8s-kind-down
# uninstall the single-node kind lab (kept as an alias for older docs)
k8s-kind-down:
	@./scripts/k8s-down.sh $(ARGS)

.PHONY: k8s-fault-gateway
# kill one gateway pod under SDK load and gate reconnects/ACK/Mongo persistence
k8s-fault-gateway:
	@./scripts/k8s-fault.sh gateway $(ARGS)

.PHONY: k8s-fault-msgworker
# kill one msgworker pod under load and gate Kafka lag, Mongo persistence and DLQ
k8s-fault-msgworker:
	@./scripts/k8s-fault.sh msgworker $(ARGS)

.PHONY: k8s-fault-agent
# agent D1 graceful + D2 SIGKILL under agent load; gate drains/retries/replies
k8s-fault-agent:
	@./scripts/k8s-fault.sh agent $(ARGS)

.PHONY: k8s-drill-pdb
# Eviction API drill: first gateway eviction allowed, second denied by PDB
k8s-drill-pdb:
	@./scripts/k8s-ha-drill.sh pdb

.PHONY: k8s-drill-drain
# drain a worker node under SDK load and gate PDB/evictions/ACK/Mongo/Kafka
k8s-drill-drain:
	@./scripts/k8s-ha-drill.sh drain

.PHONY: k8s-drill-rollout
# rolling restart gateway/msgworker/agent under load; unavailableReplicas must stay 0
k8s-drill-rollout:
	@./scripts/k8s-ha-drill.sh rollout

.PHONY: k8s-drill-hpa
# drive gateway/msgworker HPA scale-up and require one-at-a-time scale-down
k8s-drill-hpa:
	@./scripts/k8s-ha-drill.sh hpa

.PHONY: k8s-drill-ingress
# roll Traefik under load through the Ingress and require reconnects + ACK
k8s-drill-ingress:
	@./scripts/k8s-ha-drill.sh ingress

.PHONY: k8s-drill-netpol
# verify allowed/denied NetworkPolicy paths with netshoot clients
k8s-drill-netpol:
	@./scripts/k8s-ha-drill.sh netpol

.PHONY: k8s-drill-topology
# assert max pod skew <= 1 across app nodes
k8s-drill-topology:
	@./scripts/k8s-ha-drill.sh topology

.PHONY: k8s-ha-drill
# run every HA drill (pdb/drain/rollout/hpa/ingress/netpol/topology/agent)
k8s-ha-drill:
	@./scripts/k8s-ha-drill.sh all $(ARGS)

.PHONY: k8s-bench
# run the K8s benchmark scenarios (implemented by scripts/k8s-bench.sh)
k8s-bench:
	@./scripts/k8s-bench.sh $(ARGS)

.PHONY: k8s-bench-test
# cluster-free self-test for scripts/k8s-bench.sh
k8s-bench-test:
	@./scripts/k8s-bench-test.sh

.PHONY: k8s-bench-sweep
# msgworker CPU/concurrency sweep; dry-run by default (ARGS="DRY_RUN=0" to run)
k8s-bench-sweep:
	@./scripts/k8s-bench-sweep.sh $(ARGS)

.PHONY: k8s-plan k8s-plan-test
# validate a node/replica/PDB/topology plan and print the Helm command
k8s-plan:
	@./scripts/k8s-plan.sh $(ARGS)

# cluster-free self-test for scripts/k8s-plan.sh
k8s-plan-test:
	@./scripts/k8s-plan-test.sh


.PHONY: demo
# start the full demo stack (postgres / redis / mongo / kafka / openfga /
# nonoka-im / msgworker / agent-worker / bot-worker / web); the agent worker stays idle
# unless a model API key (DEEPSEEK_API_KEY) is available
demo:
	docker compose -f docker-compose.yml up -d --build

.PHONY: demo-scale
# start the scale demo: two gateways behind nginx, N scalable msgworkers,
# optional agent-worker replicas, web frontend. Override MSG_WORKERS or
# AGENT_WORKER_REPLICAS to scale without editing compose.
demo-scale:
	docker compose -f docker-compose.scale.yml up -d --build \
		--scale msgworker=$${MSG_WORKERS:-3} \
		--scale agent-worker=$${AGENT_WORKER_REPLICAS:-1}

.PHONY: demo-perf
# start the lean perf stack measured by scripts/perf-gates.sh: two gateways,
# N msgworkers and nginx plus only their infrastructure. Explicit services keep
# web/agent-worker/bot-worker/meilisearch/jaeger out of the project.
# Uses configs/config.perf.yaml; every resource limit stays env-overridable.
demo-perf:
	KAFKA_CPUS="$${KAFKA_CPUS:-4}" \
	GATEWAY_CPUS="$${GATEWAY_CPUS:-2}" \
	MSGWORKER_CPUS="$${MSGWORKER_CPUS:-2}" \
	MONGO_CPUS="$${MONGO_CPUS:-1.5}" \
	POSTGRES_CPUS="$${POSTGRES_CPUS:-1.5}" \
	REDIS_CPUS="$${REDIS_CPUS:-0.5}" \
	NGINX_CPUS="$${NGINX_CPUS:-1}" \
	IM_CONFIG="$${IM_CONFIG:-/data/conf/config.perf.yaml}" \
	docker compose -f docker-compose.scale.yml up -d --build \
		--scale msgworker=$${MSG_WORKERS:-3} \
		migrate gateway-1 gateway-2 msgworker nginx

.PHONY: demo-perf-down
# stop the scale project (the perf stack shares its services and volumes)
demo-perf-down:
	-docker compose -f docker-compose.scale.yml down -v --remove-orphans

.PHONY: demo-cluster
# start the self-contained cluster benchmark (Redis Cluster + 3 msgworkers);
# it publishes 18000/8001/8002, so run `make demo-down` first if demo-scale is up
demo-cluster:
	docker compose -f docker-compose.cluster.yml up -d --build

.PHONY: demo-down
# stop and remove demo containers and volumes (demo, scale and cluster projects)
demo-down:
	-docker compose -f docker-compose.cluster.yml down -v --remove-orphans
	-docker compose -f docker-compose.scale.yml down -v --remove-orphans
	docker compose -f docker-compose.yml down -v --remove-orphans

.PHONY: migrate
# apply versioned PostgreSQL migrations explicitly (embedded goose SQL)
migrate:
	@go run ./cmd/nonoka-migrate -dsn "$${POSTGRES_DSN:-host=127.0.0.1 user=postgres password=root dbname=nonoka_im port=5432 sslmode=disable}"

.PHONY: generate
# generate
generate:
	go generate ./...
	go mod tidy

.PHONY: check-wire
# verify cmd/nonoka-im/wire_gen.go is up to date without touching other files
check-wire:
	@go generate ./cmd/nonoka-im
	@git diff --exit-code -- cmd/nonoka-im/wire_gen.go

.PHONY: check-mod
# fail when go.mod/go.sum would change after go mod tidy (Go 1.23+)
check-mod:
	@go mod tidy -diff

.PHONY: vulncheck
# optional vulnerability scan; not part of the default CI gate (network + time)
vulncheck:
	@go run golang.org/x/vuln/cmd/govulncheck@latest ./...

.PHONY: docs-format
# format all tracked Markdown with the repo Prettier config (requires web/app deps)
docs-format:
	@test -x web/app/node_modules/.bin/prettier || { echo "run pnpm install in web/app first"; exit 1; }
	@web/app/node_modules/.bin/prettier --config .prettierrc --write $$(git ls-files '*.md')

.PHONY: docs-check
# check Markdown formatting and relative links
docs-check:
	@test -x web/app/node_modules/.bin/prettier || { echo "run pnpm install in web/app first"; exit 1; }
	@web/app/node_modules/.bin/prettier --config .prettierrc --check $$(git ls-files '*.md')
	@python3 scripts/check-doc-links.py

.PHONY: all
# generate all
all:
	make api
	make config
	make generate

# show help
help:
	@echo ''
	@echo 'Usage:'
	@echo ' make [target]'
	@echo ''
	@echo 'Targets:'
	@awk '/^[a-zA-Z\-\_0-9]+:/ { \
	helpMessage = match(lastLine, /^# (.*)/); \
		if (helpMessage) { \
			helpCommand = substr($$1, 0, index($$1, ":")); \
			helpMessage = substr(lastLine, RSTART + 2, RLENGTH); \
			printf "\033[36m%-22s\033[0m %s\n", helpCommand,helpMessage; \
		} \
	} \
	{ lastLine = $$0 }' $(MAKEFILE_LIST)

.DEFAULT_GOAL := help
