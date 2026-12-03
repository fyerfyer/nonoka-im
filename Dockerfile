# syntax=docker/dockerfile:1.7
FROM golang:1.25-alpine AS builder

# Module proxy is a build arg. The default is the regional mirror used by the
# maintainer/demo environment; CI and other deployments can override it with
# --build-arg GOPROXY=https://proxy.golang.org,direct.
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY}

WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
# Build all five production binaries in one layer so they share the Go build
# cache and linker work. Keep symbols (no -s -w): /debug/pprof profiles stay
# useful.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/nonoka-im ./cmd/nonoka-im && \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/msgworker ./cmd/msgworker && \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/agent-worker ./cmd/agent-worker && \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/bot-worker ./cmd/bot-worker && \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/nonoka-migrate ./cmd/nonoka-migrate

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S app \
    && adduser -S -G app app

COPY --from=builder /src/bin/nonoka-im /src/bin/msgworker /src/bin/agent-worker /src/bin/bot-worker /src/bin/nonoka-migrate /app/

WORKDIR /app
USER app

EXPOSE 8000
EXPOSE 9002
VOLUME /data/conf

# Kratos file.NewSource loads every file in a directory. Default to one file so
# mounting all of configs/ cannot merge config.docker.yaml, config.scale.yaml or
# other overlays into the process. Compose still overrides -conf explicitly.
CMD ["/app/nonoka-im", "-conf", "/data/conf/config.yaml"]
