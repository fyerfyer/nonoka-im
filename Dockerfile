# syntax=docker/dockerfile:1.7
FROM golang:1.25-alpine AS builder

# Module proxy is a build arg so regions without access to proxy.golang.org
# can override it (default suits the maintainer's network).
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY}

WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
# Build all four commands in one layer so they share the Go build cache and
# linker work. Keep symbols (no -s -w): /debug/pprof profiles stay useful.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/nonoka-im ./cmd/nonoka-im && \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/msgworker ./cmd/msgworker && \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/agent-worker ./cmd/agent-worker && \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/bot-worker ./cmd/bot-worker && \
    CGO_ENABLED=0 go build -ldflags "-X main.Version=docker" -o /src/bin/nonoka-migrate ./cmd/nonoka-migrate

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata

COPY --from=builder /src/bin/nonoka-im /src/bin/msgworker /src/bin/agent-worker /src/bin/bot-worker /src/bin/nonoka-migrate /app/

WORKDIR /app

EXPOSE 8000
EXPOSE 9002
VOLUME /data/conf

CMD ["/app/nonoka-im", "-conf", "/data/conf"]
