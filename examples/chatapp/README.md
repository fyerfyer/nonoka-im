# chatapp example

This example targets the `make demo` stack by default: HTTP on
`http://127.0.0.1:8000` and WebSocket on `ws://127.0.0.1:8000/ws`.

```bash
# from the repository root, after `make demo` is healthy
cd examples/chatapp
go run ./cmd/client
```

The quick SDK probe uses the same defaults:

```bash
go run ./cmd/test_sdk
```

## Scale-stack override

`make demo-scale` puts nginx on `:18000` instead. Point the example at it with
environment variables; `go run ./cmd/test_sdk` also reads
`CHAT_BASE_URL` / `CHAT_GATEWAY_WS`:

```bash
CHAT_HTTP_ADDR=http://127.0.0.1:18000 \
CHAT_BASE_URL=http://127.0.0.1:18000 \
CHAT_GATEWAY_WS=ws://127.0.0.1:18000/ws \
go run ./cmd/client
```

The demo registers `CHAT_USERNAME` / `CHAT_PASSWORD` (defaults
`demo-user` / `pass123456`) and talks to the peer selected by
`CHAT_PEER_ID`, defaulting to `userID+1`. Run two instances with different
usernames to see messages flow between them.
