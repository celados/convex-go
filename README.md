# convex-go

Pure Go client library for [Convex](https://convex.dev) using the native WebSocket sync protocol — zero CGO, context-first concurrency, real-time reactive subscriptions, consistent multi-query snapshots, and automatic reconnection with exponential backoff.

> **Status**: Implementation complete across Phases 1–6 (wire codecs, pure `Session` reducer, `coder/websocket` transport, `Client`, L1–L5 test suites, and benchmarks), verified under `-race` chaos stress testing and approved via Claude Opus 5.5 cross-model review. See [docs/implementation-plan.md](docs/implementation-plan.md) for the roadmap.

## Package Layout

- `convex` (root package) — Public `Client`, functional `Option`s, `Value` AST & codecs, `AuthToken` / `UserIdentity`, `Subscription`, `WatchAllSubscription`, `ConnectionStateWatch`, `FunctionResult`, typed errors
- `internal/protocol` — Wire JSON encoding/decoding for `ClientMessage`, `ServerMessage`, `Timestamp`, `UdfPath` validation/canonicalization, and `QueryToken`
- `internal/sync` — Pure synchronous `Session` reducer + `Core` state machine (`LocalSyncState`, `RemoteQuerySet`, `RequestManager`, `authFence`, `replayBarrier`) with zero I/O or goroutines
- `internal/transport` — `Dialer` / `Conn` abstraction and `github.com/coder/websocket` implementation (`SetReadLimit` + `connCtx` lifecycle)
- `internal/backoff` — Exponential backoff with injected-rand full jitter
- `internal/testutil` — In-memory `MockTransport` (for `testing/synctest`) and protocol-validating `FakeConvexServer` (for real-WS stress testing)

## Target Quick Start

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/celados/convex-go"
)

func main() {
	client, err := convex.NewClient("https://your-app.convex.cloud")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	ctx := context.Background()
	if _, err := client.Mutation(ctx, "messages:send", convex.Args{
		"body":   "hello from go",
		"author": "gopher",
	}); err != nil {
		log.Fatal(err)
	}

	sub, err := client.Subscribe(ctx, "messages:list", convex.Args{"channel": "general"})
	if err != nil {
		log.Fatal(err)
	}
	defer sub.Close()

	for {
		res, err := sub.Next(ctx)
		if err != nil {
			if errors.Is(err, convex.ErrSubscriptionClosed) {
				return
			}
			log.Fatal(err)
		}
		val, fnErr := res.Unwrap()
		if fnErr != nil {
			log.Printf("query error (subscription stays active): %v", fnErr)
			continue
		}
		fmt.Println(val)
	}
}
```

## Development & Verification

```sh
# Unit, reducer property, synctest, and integration tests with race detector
go test -race -count=1 ./...

# Extended multi-second chaos stress suite
go test -race -tags=stress -count=1 ./...

# Native Go fuzzers
go test -fuzz=FuzzDecodeValue -fuzztime=30s ./internal/protocol
go test -fuzz=FuzzDecodeServerMessage -fuzztime=30s ./internal/protocol
go test -fuzz=FuzzParseUdfPath -fuzztime=30s ./internal/protocol

# Static analysis & lint
go vet ./...
golangci-lint run
```

## Documentation

- [Protocol Specification](docs/protocol-spec.md)
- [Concurrency & Architecture Specification](docs/concurrency-spec.md)
- [Testing & Verification Specification](docs/testing-spec.md)
- [Implementation Plan](docs/implementation-plan.md)
- [Spec & Plan Review](docs/spec.review.md)
