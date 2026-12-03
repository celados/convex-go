# convex-go

Pure Go client library for [Convex](https://convex.dev) using the native WebSocket sync protocol — zero CGO, context-first concurrency, real-time reactive subscriptions, consistent multi-query snapshots, and automatic reconnection with exponential backoff.

> **Status**: Specification & Architecture Design phase (Phase A). See [docs/implementation-plan.md](docs/implementation-plan.md) for the implementation roadmap.

## Package Layout

- `convex` (root package) — Public `Client`, functional `Option`s, `Value` AST & codecs, `AuthToken` / `UserIdentity`, `Subscription`, `WatchAllSubscription`, `ConnectionStateWatch`, typed errors
- `internal/protocol` — Wire JSON encoding/decoding for `ClientMessage`, `ServerMessage`, `Timestamp`, `UdfPath` validation/canonicalization, and `QueryToken`
- `internal/sync` — Pure synchronous state machine (`Core`, `LocalSyncState`, `RemoteQuerySet`, `RequestManager`) with zero I/O or goroutines
- `internal/transport` — `Transport` / `Conn` abstraction and `github.com/coder/websocket` implementation
- `internal/backoff` — Exponential backoff with full jitter
- `internal/testutil` — In-memory `MockTransport` and process-local `FakeConvexServer` for deterministic and real-WS stress testing

## Target Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/celados/convex-go"
)

func main() {
	ctx := context.Background()
	client, err := convex.NewClient(ctx, "https://your-app.convex.cloud")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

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
		val, err := sub.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(val)
	}
}
```

## Development & Verification

```sh
# Unit, property, synctest, and integration tests with race detector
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
