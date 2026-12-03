---
type: Plan
title: convex-go Phased Implementation Plan
description: >
  Six-phase implementation roadmap for convex-go from wire codec and pure state machine
  through concurrency runtime and chaos stress verification, plus explicit design decisions
  and upstream divergences for correctness review.
status: draft
version: 0.1
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T14:30:00Z
---

# convex-go Phased Implementation Plan

## 1. Target Package Layout

```text
projects/libs/convex-go/
├── AGENTS.md
├── README.md
├── .golangci.yml
├── go.mod
├── doc.go
├── value.go                # Public lossless Value AST, Args conversion, DecodeValue, Value.Equal
├── auth.go                 # Opaque AuthToken, UserIdentity, CustomClaims, credential redaction
├── errors.go               # ErrClientClosed, ErrSubscriptionClosed, ErrInvalidConfig, FunctionError, ConvexError
├── options.go              # Functional options & config validation
├── mailbox.go              # Generic latest-value coalescing mailbox[T]
├── subscription.go         # Subscription, WatchAllSubscription, ConnectionStateWatch, QueryResults
├── client.go               # Public Client API, single-owner loop, pumps, shutdown
├── client_synctest_test.go # Layer 3 deterministic concurrency & fault tests (testing/synctest)
├── client_stress_test.go   # Layer 4 real-WS chaos hammer, backpressure & goroutine leak tests
├── live_test.go            # Layer 5 //go:build live smoke tests
├── docs/
│   ├── protocol-spec.md
│   ├── concurrency-spec.md
│   ├── testing-spec.md
│   ├── implementation-plan.md
│   └── spec.review.md      # Astra review sidecar
└── internal/
    ├── backoff/            # Exponential backoff with full jitter
    ├── protocol/           # Timestamp, UdfPath, QueryToken, Wire Value JSON, ClientMessage/ServerMessage + fuzzers
    ├── sync/               # Pure Core, LocalSyncState, RemoteQuerySet, RequestManager + property tests
    ├── transport/          # Transport & Conn interfaces + github.com/coder/websocket implementation
    └── testutil/           # MockTransport (for synctest) and FakeConvexServer (real loopback WS)
```

## 2. Implementation Phases

### Phase 1: Value System, UDF Path, Timestamp & Wire Protocol (`internal/protocol` + root `value.go`)
- Implement `Value` AST, strict `Args` conversion, `DecodeValue`, outbound field-name validation, wire JSON encoder/decoder (`$integer`, `$bytes`, `$float`, `$set`/`$map` rejection), and IEEE `total_cmp` `Value.Equal`.
- Implement `Timestamp` (`0..math.MaxInt64`), 8-byte LE base64 encoding/decoding, `UdfPath` parser & POSIX canonicalizer, and deterministic `QueryToken` builder.
- Implement `ClientMessage` and `ServerMessage` wire codecs (preserving 3-state `errorData`, `acting_as` Admin wire field, and `Transition.serverTs` `int64` vs `StateVersion.ts` base64).
- Deliver Layer 1 golden JSON tests and 3 native Go fuzzers (`FuzzDecodeValue`, `FuzzDecodeServerMessage`, `FuzzParseUdfPath`).
- Gate: `go test -race ./internal/protocol .` + smoke run of all 3 fuzz targets (`-fuzztime=5s` each).

### Phase 2: Pure Sync State Machine (`internal/sync`)
- Implement `Core`, `LocalSyncState`, `RemoteQuerySet`, and `RequestManager` strictly adhering to `docs/protocol-spec.md` with zero I/O, zero goroutines, and zero wall-clock usage.
- Deliver Layer 2 exhaustive unit tests + `TestCoreStateMachineProperties` stateful randomized property test.
- Gate: `go test -race ./internal/sync`.

### Phase 3: Auth, Identity, Errors & Backoff (`auth.go`, `errors.go`, `internal/backoff`)
- Implement opaque `AuthToken`, validated `UserIdentity` with reserved-key check and `CustomClaims` flattening, redacting `String()`/`GoString()`/`LogValue()`.
- Implement `internal/backoff` with shift-overflow guard and full jitter.
- Deliver auth golden tests, secret redaction unit checks, and backoff unit tests.

### Phase 4: Transport Abstraction & WebSocket Adapter (`internal/transport` + `internal/testutil`)
- Fetch `github.com/coder/websocket` using `go get github.com/coder/websocket`.
- Implement `transport.Dialer` / `transport.Conn` interfaces and the `coder/websocket` implementation (`Convex-Client` header, deprecation warning extraction, `Connect` handshake, `CloseNow()`).
- Implement `internal/testutil.MockTransport` (deterministic fault/block injection for `synctest`) and `internal/testutil.FakeConvexServer` (real loopback WS server).

### Phase 5: Concurrent `Client`, Coalescing Mailboxes & Public API (`mailbox.go`, `subscription.go`, `options.go`, `client.go`)
- Implement `mailbox[T]` with lost-wakeup-free `Publish`/`Next`/`Close`.
- Implement `Client` single-owner `loop`, `connPhase` closed state machine, non-blocking `outbox` handoff to `writePump`, `atomic.Bool` `attempted` tracking, `(connID, authGen)` isolation, authorization barrier, and `Close()` WaitGroup drain.
- Deliver full Layer 3 `testing/synctest` suite covering all 8 deterministic concurrency & fault scenarios.
- Gate: `go test -race -count=1 ./...`.

### Phase 6: Real-WS Integration, Chaos Stress Suite, Benchmarks & Polish
- Deliver Layer 4 real-WS integration tests, `TestChaosConcurrentHammer`, `TestSlowConsumerBackpressure`, `TestConcurrentCloseIdempotency`, goroutine leak checks, and benchmarks.
- Deliver Layer 5 `//go:build live` smoke test.
- Update `README.md` with accurate implemented status and API examples.
- Run full verification gates (`go test -race -count=1 ./...`, `go test -race -tags=stress ./...`, `go vet ./...`, `golangci-lint run`).

## 3. Review Focus & Intentional Design Choices (for Astra Audit)

Please scrutinize the following critical choices and edge cases across `docs/protocol-spec.md`, `docs/concurrency-spec.md`, and `docs/testing-spec.md`:

- **Choice A — `acting_as` Wire Field**: Outbound Admin impersonation emits `"acting_as"` (not `"actingAs"` or `"impersonating"`), matching `convex-backend`'s `AuthenticationTokenJson` struct. Verify whether any server path or `convex-rs` version differs.
- **Choice B — Strict `int64` Rejection in `Args`**: Passing a bare Go `int64` inside `convex.Args` returns an error rather than guessing between `Float64` (`v.number()`) and `Int64` (`v.int64()`), while `int`/`int32` convert to `Float64` only within IEEE-754 exact integer bounds (`|v| <= 2^53-1`) and `convex.Int64(n)` explicitly encodes `$integer`. Audit ergonomics vs safety and edge cases on 32-bit vs 64-bit platforms.
- **Choice C — `writePump` Non-Blocking Handoff & `attempted` Semantics**: `writePump` sets `frame.attempted.Store(true)` before `conn.WriteMessage`; `loop` enters `PhaseDrainingOldConn` waiting non-blockingly for `readActive == false && writeActive == false` after `cancelConn()` + `conn.CloseNow()`, then scans `pendingFrames` to call `core.MarkRequestSent` before `RebuildForReconnect`. Audit for any race window between `writeCh` selection, `attempted`, `CloseNow()`, and `RebuildForReconnect` (or duplicate reconnect triggers).
- **Choice D — `AuthFetcher` Failure Policy & Immediate Revocation**: Unlike `convex-rs` (which falls back to `self.token.clone()` on reconnect fetch failure), `convex-go` never reuses a potentially expired/revoked credential and instead continues anonymously (`NoToken`) for that connection while retaining the fetcher; also runtime `SetAuthFetcher` revokes an active credential with `Authenticate(None)` before async fetching. Audit for subtle interactions with `authChangedAt`, `identityVersion`, and in-flight requests.
- **Choice E — Caller-Canceled Unattempted Requests**: If a caller cancels `ctx` on `Mutation` or `Action` BEFORE the frame leaves `outbox` to `writePump`, `loop` drops it before dispatch. Audit consistency with `RequestManager` and `nextRequestID` gaps.
- **Choice F — Empty `ModifyQuerySet` on Reconnect vs Preserving `latestResults`**: On reconnect `RebuildForReconnect` unconditionally emits `ModifyQuerySet{0->1, modifications}` (even if `modifications` is empty) and preserves `latestResults` until the first post-reconnect `Transition` arrives (matching `convex-rs`, differing from `convex-elixir`). Audit whether either behavior has edge-case bugs when all queries unsubscribe during disconnect or when `Transition` is delayed.
- **Choice G — `mailbox[T]` `Close()` vs Unread `hasValue` & `WatchAll` Lagging**: Currently `Next` checks `closed` before `hasValue` (immediate close error on `Close()`), and `mailbox` coalesces to latest-only. Audit whether `Query` vs `Subscribe` vs `WatchAll` has any subtle race or surprise under coalescing + reconnect.
