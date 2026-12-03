---
type: Plan
title: convex-go Phased Implementation Plan
description: >
  Six-phase implementation roadmap for convex-go built around a pure Session reducer
  with orthogonal authResolution, generalized syncBarrier, sticky everAttempted, and
  thin effect runner (v0.3 baseline closing all Claude Opus review findings).
status: accepted
version: 0.3
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T15:00:00Z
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
├── value_test.go           # Root Value & strict Args tests
├── auth.go                 # Opaque AuthToken, UserIdentity, CustomClaims, credential redaction
├── auth_test.go            # Root Auth & redaction tests
├── errors.go               # ErrClientClosed, ErrSubscriptionClosed, ErrInvalidConfig, ErrAuthFailed, ErrAuthChanged*, FunctionResult, typed errors
├── options.go              # Functional options & config validation
├── mailbox.go              # Generic latest-value coalescing mailbox[T]
├── subscription.go         # Subscription (Result + error), WatchAllSubscription, ConnectionStateWatch, QueryResults
├── client.go               # Public Client API, thin effect-executing loop, pumps, shutdown
├── client_synctest_test.go # Layer 3 deterministic concurrency & fault tests (testing/synctest)
├── client_stress_test.go   # Layer 4 real-WS chaos hammer, >1MiB transition, backpressure & leak tests
├── live_test.go            # Layer 5 //go:build live smoke tests
├── docs/
│   ├── protocol-spec.md
│   ├── concurrency-spec.md
│   ├── testing-spec.md
│   ├── implementation-plan.md
│   └── spec.review.md
└── internal/
    ├── backoff/            # Exponential backoff with injected-rand full jitter
    ├── protocol/           # Timestamp, UdfPath, QueryToken, Wire Value JSON, ClientMessage/ServerMessage + fuzzers
    ├── sync/               # Pure Session reducer + Core (authResolution, authFence, syncBarrier, everAttempted) + property tests
    ├── transport/          # Transport & Conn interfaces + github.com/coder/websocket implementation (SetReadLimit + connCtx)
    └── testutil/           # MockTransport (IgnoreCtxBlockedWrite) and protocol-validating FakeConvexServer
```

## 2. Implementation Phases

### Phase 1: Value System, UDF Path, Timestamp & Wire Protocol (`internal/protocol` + root `value.go`, `errors.go`)
- Implement `internal/protocol/value.go` (`protocol.Value` AST with UTF-8 validation, outbound field check, `SetEscapeHTML(false)`, `$integer`, `$bytes`, `$float`, `$set`/`$map` rejection, non-canonicalized `NaN`, `Float64bits` `Equal`).
- Implement `internal/protocol/timestamp.go` (`0..math.MaxInt64`, 8-byte LE base64 + JSON int64).
- Implement `internal/protocol/udf_path.go` (strict POSIX `UdfPath` + deterministic `QueryToken`).
- Implement `internal/protocol/auth.go` (opaque `AuthToken`, `UserIdentity`, 21 reserved camelCase keys check, `CustomClaims` flattening, redacting `String`/`GoString`/`LogValue`).
- Implement `internal/protocol/messages.go` (`Optional[T]`, `ClientMessage`/`ServerMessage`, `"acting_as"` outbound / `"impersonating"` inbound alias, 3-state `errorData`, `Transition.serverTs` `int64` vs base64 `StateVersion.ts`, redacting `String`/`GoString`/`LogValue`).
- Implement root `errors.go` (`Err*`, `FunctionError`, `ConvexError`, `AuthChangedError`, `FunctionResult`) and `value.go` (clean public `convex.Value` wrapper around `protocol.Value`, strict `Args` via `reflect.Kind`, `DecodeValue`).
- Deliver Layer 1 golden tests + `FuzzDecodeValue`, `FuzzDecodeServerMessage`, `FuzzParseUdfPath`.
- Gate: `go test -race ./internal/protocol .` + smoke fuzz runs (`-fuzztime=5s`).

### Phase 2: Pure `Session` Reducer & Sync State Machine (`internal/sync`)
- Implement `Core` (`LocalSyncState` with decoupled `SubscriberID uint64` & `createdSeq`-ordered compact wire `QueryID`, identity-scoped `latestResults`, `RemoteQuerySet`, `RequestManager` with sticky `everAttempted`, `authEpoch`, and `nextRequestID >= MaxUint32-1024` rotation guard).
- Implement `Session` reducer (`Step(ev Event) []Effect`) owning 6-state `connPhase`, orthogonal `authResolution` (`AuthResolved`, `AuthResolving`, `AuthRetrying`), single FIFO `outbox` + `authFence`, generalized `syncBarrier{querySet, identity}`, two-point `failStaleEpoch`, `OnDisconnect` / `Replay` split, `connID` at spawn + `EffCloseStaleConn`, `consecutiveAuthErrors >= 3`, and `backoffResetWindow`.
- Zero I/O, zero goroutines, zero `time.Now()`, zero uninjected RNG inside `internal/sync`.
- Deliver Layer 2 unit tests + `TestSessionReducerProperties` randomized model checker (covering N2/N3 invariants).
- Gate: `go test -race ./internal/sync`.

### Phase 3: Backoff (`internal/backoff`) + Root Auth Wrappers (`auth.go`)
- Implement `internal/backoff` with overflow-safe exponentiation and injected `randFloat64`.
- Implement root `auth.go` (`AuthToken`, `UserIdentity`, `UserIdentityInput`, `UserToken`, `AdminToken`, `NoToken`, `NewUserIdentity`, credential redaction).
- Deliver auth golden tests, redaction tests, and backoff unit tests.

### Phase 4: Transport Abstraction & WebSocket Adapter (`internal/transport` + `internal/testutil`)
- Add `github.com/coder/websocket` using `go get github.com/coder/websocket`.
- Implement `Dialer`/`Conn` and `coder/websocket` transport (`SetReadLimit(cfg.MaxMessageBytes)`, `Convex-Client` header, deprecation logging, `connCtx`-only `ReadMessage`/`WriteMessage`, `CloseNow()`).
- Implement `internal/testutil.MockTransport` (including `IgnoreCtxBlockedWrite` mode) and protocol-validating `FakeConvexServer`.

### Phase 5: Thin Effect `Client`, Coalescing Mailboxes & Public API (`mailbox.go`, `subscription.go`, `options.go`, `client.go`)
- Implement `mailbox[T]` (`Publish`/`Next`/`Close`).
- Implement `Client` with single FIFO `events` channel, guarded sends (`<-c.loopDone`), excluded-from-WG `authFetcher` callbacks, unbuffered `writeCh`, sticky `everAttempted` handoff, and deadlock-free `Close()`.
- Implement `Subscription.Next(ctx) (FunctionResult, error)`, `ConnectionEvent`, `WatchAll`, and full public API.
- Deliver full Layer 3 `testing/synctest` suite (10 deterministic scenarios including late-dial `DialTimeout`).
- Gate: `go test -race -count=1 ./...`.

### Phase 6: Real-WS Integration, Chaos Stress Suite, Benchmarks & Polish
- Deliver Layer 4 `FakeConvexServer` integration tests, deterministic-seed `TestChaosConcurrentHammer`, `TestSlowConsumerBackpressure`, `TestLargeTransitionOver1MiB`, `TestConcurrentCloseIdempotency`, goroutine leak checks, and benchmarks.
- Deliver Layer 5 `//go:build live` smoke test.
- Update `README.md` status and examples.
- Run full verification gates (`go test -race -count=1 ./...`, `go test -race -tags=stress ./...`, `go vet ./...`, `golangci-lint run`).

## 3. Adjudicated Design Baseline (v0.3)

- **Choice A — `acting_as` Wire Field**: Outbound Admin impersonation emits `"acting_as"`; inbound/test decoders accept alias `"impersonating"`.
- **Choice B — Strict `int64` Rejection in `Args`**: Rejects `int64`/`uint64`/`uint`/named variants via `reflect.Kind` plus structs; accepts `uint8`/`uint16`/`uint32` and `int` within `±(2^53-1)`; requires explicit `convex.Int64(n)`.
- **Choice C — Unbuffered `writeCh` + Sticky `everAttempted`**: Handoff over unbuffered `writeCh` sets sticky `everAttempted = true`; handed-off frames are non-cancelable.
- **Choice D — `AuthRetrying` + `authFence` + `authEpoch`**: Dynamic fetcher failure keeps `authFence` raised while replaying public queries so new Mutations/Actions never run anonymously; retries up to budget before failing with `ErrAuthFailed`.
- **Choice E — Queue-Only Cancellation & Session Rotation**: Only unhanded requests in `outbox` are cancelable; `nextRequestID >= MaxUint32-1024` drains in-flight requests and rotates `sessionId`.
- **Choice F — `MQS{0->1}` + `syncBarrier` + Identity-Scoped Cache**: Reconnect emits `MQS{0->1}`; generalized `syncBarrier` prevents old-identity `Transition`s or stale cache hits from leaking across `SetAuth` or reconnects.
- **Choice G — Separated `Subscription.Next` `FunctionResult` & `ConnectionEvent` Epoch**: Separates lifecycle closure errors from transient UDF errors; `WatchConnectionState` emits monotonic `Epoch` + `AuthState`.
