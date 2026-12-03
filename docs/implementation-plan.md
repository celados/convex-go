---
type: Plan
title: convex-go Phased Implementation Plan
description: >
  Six-phase implementation roadmap for convex-go built around a pure Session reducer
  and thin effect runner, plus adjudicated design choices (v0.2) incorporating all
  findings from Claude Opus 5.5 review.
status: draft
version: 0.2
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T14:50:00Z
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
├── errors.go               # ErrClientClosed, ErrSubscriptionClosed, ErrInvalidConfig, ErrAuthFailed, FunctionResult, typed errors
├── options.go              # Functional options & config validation
├── mailbox.go              # Generic latest-value coalescing mailbox[T]
├── subscription.go         # Subscription, WatchAllSubscription, ConnectionStateWatch, QueryResults
├── client.go               # Public Client API, thin effect-executing loop, pumps, shutdown
├── client_synctest_test.go # Layer 3 deterministic concurrency & fault tests (testing/synctest)
├── client_stress_test.go   # Layer 4 real-WS chaos hammer, >1MiB transition, backpressure & leak tests
├── live_test.go            # Layer 5 //go:build live smoke tests
├── docs/
│   ├── protocol-spec.md
│   ├── concurrency-spec.md
│   ├── testing-spec.md
│   ├── implementation-plan.md
│   └── spec.review.md      # Review sidecar (v0.1 -> v0.2 re-check)
└── internal/
    ├── backoff/            # Exponential backoff with injected-rand full jitter
    ├── protocol/           # Timestamp, UdfPath, QueryToken, Wire Value JSON, ClientMessage/ServerMessage + fuzzers
    ├── sync/               # Pure Session reducer + Core state machine (authFence, replayBarrier, authEpoch) + property tests
    ├── transport/          # Transport & Conn interfaces + github.com/coder/websocket implementation (SetReadLimit + connCtx)
    └── testutil/           # MockTransport (IgnoreCtxBlockedWrite) and protocol-validating FakeConvexServer
```

## 2. Implementation Phases

### Phase 1: Value System, UDF Path, Timestamp & Wire Protocol (`internal/protocol` + root `value.go`)
- Implement `Value` AST (with UTF-8 validation on `String`), strict `Args` conversion (`reflect.Kind` rejection of `int64`/`uint64`/`uint`/structs, `uint8`/`uint16`/`uint32` support), `DecodeValue`, outbound field validation, wire JSON codec (`SetEscapeHTML(false)`, `$integer`, `$bytes`, `$float`, `$set`/`$map` rejection, non-canonicalized `NaN`), and `Float64bits` `Value.Equal`.
- Implement `Timestamp`, 8-byte LE base64 encoding/decoding, stricter POSIX `UdfPath` parser & canonicalizer, and deterministic `QueryToken`.
- Implement `ClientMessage` and `ServerMessage` wire codecs (3-state `errorData`, `"acting_as"` Admin field, `Transition.serverTs` `int64` vs base64 LE timestamps) + redacted `String()`/`LogValue()` on `ClientMessage`.
- Deliver Layer 1 golden tests and 3 native Go fuzzers (`FuzzDecodeValue`, `FuzzDecodeServerMessage`, `FuzzParseUdfPath`).
- Gate: `go test -race ./internal/protocol .` + smoke fuzz runs (`-fuzztime=5s`).

### Phase 2: Pure `Session` Reducer & Sync State Machine (`internal/sync`)
- Implement `Core` (`LocalSyncState` with decoupled `SubscriberID` vs wire `QueryID`, identity-scoped `latestResults`, `RemoteQuerySet`, `RequestManager` with `sessionId` rotation guard) AND `Session` reducer (`Step(event) []Effect`) owning `connPhase`, single FIFO outbound queue, `authFence`, `authEpoch`, `replayBarrier`, `OnDisconnect` / `Replay`, `backoff` reset policy, and `consecutiveAuthErrors`.
- Zero I/O, zero goroutines, zero `time.Now()`, zero uninjected RNG inside `internal/sync`.
- Deliver Layer 2 unit tests + `TestSessionReducerProperties` randomized model checker.
- Gate: `go test -race ./internal/sync`.

### Phase 3: Auth, Identity, Errors & Backoff (`auth.go`, `errors.go`, `internal/backoff`)
- Implement opaque `AuthToken`, validated `UserIdentity`, `FunctionResult`, `*AuthChangedError`, `*ConvexError`, `*FunctionError`, and credential redaction (`String`, `GoString`, `slog.LogValuer`).
- Implement `internal/backoff` with overflow-safe exponentiation and injected RNG jitter.
- Deliver auth golden tests, redaction tests, and backoff tests.

### Phase 4: Transport Abstraction & WebSocket Adapter (`internal/transport` + `internal/testutil`)
- Add `github.com/coder/websocket` using `go get github.com/coder/websocket`.
- Implement `Dialer`/`Conn` and `coder/websocket` transport (`SetReadLimit(cfg.MaxMessageBytes)`, `Convex-Client` header, deprecation logging, `connCtx`-only `ReadMessage`/`WriteMessage`, `CloseNow()`).
- Implement `internal/testutil.MockTransport` (including `IgnoreCtxBlockedWrite` mode for `CloseNow` testing) and protocol-validating `FakeConvexServer`.

### Phase 5: Thin Effect `Client`, Coalescing Mailboxes & Public API (`mailbox.go`, `subscription.go`, `options.go`, `client.go`)
- Implement `mailbox[T]` (`Publish`/`Next`/`Close`).
- Implement `Client` with single FIFO `events` channel, guarded sends (`<-c.loopDone`), excluded-from-WG `authFetcher` callbacks, unbuffered `writeCh`, `atomic.Bool` `attempted` scan on `evWriteExited`, and deadlock-free `Close()`.
- Implement `Subscription.Next(ctx) (FunctionResult, error)`, `ConnectionEvent`, `WatchAll`, and full public API.
- Deliver full Layer 3 `testing/synctest` suite covering all 10 deterministic scenarios.
- Gate: `go test -race -count=1 ./...`.

### Phase 6: Real-WS Integration, Chaos Stress Suite, Benchmarks & Polish
- Deliver Layer 4 protocol-validating `FakeConvexServer` integration tests, deterministic-seed `TestChaosConcurrentHammer`, `TestSlowConsumerBackpressure`, `TestLargeTransitionOver1MiB`, `TestConcurrentCloseIdempotency`, goroutine leak checks, and benchmarks.
- Deliver Layer 5 `//go:build live` smoke test.
- Finalize `README.md` status and examples.
- Run full verification gates (`go test -race -count=1 ./...`, `go test -race -tags=stress ./...`, `go vet ./...`, `golangci-lint run`).

## 3. Adjudicated Design Choices (v0.2 Baseline)

- **Choice A — `acting_as` Wire Field (Verified)**: Outbound Admin impersonation emits `"acting_as"`; inbound/test decoders accept alias `"impersonating"`. (Side note: sibling Elixir `convex-elixir` needs a separate fix for emitting `"actingAs"`.)
- **Choice B — Strict `int64` Rejection in `Args`**: Rejects bare `int64`, `uint64`, `uint`, and named `int64`/`uint64` types (`time.Duration`) via `reflect.Kind` plus structs in `Args`; supports `uint8`/`uint16`/`uint32` and `int` within `±(2^53-1)`; requires explicit `convex.Int64(n)` for `$integer`.
- **Choice C — Unbuffered `writeCh` + Happens-Before `attempted`**: `writePump` sets `frame.attempted.Store(true)` pre-write; frames handed across unbuffered `writeCh` are non-cancelable; `loop` reads `attempted` strictly after `evWriteExited`.
- **Choice D — `authEpoch` + Never-Anonymous Replay of User Requests**: `AuthFetcher` failures never reuse stale tokens AND increment `authEpoch` so incomplete user requests fail with `*AuthChangedError` instead of silently executing anonymously.
- **Choice E — Queue-Only Cancellation**: Only unhanded requests inside `sync.Session`'s queue can be canceled before dispatch; `requestId` gaps are safe for server dedup; `uint32` exhaustion rotates `sessionId`.
- **Choice F — `MQS{0->1}` + Identity-Scoped Cache + `replayBarrier`**: Reconnect unconditionally emits `ModifyQuerySet{0->1}` and sets `replayBarrier`; `latestResults` tracks `(authEpoch, identityVersion)` and clears on `authEpoch` change so stale identities never leak.
- **Choice G — Separated `Subscription.Next` Result & `ConnectionEvent` Epoch**: `Subscription.Next(ctx) (FunctionResult, error)` separates transport closure errors from UDF errors; `WatchConnectionState` emits `ConnectionEvent{State, Epoch, AuthState}` so coalescing never hides brief reconnects.
