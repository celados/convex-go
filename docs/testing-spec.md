---
type: Spec
title: Testing, Fuzzing & Concurrency Stress Verification Specification
description: >
  Five-layer verification strategy covering cross-implementation golden wire vectors,
  Go native fuzzing, stateful Session reducer property model-checking (including N2/N3/N5
  invariants), Go testing/synctest deterministic fault injection, and protocol-validating
  real-WebSocket -race chaos stress testing.
status: accepted
version: 0.3
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T15:00:00Z
---

# Testing, Fuzzing & Concurrency Stress Verification Specification

Correctness of `convex-go` depends on (1) exact wire compatibility with Convex's sync protocol, and (2) deadlock-free, race-free concurrency under reconnects, auth transitions, slow consumers, and cancellation storms. Verification spans five layers.

## 1. Layer 1 — Protocol Golden Vectors & Native Go Fuzzing (`internal/protocol`)

### 1.1 Cross-Implementation Golden JSON Vectors
Verify exact encode/decode parity against `convex-rs@0.11.1` and `convex-backend`:
- **Convex `Value` Matrix**:
  - `Null`, `Boolean`, `String` (invalid UTF-8 rejection and `SetEscapeHTML(false)` check for `<`, `>`, `&`), `Bytes` (empty and `0x00..0xFF`).
  - `Int64` boundaries (`0`, `1`, `-1`, `math.MaxInt64`, `math.MinInt64`), 8-byte little-endian base64 `$integer`.
  - `Float64`: `+0.0` as JSON `0`, `-0.0` as `$float` (`AAAAAAAAAIA=`), `NaN` bit patterns preserved without canonicalization, `+Inf`, `-Inf`, subnormals, `math.MaxFloat64`. Finite floats compare semantically (`strconv.FormatFloat(..., 'g', -1, 64)`), whereas integer/string/structural JSON compares exact bytes.
  - `$float` decoding: accept `-0.0`, `+0.0`, `NaN`, `+Inf`, `-Inf`; reject finite normal/subnormal values, wrong byte lengths (`!= 8`), and non-string values.
  - Rejection of `{"$set": ...}` and `{"$map": ...}`; acceptance of unknown single-key objects as normal `Object`; RFC 8259 last-wins on duplicate keys.
  - Rejection of invalid outbound field names (`$foo`, control chars, non-ASCII, `> 1024` bytes) and `Args` rejection of bare `int64`, `uint64`, `uint`, named `int64`/`uint64` types (`type UserID int64`, `time.Duration`), structs, and `int` outside `±(2^53-1)`, alongside acceptance of `uint8`/`uint16`/`uint32`.
  - `Value.Equal` via `math.Float64bits(a) == math.Float64bits(b)`: `-0.0 != +0.0`, identical `NaN == NaN`, distinct `Int64(1)` vs `Float64(1)`.
- **Timestamp Matrix**:
  - `0`, `1`, `math.MaxInt64`, rejection of `> math.MaxInt64` and base64 length `!= 8`.
  - Verify `Transition.serverTs` decodes from JSON integer `int64` while `StateVersion.ts` and `MutationResponse.ts` decode from 8-byte LE base64.
- **`ClientMessage` & `ServerMessage` Golden Vectors**:
  - `Connect`, `ModifyQuerySet`, `Mutation`, `Action`, `Authenticate` (`User`, `None`, `Admin` with `acting_as`, flattened `CustomClaims`, preserved empty strings, omitted nil fields, `issuer|subject` normalization, reserved-key collision rejection).
  - `Transition` (`QueryUpdated`, `QueryFailed` with 3-state `errorData`, `QueryRemoved`, `serverTs`, `clientClockSkew`), `TransitionChunk`, `MutationResponse`, `ActionResponse`, `AuthError`, `FatalError`, `Ping`.
- **`UdfPath` & `QueryToken` Matrix**:
  - Canonicalization and stricter-than-Rust POSIX rejection (`//`, trailing `/`, `.`, `..`, `\`, `.ts`, `""`, `"_"`, `>64` byte segment, invalid chars).
  - Deterministic `QueryToken` across map key orders and distinction between `Int64(1)` and `Float64(1.0)`.

### 1.2 Native Go Fuzz Targets
- `FuzzDecodeValue(f *testing.F)`: asserts zero panics and decode-encode-decode `Value.Equal` round-trip.
- `FuzzDecodeServerMessage(f *testing.F)`: asserts zero panics across malformed inputs.
- `FuzzParseUdfPath(f *testing.F)`: asserts zero panics and valid canonical round-trip.

## 2. Layer 2 — Pure `Session` Reducer & `Core` Property Model-Checking (`internal/sync`)

### 2.1 Unit Tests
- Subscription deduplication, refcount cleanup, decoupled `SubscriberID` (`uint64`) vs compact `createdSeq`-ordered wire `QueryID` (`uint32`) across reconnects.
- Orthogonal `authResolution` inside `PhaseConnected` (N1): runtime `SetAuthFetcher` keeps `PhaseConnected` (`StateConnected`), processes `Transition`/`MutationResponse`/`ActionResponse` for pre-fence requests, flushes frames ahead of `authFence`, and holds post-fence frames until `ResolveAuth`.
- `AuthRetrying` fallback (N4): dynamic `AuthFetcher` failure keeps `authFence` raised so public queries run while new Mutations/Actions stay fenced rather than executing anonymously; retries up to budget before failing fenced requests with `ErrAuthFailed`.
- Generalized `syncBarrier` (H3, H4, N3): identity-only `Transition` ahead of `QuerySet` AND old-identity `Transition` in flight after runtime `SetAuth(B)` both suppress `latestResults` writes, `Query`/`WatchAll` emissions, and Mutation completions until `remoteVersion` reaches `{syncBarrier.querySet, syncBarrier.identity}`.
- Sticky `everAttempted` & two-point `failStaleEpoch` (N2):
  - Pre-fence requests ahead of `authFence` complete normally on `SetAuth`; post-fence `!everAttempted` requests are physically removed from outbox & `RequestManager` with `ErrAuthChangedBeforeSend`.
  - Requests handed off on a previous connection (`everAttempted == true`) fail with `ErrAuthChanged` (NEVER `ErrAuthChangedBeforeSend`) after reconnect + auth change.
- `connID` at spawn + stale `evConnected` `EffCloseStaleConn` (N5).
- `PhaseConnected`-only outbox generation + `Replay` unconditional clear (N6).
- `nextRequestID` threshold rotation guard draining all `everAttempted` requests (including `Completed` `Mutation`s awaiting `Transition`) before atomically rotating `sessionId` and resetting `nextRequestID = 0` (N7).
- `backoffResetWindow` stability timer (N8) and `consecutiveAuthErrors >= 3` (`ErrAuthFailed`).

### 2.2 Stateful Randomized Property Model-Checker (`TestSessionReducerProperties`)
Run 300 seeded traces × 300 steps over `Session.Step(ev)` against an independent oracle, asserting after EVERY step:
- Per connection: first business frame never precedes `Connect` or resolved `Authenticate`; `ModifyQuerySet.baseVersion` and `Authenticate.baseVersion` are strictly contiguous (`0, 1, 2, ...`).
- Every `Mutation`/`Action` sent on the wire executes under the exact `authEpoch` of its creation; no `everAttempted` `Action` ever replays.
- **N2 Wire Invariant 1**: Any `requestId` that ever returned `ErrAuthChangedBeforeSend` NEVER appears in any subsequent outbound frame.
- **N2 Wire Invariant 2**: Any `requestId` that ever had `everAttempted == true` NEVER receives `ErrAuthChangedBeforeSend`.
- **N3 Invariant**: While `syncBarrierActive` or when `remoteVersion.Identity < syncBarrier.identity`, no subscriber, `WatchAll`, or `Query` ever observes an older-identity value, and no post-change Mutation completes.
- `maxObservedTimestamp` is monotonically non-decreasing; zero duplicate `Mutation` notifications.

## 3. Layer 3 — Deterministic Concurrency & Fault Injection via `testing/synctest`

### 3.1 `testing/synctest` Bubble Rules (H8)
- Use `MockTransport` backed ONLY by channels created inside `synctest.Test` (never real TCP sockets, `net.Pipe`, or `coder/websocket`).
- Never rely on `sync.Mutex` contention as a durable blocking point inside `synctest`.
- Never pass channels or contexts created outside `synctest.Test` into the bubble.
- Inject deterministic RNG (`func() float64`) for backoff jitter.
- Rely on `synctest.Test` durable-block/exit checks plus `internalWG` completion to assert zero leaked internal goroutines.

### 3.2 Deterministic Scenarios
1. **Inactivity Timeout & `Ping` Reset**: 29s with `Ping` stays `StateConnected`; 31s silence triggers `InactiveServer` reconnect.
2. **Backoff Discipline, Stability Window & Static `AuthError` Storm (H6, N8)**: verify exponential backoff schedule, verify `AuthError`/`FatalError`/`Ping` never reset backoff, verify reset only occurs after `backoffResetWindow` (`1s`) of healthy `PhaseConnected` operation past `syncBarrier`, and verify `>= 3` static `AuthError`s fail pending requests with `ErrAuthFailed`.
3. **Dial Timeout, Late `evConnected` & Auth Fetch Timeout (M3, N5)**:
   - Hung dial trips `dialTimeout`, cancels `connCtx`, increments `connID`, and enters `PhaseBackoff`.
   - **Late Dial Success After `dialTimeout` (N5)**: stale `Dial` completes after `dialTimeout` fires -> `connCtx` check closes it immediately without spawning a second active connection or triggering `evConnected` on the new dial generation.
   - Hung `AuthFetcher` trips `authFetchTimeout` and enters `AuthRetrying` (`authFence` raised).
4. **Auth Callback Waiting on Reconnect Deadlock Regression**: `AuthFetcher` blocks on `reconnected` signal on `forceRefresh=true`, survives `AuthError` + trailing `Ping`s, reconnects cleanly.
5. **Stale Connection Isolation**: `AuthError` followed by trailing stale `Transition` on draining connection is discarded without double reconnect.
6. **Blocked Write & `IgnoreCtxBlockedWrite` (H8)**: mock `WriteMessage` ignores `connCtx.Done()` and unblocks ONLY when `CloseNow()` is called; verifies `PhaseDraining` and `Client.Close()` unblock promptly.
7. **`writeCh` Handoff & Sticky `everAttempted` Boundary**:
   - Action in reducer queue before `writeCh` canceled by `ctx.Done()` is purged before dispatch.
   - Action accepted over unbuffered `writeCh` when disconnect occurs has `everAttempted == true`, fails immediately at `OnDisconnect` without waiting for next dial, and never replays.
8. **Auth Fence & Runtime Fetcher Swap (N1, N2, N4)**:
   - Queue `[MutationA1]` ahead of slow write, call `SetAuthFetcher(fB)`, queue `[MutationB2]` -> exact wire order `MutationA1 -> Authenticate(None) -> Authenticate(B) -> MutationB2`, keeping `PhaseConnected` (`StateConnected`) without fake disconnect events and delivering `MutationA1`'s response normally.
   - When `fB` fails/times out, `MutationB2` (created under `authEpoch(fB)`) stays behind `authFence` in `AuthRetrying` without ever executing anonymously; after `authRetryBudget` exhausts, `MutationB2` fails cleanly with `ErrAuthFailed`, while a subsequent `fB` recovery restores normal execution.
9. **`Close()` Under Blocking/Self-Closing User `AuthFetcher` (H1)**:
   - `AuthFetcher` invokes `client.Close()` synchronously -> zero deadlock.
   - `AuthFetcher` ignores `fetchCtx` and unblocks only after `Close()` returns -> `Close()` returns immediately without waiting on user goroutine.
10. **Full-Suite Secret Redaction Canary (M5)**:
    - Embed `SECRET_JWT_CANARY_999` and `SECRET_DEPLOY_KEY_888` in tokens, `AuthFetcher` error strings, and panic payloads. Scan ALL captured `slog` output, errors, and debug formatting across the test run; assert zero leaks outside explicit `MockTransport` outbound `Authenticate` frames.

## 4. Layer 4 — Real WebSocket Integration & `-race` Chaos Stress Suite

### 4.1 Protocol-Validating `FakeConvexServer` (`internal/testutil`)
Real loopback HTTP + `coder/websocket` server (`httptest.NewServer`) enforcing strict invariants on EVERY received wire frame:
- Asserts `Convex-Client` header, optional deprecation headers, `Connect` first with persistent `sessionId` and increasing `connectionCount`.
- Validates `ModifyQuerySet` and `Authenticate` `baseVersion` contiguity (`0, 1, 2, ...`).
- Tracks `(sessionId, requestId)`: deduplicates `Mutation`s and **immediately fails if any `Action` executes > 1 time**.
- Records active identity for every executed operation to assert zero cross-identity leaks.
- Faults: TCP `Hijack`+`Close`, WS close frames, `> 1 MiB` `Transition`, identity-only `Transition`, out-of-order `Transition`/`MutationResponse`, `AuthError`, `FatalError`.

### 4.2 Mandatory `-race` Chaos & Backpressure Stress Tests (`go test -race -count=1 ./...`)
- **`TestChaosConcurrentHammer`**: deterministic logged `seed` with frame trace dump on failure; baseline goroutine count; 64 concurrent workers (`2s` default, `15s` under `-tags=stress`) mixing `Query`, `Mutation`, `Action`, `Subscribe`/`Unsubscribe`, `WatchAll`, `SetAuth*` while server injects TCP drops, `AuthError`, `Ping`, and out-of-order transitions every `50–150ms`. Asserts zero `-race`, zero protocol violations, zero Action duplicates, convergence after fault stop, and zero leaked goroutines.
- **`TestSlowConsumerBackpressure`**: 2 stalled subscribers + 8 fast subscribers + concurrent mutations under 2,000 rapid `Transition` frames.
- **`TestLargeTransitionOver1MiB`**: `> 1.5 MiB` `Transition` over real `coder/websocket` verifying `SetReadLimit`.
- **`TestConcurrentCloseIdempotency`**: 32 concurrent goroutines calling `Close()`, `Subscribe()`, `Mutation()`, `sub.Close()`.

### 4.3 Benchmarks (`go test -bench=. -benchmem`)
- `BenchmarkEncodeValue`, `BenchmarkDecodeValue`, `BenchmarkSessionTransition`, `BenchmarkConcurrentMutations`.

## 5. Layer 5 — Optional Live Deployment Smoke Test (`//go:build live`)

- Gated by `//go:build live`, `CONVEX_TEST_URL`, and optional `CONVEX_TEST_DEPLOY_KEY`; exercises live handshake, query, mutation, subscription reactivity, and admin `acting_as` with custom claims.
