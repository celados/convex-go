---
type: Spec
title: Testing, Fuzzing & Concurrency Stress Verification Specification
description: >
  Five-layer verification strategy covering cross-implementation golden wire vectors,
  Go native fuzzing, stateful Session reducer property model-checking, Go testing/synctest
  deterministic fault injection (including IgnoreCtxBlockedWrite), and protocol-validating
  real-WebSocket -race chaos stress testing.
status: draft
version: 0.2
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T14:50:00Z
---

# Testing, Fuzzing & Concurrency Stress Verification Specification

Correctness of `convex-go` depends on (1) exact wire compatibility with Convex's sync protocol, and (2) deadlock-free, race-free concurrency under reconnects, auth transitions, slow consumers, and cancellation storms. Verification spans five layers.

## 1. Layer 1 — Protocol Golden Vectors & Native Go Fuzzing (`internal/protocol`)

### 1.1 Cross-Implementation Golden JSON Vectors
Verify exact encode/decode parity against `convex-rs@0.11.1` and `convex-backend`:
- **Convex `Value` Matrix**:
  - `Null`, `Boolean`, `String` (including invalid UTF-8 rejection and `SetEscapeHTML(false)` check for `<`, `>`, `&`), `Bytes` (empty and full `0x00..0xFF`).
  - `Int64` boundaries (`0`, `1`, `-1`, `math.MaxInt64`, `math.MinInt64`), 8-byte little-endian base64 `$integer`.
  - `Float64`: `+0.0` as JSON `0`, `-0.0` as `$float` (`AAAAAAAAAIA=`), `NaN` bit patterns preserved without canonicalization, `+Inf`, `-Inf`, subnormals, `math.MaxFloat64`. Note: golden comparisons for finite floats compare semantics + round-trip (`strconv.FormatFloat(..., 'g', -1, 64)`), whereas integer/string/structural JSON compares exact bytes.
  - `$float` decoding: accept `-0.0`, `+0.0`, `NaN`, `+Inf`, `-Inf`; reject finite normal/subnormal values, wrong byte lengths (`!= 8`), and non-string `$float`/`$integer`/`$bytes`.
  - Rejection of `{"$set": ...}` and `{"$map": ...}`; acceptance of unknown single-key objects (e.g., `{"$unknown": 1}`) as normal `Object`; RFC 8259 last-wins on duplicate object keys.
  - Rejection of invalid outbound field names (`$foo`, control chars, non-ASCII, `> 1024` bytes) and `Args` rejection of bare `int64`, `uint64`, `uint`, named `int64` types (`type UserID int64`, `time.Duration`), structs, and `int` outside `±(2^53-1)` alongside acceptance of `uint8`/`uint16`/`uint32`.
  - `Value.Equal` via `math.Float64bits(a) == math.Float64bits(b)`: `-0.0 != +0.0`, matching `NaN == NaN`, distinct `Int64(1)` vs `Float64(1)`.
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

Because `internal/sync.Session` owns BOTH `Core` state AND `connPhase`, `authFence`, `replayBarrier`, `authEpoch`, `backoff` decisions, and the single outbound queue, Layer 2 tests the entire protocol/session state machine deterministically:

### 2.1 Unit Tests
- Subscription deduplication, refcount cleanup, decoupled `SubscriberID` (`uint64`) vs compactly reassigned wire `QueryID` (`uint32`) across reconnects.
- Cross-identity cache protection (H3): switching `SetAuth(B)` or falling back to anonymous clears `latestResults`; `Subscribe`/`Query` never serves stale User A cache to User B.
- `StartVersionMismatch` reconnect trigger; `Transition` ignores unsubscribed `QueryID`s; `Value.Equal` suppresses duplicate NaN/value diffs.
- `replayBarrier` (H4): identity-only `Transition{0,0 -> 0,1, ts>=T}` before `QuerySet` reaches `1` MUST NOT unblock waiting Mutations or emit `WatchAll` snapshots; unblocks immediately once `{qs:1, id:1}` arrives.
- `MutationResponse` before AND after `Transition`, duplicate responses, `RequestType` mismatch, `uint32` `requestId` session rotation boundary.
- `authFence` (C1): `BeginAuthResolution(true)` -> User A frames before fence flush first -> `Authenticate(None)` -> User B frames held at fence -> `ResolveAuth(tokenB)` inserts `Authenticate(tokenB)` before User B frames with contiguous `identityVersion`.
- `OnDisconnect` / `Replay` split (H7): `OnDisconnect` immediately fails sent `Action`s and prior-epoch requests without waiting for dial; `Replay` fails requests whose epoch changed during failed `AuthFetcher` (returning `*AuthChangedError` wrapping `ErrAuthChangedBeforeSend`), keeping completed Mutations from earlier epochs silently awaiting `replayBarrier` without re-sending them under the wrong identity!
- `consecutiveAuthErrors >= 3` static auth failure (`ErrAuthFailed`) without `backoff.Reset()`.

### 2.2 Stateful Randomized Property Model-Checker (`TestSessionReducerProperties`)
Run 300 seeded traces × 300 steps over `Session.Step(ev)` against an independent oracle:
- Randomly interleave `Subscribe`, `Unsubscribe`, `PrepareMutation`, `PrepareAction`, `MarkRequestSent`, `SetAuth`, `SetAuthFetcher`, `DialConnected`, `DialFailed`, `DialTimeout`, `AuthFetched(ok/err/timeout)`, `Transition` (including identity-only & stale-version), `MutationResponse`, `ActionResponse`, `AuthError`, `InactivityTimeout`, `DrainComplete`, `BackoffFired`, and cancel-before-handoff.
- Assert invariants after EVERY step:
  - Per connection: first business frame never precedes `Connect` or resolved `Authenticate`; `ModifyQuerySet.baseVersion` and `Authenticate.baseVersion` are strictly contiguous (`0, 1, 2, ...`).
  - Every `Mutation`/`Action` observed on the wire carries the exact `authEpoch` under which it was created; no `sent=true` `Action` ever replays.
  - `maxObservedTimestamp` is monotonically non-decreasing.
  - No subscriber ever reads a result generated under a different `authEpoch`.
  - No Mutation notifies completion while `replayBarrierActive` or `remoteVersion.TS < commitTS`.

## 3. Layer 3 — Deterministic Concurrency & Fault Injection via `testing/synctest`

### 3.1 `testing/synctest` Bubble Rules (H8)
All Layer 3 tests MUST adhere strictly to Go's `testing/synctest` bubble constraints:
- Use `MockTransport` backed ONLY by channels created inside the `synctest.Test` bubble (NEVER real TCP sockets, `net.Pipe`, or `coder/websocket`).
- Never rely on `sync.Mutex` contention as a durable blocking point inside `synctest` (channel sends/receives, `select`, `time.Timer`, `sync.WaitGroup` are durably blocking).
- Never create channels or contexts outside `synctest.Test` and pass them into the bubble.
- Inject deterministic RNG (`func() float64`) for backoff jitter.
- Rely on `synctest.Test` automatic exit deadlock/durable-block verification (plus `internalWG` completion) to catch any leaked internal goroutines.

### 3.2 Deterministic Scenarios
1. **Inactivity Timeout & `Ping` Reset**: 29s with `Ping` stays `StateConnected`; 31s silence triggers `InactiveServer` reconnect.
2. **Backoff Discipline & Static `AuthError` Storm (H6)**: verify 5 consecutive dial/auth failures follow exponential schedule; verify `AuthError`, `FatalError`, and `Ping` do NOT reset backoff; verify `>= 3` static `AuthError`s fail pending requests with `ErrAuthFailed` while continuing capped backoff; verify valid `Transition` resets backoff.
3. **Dial Timeout & Auth Fetch Timeout (M3)**: hung dial trips `dialTimeout`; hung `AuthFetcher` trips `authFetchTimeout` and falls back to anonymous (`AuthStateFailed`, `authEpoch++`).
4. **Auth Callback Waiting on Reconnect Deadlock Regression**: `AuthFetcher` blocks on `reconnected` signal on `forceRefresh=true`, survives `AuthError` + trailing `Ping`s, reconnects without deadlock.
5. **Stale Connection Isolation**: `AuthError` followed by trailing stale `Transition` on `connID=1` is discarded during `PhaseDrainingOldConn` without causing double reconnect.
6. **Blocked Write & `IgnoreCtxBlockedWrite` (H8)**:
   - Mock `WriteMessage` completely ignores `connCtx.Done()` and unblocks ONLY when `CloseNow()` is called!
   - Assert `inactivityTimeout`, `Client.Close()`, and `PhaseDrainingOldConn` complete promptly via `CloseNow()`.
7. **`writeCh` Handoff & `attempted` Boundary**:
   - Action in reducer queue (before `writeCh`) canceled by `ctx.Done()` -> removed, never sent.
   - Action accepted over unbuffered `writeCh` when disconnect occurs -> `attempted == true` -> fails immediately at `OnDisconnect` without waiting for next dial, never replayed.
8. **Auth Fence & Runtime Fetcher Swap**:
   - Queue `[MutationA1]` before slow write, call `SetAuthFetcher(fB)`, queue `[MutationB2]` -> assert exact wire sequence `MutationA1 -> Authenticate(None) -> Authenticate(B) -> MutationB2`, with `identityVersion` strictly sequential.
   - Failing `fB` fails `MutationB2`? No: `MutationB2` created during `PhaseResolvingAuth` when `fB` fails must fail with `ErrAuthChangedBeforeSend` (`authEpoch` incremented on fallback!) rather than silently running anonymously! (Verify explicitly in reducer + synctest!)
9. **`Close()` Under Blocking/Self-Closing User `AuthFetcher` (H1)**:
   - `AuthFetcher` calls `client.Close()` directly from inside callback -> `Close()` completes with zero deadlock.
   - `AuthFetcher` ignores `fetchCtx` and blocks on an external channel released after `Close()` returns -> `Close()` returns promptly without waiting on user callback.
10. **Full-Suite Secret Redaction Canary (M5)**:
    - Embed `SECRET_JWT_CANARY_999` and `SECRET_DEPLOY_KEY_888` in tokens, `AuthFetcher` returned errors (`errors.New("http 401: SECRET_JWT_CANARY_999")`), and panic values. Scan ALL captured `slog` output, returned errors, and `%v/%#v` stringifications across the run; assert zero canary occurrences outside explicit `MockTransport` outbound `Authenticate` frames.

## 4. Layer 4 — Real WebSocket Integration & `-race` Chaos Stress Suite

### 4.1 Protocol-Validating `FakeConvexServer` (`internal/testutil`)
Real loopback HTTP + `coder/websocket` server (`httptest.NewServer`) enforcing strict protocol assertions on EVERY received wire frame:
- Asserts `Convex-Client` header present; sends optional deprecation headers; verifies `Connect` is first frame with persistent `sessionId` and monotonically increasing `connectionCount`.
- Validates `ModifyQuerySet` and `Authenticate` `baseVersion` contiguity (`0, 1, 2, ...`).
- Tracks executed `(sessionId, requestId)` pairs: deduplicates `Mutation`s per Convex server semantics, and **fails the test immediately if any `Action` `requestId` is ever received/executed more than once**!
- Records the active wire identity on every executed query/mutation/action so tests assert zero cross-identity leaks.
- Supports programmable fault injection:
  - Abrupt TCP reset (`Hijack` + `Close`)
  - WebSocket close frames
  - `> 1 MiB` `Transition` payloads (validating `SetReadLimit`, H2)
  - Identity-only `Transition` (`{qs:0, id:0 -> qs:0, id:1}`) ahead of `MQS` `Transition` (validating `replayBarrier`, H4)
  - Out-of-order `Transition` vs `MutationResponse`
  - `AuthError` and `FatalError` frames.

### 4.2 Mandatory `-race` Chaos & Backpressure Stress Tests (`go test -race -count=1 ./...`)
- **`TestChaosConcurrentHammer`**:
  - Uses deterministic `seed` (logged at test start; overridable via env var; exports recent wire frame trace on failure for exact reproduction).
  - Baseline goroutine count recorded via `runtime.NumGoroutine()`.
  - 64 concurrent worker goroutines (`2s` default, `15s` under `-tags=stress`) executing mixed `Query` (with short canceling `ctx`s), `Mutation` (verifying linearizable state visibility after return), `Action` (verifying at-most-once execution and identity match), `Subscribe`/`Next`/`Close`, `WatchAll` (verifying multi-query atomic consistency), and `SetAuth`/`ClearAuth`/`SetAdminAuth`/`SetAuthFetcher`.
  - Chaos goroutine injects TCP drops, `AuthError`s, `Ping`s, and out-of-order frames every `50–150ms`.
  - Stops fault injection, verifies final convergence across active subscribers, calls `client.Close()`, and asserts zero data races (`-race`), zero deadlocks, zero protocol errors on `FakeConvexServer`, and zero leaked goroutines.
- **`TestSlowConsumerBackpressure`**:
  - 2 stalled subscribers + 8 fast subscribers + concurrent mutations while server pushes 2,000 rapid `Transition` frames (`1..2000`).
  - Asserts zero head-of-line blocking for fast readers/mutations, bounded memory, and coalesced delivery of `2000` upon resume.
- **`TestLargeTransitionOver1MiB`**:
  - Delivers `> 1.5 MiB` `Transition` over real `coder/websocket` verifying zero `read limited` disconnect loops.
- **`TestConcurrentCloseIdempotency`**:
  - 32 goroutines simultaneously hammering `Close()`, `Subscribe()`, `Mutation()`, and `sub.Close()`. Zero panics, zero leaks.

### 4.3 Benchmarks (`go test -bench=. -benchmem`)
- `BenchmarkEncodeValue` / `BenchmarkDecodeValue`
- `BenchmarkSessionTransition` (1,000-query active set)
- `BenchmarkConcurrentMutations` (over loopback WS)

## 5. Layer 5 — Optional Live Deployment Smoke Test (`//go:build live`)

- Gated behind `//go:build live` and `CONVEX_TEST_URL` (plus optional `CONVEX_TEST_DEPLOY_KEY`).
- Exercises live WS handshake, query, mutation, subscription reactivity, and admin `acting_as` impersonation with custom claims.
