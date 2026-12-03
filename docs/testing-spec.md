---
type: Spec
title: Testing, Fuzzing & Concurrency Stress Verification Specification
description: >
  Five-layer verification strategy covering cross-implementation golden wire vectors,
  Go native fuzzing, stateful state-machine property tests, Go testing/synctest deterministic
  concurrency fault injection, and real-WebSocket -race chaos stress testing.
status: draft
version: 0.1
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T14:30:00Z
---

# Testing, Fuzzing & Concurrency Stress Verification Specification

Correctness of `convex-go` depends on two orthogonal guarantees: (1) byte-exact wire compatibility with Convex's sync protocol, and (2) deadlock-free, race-free concurrency under reconnects, slow consumers, and cancellation storms. Verification is structured into five layers.

## 1. Layer 1 — Protocol Golden Vectors & Native Go Fuzzing (`internal/protocol`)

### 1.1 Cross-Implementation Golden JSON Vectors
Verify exact round-trip and decode/encode parity against `convex-rs@0.11.1` and `convex-backend`:
- **Convex `Value` Matrix**:
  - `Null`, `Boolean` (`true`/`false`), `String` (empty, unicode, escaped), `Bytes` (empty, binary all-byte `0x00..0xFF`).
  - `Int64` boundaries: `0`, `1`, `-1`, `math.MaxInt64`, `math.MinInt64`, verifying 8-byte little-endian base64 `$integer`.
  - `Float64` regular vs special: `+0.0` as JSON `0`, `-0.0` as `$float` (`AAAAAAAAAIA=`), `NaN`, `+Inf`, `-Inf`, subnormals, `math.MaxFloat64`, `math.SmallestNonzeroFloat64`.
  - Invalid `$float` rejection: finite normal/subnormal/`+0.0` encoded inside `{"$float": ...}`, wrong decoded byte lengths (`!= 8`), non-string `$float`/`$integer`/`$bytes`.
  - Rejection of legacy `{"$set": ...}` and `{"$map": ...}`.
  - Acceptance of unknown single-key objects (e.g., `{"$unknown": 1}`) as normal `Object`.
  - Rejection of invalid outbound object field names (`$foo`, control chars, non-ASCII, length `> 1024`).
  - Trailing JSON tokens rejection, malformed JSON numbers, arbitrary-precision unrepresentable floats.
  - `Value.Equal` IEEE `total_cmp` semantics: `-0.0 != +0.0`, `NaN == NaN` (same bit pattern), `Int64(1) != Float64(1)`.
- **Timestamp Matrix**:
  - `0`, `1`, `math.MaxInt64`, rejection of `> math.MaxInt64`, rejection of base64 lengths `!= 8`.
  - Explicit distinction test proving `Transition.serverTs` decodes from JSON integer `int64` while `StateVersion.ts` and `MutationResponse.ts` decode from 8-byte LE base64.
- **`ClientMessage` Golden Vectors**:
  - `Connect` (with and without `maxObservedTimestamp`).
  - `ModifyQuerySet` (`Add` with 1-element `args` array + optional `journal`/`componentPath`; `Remove`).
  - `Mutation` and `Action`.
  - `Authenticate` for `User`, `None`, `Admin` (without `acting_as`), and `Admin` with `acting_as` verifying exact `"acting_as"` key, flattened `CustomClaims`, preserved empty strings, omitted nil fields, `issuer|subject` normalization, and reserved-key collision rejection.
- **`ServerMessage` Golden Vectors**:
  - `Transition` (`QueryUpdated`, `QueryFailed` with absent vs `null` vs typed `errorData`, `QueryRemoved`, `serverTs`, `clientClockSkew`).
  - `TransitionChunk`.
  - `MutationResponse` (success + ts, error message only, error with `errorData: null`, error with structured `errorData`).
  - `ActionResponse` (success, error message, error with `errorData`).
  - `AuthError` (with and without `baseVersion` and `authUpdateAttempted`), `FatalError`, `Ping`.
- **`UdfPath` & `QueryToken` Matrix**:
  - Canonicalization (`"messages:list"` -> `"messages.js:list"`, `"messages"` -> `"messages.js:default"`, `"dir/sub.js:fn"` -> `"dir/sub.js:fn"`, `".js:fn"` -> `".js.js:fn"` or exact Rust behavior parity).
  - Invalid paths (leading `/`, `..`, `.`, `//`, `.ts` extension, `""`, `"_"`, `>64` byte segment, invalid chars).
  - `QueryToken` determinism across map insertion orders and distinction between `Int64(1)` vs `Float64(1.0)`.

### 1.2 Native Go Fuzz Targets
Run in CI/local verification (`go test -fuzz=... -fuzztime=...`):
- `FuzzDecodeValue(f *testing.F)`: arbitrary JSON bytes; asserts no panics, and if decode succeeds, re-encode + re-decode produces `Value.Equal`.
- `FuzzDecodeServerMessage(f *testing.F)`: arbitrary JSON bytes; asserts no panics on malformed fields, missing keys, wrong types.
- `FuzzParseUdfPath(f *testing.F)`: arbitrary UTF-8/byte strings; asserts no panics and canonical output always parses cleanly as valid.

## 2. Layer 2 — Pure State Machine Unit & Property Tests (`internal/sync`)

### 2.1 Unit Tests
- Subscription deduplication (`Subscribe` same `(path, args)` twice returns distinct `SubscriberID`s with shared `QueryID`, emits only one `ModifyQuerySet{Add}`; first `Unsubscribe` emits nothing; last `Unsubscribe` removes `QueryID` from `latestResults` & `remoteQuerySet` and emits `ModifyQuerySet{Remove}`).
- `Transition` `StartVersionMismatch` returns reconnect error without mutating `remoteVersion`.
- `Transition` filtering ignores `QueryUpdated` for already-unsubscribed `QueryID`s while still advancing `remoteVersion`.
- `Value.Equal` prevents spurious changed-query events when server repeats identical `NaN` or object payloads.
- `MutationResponse` arriving **before** `Transition` waits until `Transition.endVersion.TS >= mutation.TS`; `MutationResponse` arriving **after** a `Transition` already past `mutation.TS` completes immediately!
- Failed `MutationResponse` and all `ActionResponse` complete immediately regardless of `remoteVersion.TS`.
- Duplicate `MutationResponse` / `ActionResponse` ignored; `RequestType` mismatch triggers reconnect.
- `RebuildForReconnect` matrix:
  - Resets `remoteVersion` to `{0,0,0}`, `identityVersion`, `querySetVersion`, preserves `latestResults` until first post-reconnect `Transition`.
  - Emits `Authenticate` only when auth != `NoToken`.
  - Fails pre-`authChangedAt` incomplete requests with `"Authentication changed before the request completed"`.
  - Fails `sent=true` Actions with `"Connection lost while action was in flight"`, replays `sent=false` Actions and ALL ongoing Mutations in ascending `requestID` order strictly after `Authenticate` and `ModifyQuerySet`.
  - `User@0 -> None@1 -> Admin@2 -> AdminActingAs@3` connected sequence matches upstream `convex-rs` / `convex-elixir`.

### 2.2 Stateful Randomized Property Test (`TestCoreStateMachineProperties`)
Run deterministic seeded random traces (e.g., 200 seeds × 250 steps) against a reference model:
- Randomly interleave `Subscribe`, `Unsubscribe`, `PrepareMutation`, `PrepareAction`, `MarkRequestSent`, `SetAuth`, valid/stale `Transition`, `MutationResponse`, `ActionResponse`, `AuthError`, and `RebuildForReconnect`.
- Assert invariants at EVERY step:
  - `QuerySetVersion` and `IdentityVersion` strictly consecutive (`base -> base+1`) per session, reset cleanly on reconnect.
  - `maxObservedTimestamp` is monotonically non-decreasing across the entire client lifetime.
  - No subscriber ever sees a `QueryID` result after unsubscribing all subscribers for that query.
  - A `sent=true` `Action` is NEVER re-emitted on `RebuildForReconnect`.
  - Completed `Mutation`s are never notified before `remoteVersion.TS >= commitTS`, and always notified once `remoteVersion.TS >= commitTS`.
  - Outbox ordering invariant on every reconnect: `[Authenticate?] -> [ModifyQuerySet] -> [Requests sorted by ascending RequestID]`.

## 3. Layer 3 — Deterministic Concurrency & Fault Injection via `testing/synctest`

Using Go's stdlib `testing/synctest` (`synctest.Test(t, func(t *testing.T) { ... })`) with an in-memory `MockTransport` inside `synctest` bubbles (instant virtual time, zero sleep flakiness):

1. **Inactivity Timeout & Ping Reset**:
   - Advance virtual time past `29s` with `Ping` frames resetting timer -> connection stays `StateConnected`.
   - Withhold all server frames for `31s` -> `loop` fires `InactiveServer` reconnect after `inactivityTimeout`.
2. **Backoff Schedule & Reset**:
   - Fail `Dial` 5 times consecutively -> verify virtual elapsed times match jittered exponential bounds `[0, min(100ms*2^k, 15s)]`, and reset to `0` failures once a valid server frame arrives.
3. **Auth Callback Waiting on Reconnect Deadlock Regression** (ported from `convex-rs`):
   - Install `AuthFetcher` that blocks on `reconnected` signal when `forceRefresh == true`, receives `AuthError` + trailing `Ping`s, reconnects, unblocks `reconnected`, and delivers `Authenticate`. Must never deadlock.
4. **Stale Connection Isolation** (ported from `convex-rs`):
   - Server sends `AuthError` immediately followed by a stale `Transition` on `connID = 1`. Assert client reconnects cleanly (`connID = 2`) and ignores stale `Transition` without triggering a double-reconnect.
5. **Blocked TCP `Write` Blackhole**:
   - `MockTransport.WriteMessage` blocks until `connCtx.Done()`. Assert caller `Mutation`, `Subscribe`, `inactivityTimeout`, and `Client.Close()` never hang; `CloseNow()` unblocks `writePump` and `Client.Close()` returns promptly.
6. **Exact `attempted` / `sent` Handoff Race for Actions**:
   - Subcase A: Action sits in `loop` `outbox` (not handed to `writePump`) when disconnect occurs -> `attempted == false` -> Action MUST be replayed on new connection.
   - Subcase B: Action was handed to `writePump` and blocked inside `WriteMessage` when disconnect occurs -> `attempted == true` -> Action MUST fail with in-flight error on reconnect and NEVER replay.
   - Subcase C: Caller `ctx` cancels while Action is still in `outbox` -> Action is removed before hitting `writePump`.
7. **Auth Barrier & Runtime Fetcher Swap**:
   - Assert zero business frames reach `MockTransport` before `AuthFetcher` completes on both initial connect and reconnect.
   - Replace connected `User` token with slow `AuthFetcher` -> assert `Authenticate(None)` is emitted BEFORE `fetcher` resolves, and failing the fetcher continues anonymously without using the old `User` token.
   - Stale `(connID, authGen)` fetch result completing after `SetAuth` or reconnect is silently discarded.
8. **Secret Redaction Canary**:
   - Embed sentinel secrets `SECRET_JWT_CANARY_999` and `SECRET_DEPLOY_KEY_888`. Trigger errors, `fmt.Sprintf("%v/%#v")`, `slog` logs (captured into buffer), and reconnect diagnostics. Assert zero appearances of sentinel strings anywhere except explicit `MockTransport` outbound `Authenticate` JSON frames.

## 4. Layer 4 — Real WebSocket Integration & `-race` Chaos Stress Suite

### 4.1 Process-Local `FakeConvexServer` (`internal/testutil`)
Real loopback HTTP + `coder/websocket` server (`httptest.NewServer`) capable of:
- Recording every client session, `connectionCount`, `sessionId`, `Convex-Client` header, executed `Mutation`/`Action` `requestId`s (detecting duplicate Action execution bugs!), and `ModifyQuerySet` versions.
- Injecting programmable faults: abrupt TCP `net.Conn` reset, WS close frames, slow/stalled client reads/writes, `AuthError`, `FatalError`, out-of-order `Transition` vs `MutationResponse`, and multi-query atomic `Transition` batches.

### 4.2 Mandatory `-race` Chaos & Backpressure Stress Tests (`go test -race -count=1 ./...`)
- **`TestChaosConcurrentHammer`**:
  - Baseline goroutine count recorded via `runtime.NumGoroutine()`.
  - Launch `64` concurrent worker goroutines (`-short` / default: `2s` hammer; `-tags=stress`: `15s` hammer) concurrently performing:
    - `Query` (with random short `ctx` timeouts causing frequent mid-flight cancellations)
    - `Mutation` (asserting linearizable visibility: once `Mutation` returns `nil`, every subsequent `WatchAll` snapshot observed from that point has `ts >= commitTS`)
    - `Action` (server asserts NO `requestId` is ever executed twice across reconnects!)
    - `Subscribe` / `Next` / `Close` churn (same and distinct query args)
    - `WatchAll` consumers verifying per-snapshot multi-query consistency (paired queries updated in same `Transition` always match)
    - `SetAuth` / `ClearAuth` / `SetAdminAuth` / `SetAuthFetcher` rotations
  - Simultaneously, a chaos goroutine injects forced TCP drops, `AuthError`s, `Ping` floods, and out-of-order server transitions every `50–150ms`.
  - After hammer completes, stop fault injection, wait for final convergence check (all active subscriptions settle on authoritative server state), call `client.Close()`, and assert:
    - Zero data races (`-race`).
    - Zero deadlocks (bounded test deadline).
    - Zero Action duplicate executions.
    - Zero leaked goroutines (`runtime.NumGoroutine()` returns to baseline within bounded poll window, dumping stacks on failure).
- **`TestSlowConsumerBackpressure`**:
  - Start 10 subscribers: 2 intentionally stall without calling `Next` while server blasts 2,000 rapid `Transition` frames (`counter: 1..2000`), alongside 8 fast subscribers and concurrent `Mutation` calls.
  - Assert: fast subscribers and `Mutation`s suffer no head-of-line blocking, memory stays bounded (no unbounded slice/channel buffering per subscriber), and once slow subscribers resume calling `Next`, they receive the latest value `2000` without panic or lost wakeup.
- **`TestConcurrentCloseIdempotency`**:
  - 32 goroutines simultaneously call `client.Close()`, `Subscribe`, `Mutation`, and `sub.Close()` on the same client. Assert zero panics, zero sends on closed channels, zero leaked goroutines.

### 4.3 Benchmarks (`go test -bench=. -benchmem`)
- `BenchmarkEncodeValue` / `BenchmarkDecodeValue`
- `BenchmarkCoreTransition` (1,000-query active set partial update)
- `BenchmarkConcurrentMutations` (over real loopback WS)

## 5. Layer 5 — Optional Live Deployment Smoke Test (`//go:build live`)

- Gated behind `//go:build live` and environment variables (`CONVEX_TEST_URL`, optional `CONVEX_TEST_DEPLOY_KEY`).
- Skipped cleanly if env vars are unset.
- Exercises live WS handshake, query, mutation, subscription update propagation, and admin `acting_as` with custom claims.
