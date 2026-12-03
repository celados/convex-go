---
type: Spec
title: Convex Sync Protocol & Wire Codec Specification
description: >
  Exact wire format, Convex Value JSON encoding, Timestamp encoding, UDF path
  canonicalization, authentication token/identity serialization, authFence, syncBarrier,
  sticky everAttempted, and pure Session/Core state machine rules for convex-go.
status: accepted
version: 0.3
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T15:00:00Z
resource: https://github.com/get-convex/convex-rs/tree/v0.11.1
---

# Convex Sync Protocol & Wire Codec Specification

This document defines the exact wire protocol, data representations, validation rules, and pure state machine semantics implemented by `convex-go`. Primary reference is `get-convex/convex-rs` (`v0.11.1`, local snapshot at `/Users/dio/workspace/.scratch/convex-rs`) cross-checked against `get-convex/convex-backend`.

## 1. Endpoint & WebSocket Upgrade Handshake

- **URL Conversion (`deploymentToWSURL`)**:
  - Parse `deploymentURL` with `net/url.Parse`.
  - Scheme mapping: `"http"` or `"ws"` becomes `"ws"`; `"https"` or `"wss"` becomes `"wss"`; any other scheme returns `ErrInvalidConfig`.
  - Reject empty host (`ErrInvalidConfig`). Preserve host, port, and raw query string; clear `Fragment` and `RawFragment`; set `Path = "/api/sync"` and `RawPath = ""`.
- **Required HTTP Upgrade Header**:
  - Send header `Convex-Client` on every WebSocket handshake with value `"go-" + version` (default `"go-dev"`, overridable via `WithClientID`). Reject empty `clientID` at `NewClient`.
- **Deprecation Warning Headers**:
  - Inspect HTTP 101 upgrade response headers `x-convex-deprecation-state` and `x-convex-deprecation-message` via `http.Header.Get`.
  - When both headers are non-empty, emit a structured `slog.Warn` log entry carrying state and message.
- **Transport Frame Limit & Context Discipline**:
  - `internal/transport` MUST invoke `conn.SetReadLimit(cfg.MaxMessageBytes)` immediately after the WebSocket handshake completes (default `MaxMessageBytes = 64 << 20`, i.e. 64 MiB; configurable via `WithMaxMessageBytes`, where `-1` disables the cap).
  - `ReadMessage` and `WriteMessage` MUST ONLY receive `connCtx` (never per-frame timeout contexts, because `coder/websocket` closes the underlying connection if a read/write context cancels).
- **Initial `Connect` Frame**:
  - Immediately after the WebSocket handshake succeeds (before any `Authenticate`, `ModifyQuerySet`, `Mutation`, or `Action`), send `ClientMessage::Connect`:
    - `sessionId`: UUIDv4 hyphenated string (`xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx`), generated once via `crypto/rand` at `Client` creation (and rotated only on `uint32` `requestId` exhaustion guard) and reused across reconnects for server-side mutation deduplication.
    - `connectionCount`: `uint32` starting at `0` for the first connection attempt and incremented by `1` on every subsequent dial attempt.
    - `lastCloseReason`: string (`"InitialConnect"` initially; otherwise the preceding transport close, timeout, or protocol error reason — guaranteed credential-free).
    - `maxObservedTimestamp`: omitted when `nil`; otherwise the base64-encoded 8-byte little-endian `uint64` of the highest `Timestamp` observed by `sync.Core`.
    - `clientTs`: fixed integer `0` (deterministic, matching `convex-rs` `Some(0)`; `Transition.clientClockSkew` is ignored by the client).

## 2. Convex Value Type System & Wire JSON Codec

### 2.1 Lossless AST (`convex.Value`)

Convex has 8 exact value kinds. `convex.Value` is a closed discriminated value type with explicit `Kind`:

- `KindNull` — Convex `null`
- `KindBoolean` — `bool`
- `KindFloat64` — `float64` (IEEE 754 double, preserving `-0.0`, `NaN` bit pattern, `+Inf`, `-Inf`)
- `KindInt64` — `int64` (64-bit signed integer; Convex BigInt)
- `KindString` — valid UTF-8 `string` (constructor `String(s)` MUST validate `utf8.ValidString(s)` and reject invalid UTF-8 so `encoding/json` never silently substitutes `U+FFFD`)
- `KindBytes` — `[]byte` (defensively copied on construction and accessor calls)
- `KindArray` — `[]Value` (ordered sequence; nil slice encodes as `[]`, not `null`)
- `KindObject` — `map[string]Value` (encoded with sorted keys for deterministic `QueryToken` hashing)

### 2.2 Wire JSON Encoding Rules (Outbound)

Encode outbound JSON using a writer/buffer with `enc.SetEscapeHTML(false)` so `<`, `>`, `&` are emitted verbatim:

- `KindNull` → `null`
- `KindBoolean(b)` → `true` / `false`
- `KindString(s)` → JSON string (rejecting invalid UTF-8)
- `KindInt64(n)` → `{"$integer":"<base64>"}` where `<base64>` is `base64.StdEncoding.EncodeToString` over the 8-byte little-endian two's-complement representation of `uint64(n)`.
- `KindBytes(b)` → `{"$bytes":"<base64>"}` where `<base64>` is `base64.StdEncoding.EncodeToString(b)` (`""` when empty).
- `KindFloat64(f)`:
  - If `math.IsNaN(f)` OR `math.IsInf(f, 0)` OR `(f == 0 && math.Signbit(f))` (`-0.0`): encode as `{"$float":"<base64>"}` where `<base64>` is `base64.StdEncoding.EncodeToString` over the 8-byte little-endian IEEE 754 `math.Float64bits(f)`.
  - Otherwise (finite normal, finite subnormal, `+0.0`): encode as a JSON number using `strconv.FormatFloat(f, 'g', -1, 64)`.
- `KindArray(arr)` → JSON array `[elem0, elem1, ...]`.
- `KindObject(obj)` → JSON object `{k0: v0, ...}` with keys emitted in lexicographical UTF-8 byte order (`slices.Sort` over keys).
  - **Outbound Object Key Validation** (matching `convex-rs/sync_types/src/identifier.rs` `check_valid_field_name`):
    - Must NOT start with `'$'`.
    - Length MUST be `<= 1024` bytes.
    - Every byte MUST be printable non-control ASCII (`0x20 <= b && b <= 0x7E`).
    - Reject invalid keys before writing to the wire.

### 2.3 Wire JSON Decoding Rules (Inbound)

Decode using `json.NewDecoder` with `UseNumber()`, parsing numbers via `strconv.ParseFloat(..., 64)` and verifying no trailing JSON tokens remain after the root value. Duplicate object keys in incoming JSON follow RFC 8259 / `serde_json` last-wins semantics:

- `null` → `KindNull`
- `bool` → `KindBoolean`
- `string` → `KindString` (validated UTF-8)
- `json.Number` → parse via `strconv.ParseFloat(numStr, 64)` into `KindFloat64(f)` (reject overflow/malformed numbers).
- JSON array → `KindArray` (recursive).
- JSON object:
  - If `len(obj) == 1`:
    - Key `"$bytes"`: value MUST be JSON string; decode via `base64.StdEncoding.DecodeString` → `KindBytes`.
    - Key `"$integer"`: value MUST be JSON string; decode base64 and require exact length `8` bytes → `KindInt64(int64(binary.LittleEndian.Uint64(b)))`.
    - Key `"$float"`: value MUST be JSON string; decode base64 and require exact length `8` bytes → `f := math.Float64frombits(binary.LittleEndian.Uint64(b))`. Preserve exact `f` bits without NaN canonicalization. Reject finite normal and subnormal values (`!math.IsNaN(f) && !math.IsInf(f, 0) && f != 0`); accept `-0.0`, `+0.0`, `NaN`, `+Inf`, and `-Inf` (exact parity with `convex-rs/src/value/json/mod.rs:89-93`).
    - Key `"$set"` or `"$map"`: FAIL decoding with explicit unsupported legacy type error.
    - Any other single key: decode recursively as `KindObject`.
  - If `len(obj) != 1`: decode all entries recursively as `KindObject` (`len == 0` yields empty object).

### 2.4 Total Equality & Ordering (`Value.Equal`)

Matching `convex-rs/src/value/sorting.rs`:

- Different `Kind`s are never equal (`Int64(1)` != `Float64(1.0)`).
- `KindFloat64` equality is exact IEEE 754 bit equality: `math.Float64bits(a) == math.Float64bits(b)` (equivalent to Rust `a.total_cmp(&b) == Ordering::Equal`). `-0.0 != +0.0`, and identical `NaN` bit patterns compare equal. Decoded `NaN` bit patterns MUST NOT be canonicalized.
- `KindBytes`: `bytes.Equal(a, b)`.
- `KindArray`: equal length and pairwise `Value.Equal`.
- `KindObject`: equal length, identical key set, pairwise `Value.Equal`.

### 2.5 Go Ergonomic Arguments (`Args`) & Result Unmarshaling

- `type Args map[string]any` (with `ArgsFromValues(map[string]Value)`):
  - Accepted Go types in `Args` conversion to `Value` (inspecting underlying `reflect.Kind` so named types obey the exact same rules as primitive types):
    - `Value`: used directly (validating object keys and UTF-8 strings recursively).
    - `nil`: `Null()`
    - `bool` (`reflect.Bool`): `Bool(v)`
    - `string` (`reflect.String`): `String(v)` (UTF-8 validated)
    - `[]byte`: `Bytes(v)`
    - `float64`, `float32`: `Float64(float64(v))`
    - `int`, `int8`, `int16`, `int32`: converted to `Float64(float64(v))` (matching JS `number`) IF `|v| <= (1<<53)-1`; reject out-of-range integers on 64-bit `int` (`>= 1<<53` or `<= -(1<<53)`) with explicit precision error.
    - `uint8`, `uint16`, `uint32`: converted to `Float64(float64(v))`.
    - **Strict `int64` / `uint64` / `uint` Rejection**: Any value whose `reflect.Kind` is `reflect.Int64`, `reflect.Uint64`, or `reflect.Uint` (including named types such as `type UserID int64` or `time.Duration`) is **rejected with an error** instructing callers to pass `convex.Int64(int64(v))` for Convex `v.int64()` or `float64(v)` for Convex `v.number()`. Values constructed via `convex.Int64(n)` bypass this check and encode as `$integer`.
    - Slices/arrays of supported elements (`[]any`, `[]Value`, `[]string`, `[]float64`, `[]int`, `[]bool`, etc.): recursively converted to `Array`.
    - String-keyed maps (`map[string]any`, `map[string]Value`, `Args`, or custom `map[string]T`): recursively converted to `Object` (validating outbound keys).
    - **Structs are rejected in `Args`** (documented asymmetry vs `DecodeValue` so numeric ambiguity never hides inside struct fields).
    - Any unsupported type returns a descriptive error synchronously in the caller goroutine.
- `func DecodeValue(v Value, dst any) error`:
  - Decodes a `Value` into Go target pointers (`*T`, structs honoring `json` tags and field names, primitives, `[]byte`, `*Value`, `any`), mapping `KindInt64` -> `int64`, `KindFloat64` -> `float64` (rejecting `NaN`/`±Inf` into non-float types), `KindBytes` -> `[]byte`.

## 3. Timestamp Encoding & Bounds

- `type Timestamp uint64`
- Valid range: `0 <= ts <= math.MaxInt64`. Any decoded or constructed timestamp `> math.MaxInt64` fails with `"timestamp overflow i64"`.
- **Two distinct wire encodings** (verified in `convex-backend/crates/convex/sync_types/src/types/json.rs`):
  - **8-byte little-endian base64 string**: used for `StateVersion.ts`, `Connect.maxObservedTimestamp`, and `MutationResponse.ts`. Decode requires exact 8-byte payload and `<= math.MaxInt64`.
  - **JSON integer (`int64`)**: used for `Transition.serverTs` (`optional int64`) and `Connect.clientTs` (`optional int64`).

## 4. UDF Path Validation, Canonicalization & `QueryToken`

`UdfPath` validation is **intentionally stricter than Rust's OS-dependent `PathBuf` parser**: paths are strictly POSIX forward-slash separated and reject empty segments (`//`), trailing `/`, `.`, `..`, and `\`:

- **Splitting**: Find last `':'` in raw string `p`:
  - If present: `moduleStr = p[:idx]`, `funcStr = p[idx+1:]` (both validated).
  - If absent: `moduleStr = p`, `funcStr = nil` (defaults to `"default"` on canonicalization).
- **Identifier (`funcStr`) Rules**:
  - `1 <= len(s) <= 64`, first byte ASCII `[A-Za-z_]`, all bytes ASCII `[A-Za-z0-9_]`, at least one `[A-Za-z0-9]`.
- **Module Path (`moduleStr`) Rules**:
  - Non-empty; must NOT start or end with `'/'`, contain `'\\'`, or contain `"//"`.
  - Split on `'/'`. Reject any segment equal to `""`, `"."`, or `".."`.
  - Final segment extension check: find last `'.'` at byte index `> 0`; if found, substring after last `'.'` MUST equal `"js"`, else reject with `InvalidExtension`; if not found (or `'.'` only at index 0), append `".js"` upon canonicalization.
  - Every canonicalized segment MUST satisfy: `1 <= len(seg) <= 64`, every byte in `[A-Za-z0-9_.]`, and at least one `[A-Za-z0-9]`.
- **Canonical Form**: `"<canonicalModulePath>:<funcName>"` (e.g., `"messages:list"` -> `"messages.js:list"`, `"messages"` -> `"messages.js:default"`).
- **`QueryToken`**:
  - Deterministic canonical JSON encoding (with `SetEscapeHTML(false)` and recursively sorted object keys) of `{"args":[<encodedArgsObj>],"udfPath":"<canonicalUdfPath>"}`. `Int64(1)` and `Float64(1.0)` produce distinct `QueryToken`s.

## 5. Complete Wire Message Schemas

### 5.1 Client-to-Server Messages (`ClientMessage`)

- **`Connect`**: `type: "Connect"`, `sessionId`, `connectionCount`, `lastCloseReason`, optional `maxObservedTimestamp` (base64 LE `u64`), `clientTs: 0`.
- **`ModifyQuerySet`**: `type: "ModifyQuerySet"`, `baseVersion`, `newVersion`, `modifications` (`Add{queryId, udfPath, args: [argsObj], optional journal, optional componentPath}` or `Remove{queryId}`).
- **`Mutation` & `Action`**: `type: "Mutation"|"Action"`, `requestId`, `udfPath`, `args: [argsObj]`, optional `componentPath`.
- **`Authenticate`**: `type: "Authenticate"`, `baseVersion`, `tokenType: "User"|"Admin"|"None"`, `value` (for User/Admin), optional `"acting_as"` (for Admin).
  - **CRITICAL WIRE INVARIANT**: Outbound Admin impersonation MUST emit `"acting_as"` (matching `convex-backend` `AuthenticationTokenJson::Admin` which lacks `rename_all = "camelCase"`). Inbound/test decoders accept `"acting_as"` and alias `"impersonating"`, never `"actingAs"`.

### 5.2 Server-to-Client Messages (`ServerMessage`)

- **`Transition`**: `startVersion`, `endVersion` (`{querySet: uint32, identity: uint32, ts: base64LE}`), `modifications` (`QueryUpdated`, `QueryFailed`, `QueryRemoved`), optional `clientClockSkew` (`int64`), optional `serverTs` (`int64`).
  - `QueryFailed.errorData` uses **3-state `Optional[Value]`**: absent key → `*FunctionError`; present key (including JSON `null`) → `*ConvexError`.
- **`TransitionChunk`**: decodes `chunk`, `partNumber`, `totalParts`, `transitionId`; state machine triggers protocol reconnect (`"UnexpectedTransitionChunk"`).
- **`MutationResponse`**: `requestId`, `success`, `result` (`Value` or error `string`), optional `ts` (base64 LE `u64`), `logLines`, `errorData` (`Optional[Value]`).
- **`ActionResponse`**: `requestId`, `success`, `result` (`Value` or error `string`), `logLines`, `errorData` (`Optional[Value]`). No `ts` field.
- **`AuthError`**: `error`, optional `baseVersion`, optional `authUpdateAttempted`.
- **`FatalError`**: `error`.
- **`Ping`**: `{"type":"Ping"}`.

## 6. Pure Session Reducer & Sync State Machine (`internal/sync`)

`internal/sync` owns BOTH protocol bookkeeping (`Core`) AND connection-session orchestration (`Session`). `Session.Step(ev)` is a pure synchronous function returning `[]Effect` with zero I/O, zero goroutines, zero `time.Now()`, and zero uninjected randomness.

### 6.1 Subscriptions, Wire `QueryID` Decoupling & Identity-Scoped Cache (H3, N6)

- **Decoupled Identifiers (M4)**:
  - Public `SubscriberID` is a monotonic client-global `uint64`. Each `LocalQuery` carries a monotonic `createdSeq uint64`.
  - Wire `QueryID` (`uint32`) is decoupled from `SubscriberID`. On `Replay`, active `LocalQuery` entries are sorted deterministically by `createdSeq` ascending and reassigned compact wire `QueryID`s `0..N-1`, setting `nextWireQueryID = uint32(N)`.
- **Outbox Emission Rule (N6)**:
  - Outside `PhaseConnected`, `Subscribe` and `Unsubscribe` mutate `LocalSyncState` ONLY and append **zero** frames to `outbox`.
  - Inside `PhaseConnected`, `Subscribe` deduplicates by `QueryToken` (appending a new subscriber to existing `LocalQuery` without wire traffic, or allocating `nextWireQueryID++`, bumping `querySetVersion`, and appending `ModifyQuerySet{Add}` to `outbox`), and `Unsubscribe` decrements refcount / removes on zero (bumping `querySetVersion` and appending `ModifyQuerySet{Remove}` to `outbox`).
- **Identity-Scoped Result Cache (H3, N3)**:
  - Each `latestResults` entry stores `{result FunctionResult, authEpoch uint64, identityVersion uint32}`.
  - Advancing `authEpoch` immediately clears `latestResults`.
  - `Subscribe` / `Query` returns a cached result ONLY when `phase == PhaseConnected && !syncBarrierActive && entry.authEpoch == currentAuthEpoch && authResolution == AuthResolved`. Otherwise the caller waits for the next authoritative `Transition` past `syncBarrier`.

### 6.2 Single Outbound Queue & `authFence` (C1, N1, N4)

There is **exactly one** ordered outbound queue (`outbox []outboundEntry`), owned by `internal/sync`:

- Outbound frames created in `PhaseConnected` append strictly in FIFO order to `outbox`.
- `outbox` contains an optional `authFence` marker (fence index):
  - **`BeginAuthResolution(revoke bool)`** (entered when runtime `SetAuthFetcher` moves `PhaseConnected` into `AuthResolving`):
    - If `revoke` is true (active token was non-None), appends `Authenticate{baseVersion: identityVersion, token: NoToken}` to `outbox`, increments `identityVersion`, elevates `syncBarrier` (`syncBarrier.identity = identityVersion`), and sets `authFence` immediately **after** that `Authenticate(None)` (leaving any previously queued business frames ahead of `Authenticate(None)`).
    - If `revoke` is false, places `authFence` at the current end of `outbox`.
  - While `authFence` is active (`AuthResolving` or `AuthRetrying` inside `PhaseConnected`), `NextReady()` yields entries strictly **before** `authFence`. Pre-existing frames flush normally under the prior identity; any business frames added behind `authFence` wait until auth resolves.
  - **`ResolveAuth(token)`**:
    - Inserts `Authenticate{baseVersion: identityVersion, token: token}` (if non-None) **at the exact `authFence` slot**, increments `identityVersion`, elevates `syncBarrier.identity = max(syncBarrier.identity, identityVersion)`, and lowers `authFence` (transitioning to `AuthResolved`).
  - **`EnterAuthRetrying()`**: keeps `authFence` raised so `ModifyQuerySet` and any pre-existing allowed frames flush while new post-fence Mutations/Actions remain blocked from anonymous execution until `AuthFetcher` recovers or retry budget exhausts.

### 6.3 `Transition`, Generalized `syncBarrier` (H4, N3) & `RequestManager`

- **Version Check**: On `Transition`, require `msg.StartVersion == remoteVersion`; mismatch triggers `OnProtocolError("StartVersionMismatch")`.
- **State Update**: Update `maxObservedTimestamp = max(maxObservedTimestamp, msg.EndVersion.TS)`; apply `modifications` to `remoteQuerySet`; set `remoteVersion = msg.EndVersion`.
- **Generalized `syncBarrier` (H4, N3)**:
  - `syncBarrier` tracks `{querySet uint32, identity uint32}` plus `syncBarrierActive bool`.
  - Elevated in BOTH places:
    1. `Replay`: `syncBarrier = {querySet: 1, identity: expectedIdentityVersion}`, `syncBarrierActive = true`.
    2. Any runtime `Authenticate` (`SetAuth`, `ClearAuth`, `SetAdminAuth`, `BeginAuthResolution(true)`, `ResolveAuth`): `syncBarrier.identity = max(syncBarrier.identity, newIdentityVersion)`, `syncBarrierActive = true`.
  - While `syncBarrierActive && (remoteVersion.QuerySet < syncBarrier.querySet || remoteVersion.Identity < syncBarrier.identity)`:
    - Apply `Transition` to `remoteVersion`, `remoteQuerySet`, and `maxObservedTimestamp`.
    - **Suppress** writes to `latestResults`, subscriber/`WatchAll` notifications, and `Mutation` completion notifications (preventing stale old-identity `Transition`s from leaking to new `Query`/`WatchAll` callers or unblocking new-identity `Mutation`s!).
  - The instant `remoteVersion.QuerySet >= syncBarrier.querySet && remoteVersion.Identity >= syncBarrier.identity`:
    - Set `syncBarrierActive = false`.
    - Project `remoteQuerySet` onto active `LocalQuery` entries, compute diffs using `Value.Equal`, store `(result, authEpoch, remoteVersion.Identity)` in `latestResults`, emit subscriber & `WatchAll` updates, and finalize all eligible completed `Mutation`s (`ts <= remoteVersion.TS`).
- **`RequestManager`, Sticky `everAttempted` (N2) & Session Rotation (N7)**:
  - Outside `PhaseConnected`, `Mutation`/`Action` mutations record requests in `RequestManager` ONLY without appending to `outbox`.
  - **Sticky `everAttempted`**: Every `Request` has a monotonic `everAttempted bool` initialized `false`. It becomes `true` the instant its frame is handed over unbuffered `writeCh` to `writePump`, and is **NEVER reset** across reconnects.
  - **`requestId` Rotation Guard (N7)**: When `nextRequestID >= math.MaxUint32 - 1024`, set `rotatingSession = true`: new `Mutation`/`Action` requests queue in `Core` with `requestIdAssigned = false` (no wire `requestId` allocated yet). Whenever `PhaseConnected` has zero tracked requests with `everAttempted == true` (including `Completed` `Mutation`s still awaiting a qualifying `Transition`), `Session` immediately triggers rotation (`EvRequest` and `Transition` completion both evaluate rotation), generates a new `sessionId` UUIDv4, triggers teardown/reconnect (`OnDisconnect` resets `nextRequestID = 0` only when no attempted requests exist), and `Replay` assigns `0, 1, ...` to queued unnumbered requests.
  - `MutationResponse`: observe `msg.TS`; ignore unknown or already `Completed` IDs; error on `Type != Mutation`; record `Value`/`TS`/`Completed`. Error results complete immediately; success completes immediately iff `!syncBarrierActive && (msg.TS == nil || remoteVersion.TS >= *msg.TS)`, otherwise waits for a qualifying `Transition` past `syncBarrier`.
  - `ActionResponse`: ignore unknown/completed IDs; error on `Type != Action`; complete immediately.

### 6.4 Two-Point `failStaleEpoch` (N2) & Split `OnDisconnect` / `Replay` (H7, N6)

1. **`failStaleEpoch` Point 1 — Auth Change While Connected / Resolving**:
   - Triggered ONLY on requests still behind `authFence` (or queued while not `PhaseConnected`) that have `!everAttempted` and `request.authEpoch != currentAuthEpoch`.
   - Physically deletes each matching request from `outbox` AND `RequestManager`, then emits fail-waiter `*AuthChangedError{Err: ErrAuthChangedBeforeSend}`.
   - Requests ahead of `authFence` or already handed to `writePump` (`everAttempted == true`) continue undisturbed on the current connection.

2. **`failStaleEpoch` Point 2 & `OnDisconnect()`**:
   - Invoked the instant `PhaseDraining` finishes (`!readActive && !writeActive`), BEFORE backoff wait:
   - Fails and removes immediately:
     - Any ongoing `Action` with `everAttempted == true` (`"Connection lost while action was in flight"`).
     - Any incomplete request (`status != Completed`) with `request.authEpoch != currentAuthEpoch`: returns `*AuthChangedError` wrapping `ErrAuthChanged` if `everAttempted == true`, or `ErrAuthChangedBeforeSend` if `everAttempted == false`.
   - Clears `outbox = nil`, lowers `authFence`, resets `remoteVersion = {0,0,0}`, `remoteQuerySet = {}`, `identityVersion = 0`, `querySetVersion = 0`, `syncBarrierActive = false`. Preserves `latestResults` ONLY if `authEpoch` has not changed (and even then, `Subscribe` cannot read cache while not `PhaseConnected` until `syncBarrier` clears).

3. **`Replay(authDecision, authEpoch)`**:
   - Invoked when `Connect` succeeds and `PhaseHandshaking` resolves auth.
   - Clears `outbox = nil` unconditionally.
   - Fails any remaining incomplete requests whose `request.authEpoch != authEpoch` using sticky `everAttempted` (`ErrAuthChanged` vs `ErrAuthChangedBeforeSend`).
   - Completed `Mutation`s (`status == Completed` awaiting `Transition`) whose `authEpoch != authEpoch` are **NOT** re-emitted on the wire; they remain tracked locally and complete once `syncBarrier` clears at `endVersion.TS >= mutation.TS`.
   - Assigns compact wire `QueryID`s `0..N-1` (sorted by `createdSeq`) and sets `nextWireQueryID = uint32(N)`.
   - Enqueues `Authenticate{baseVersion: 0, token: authDecision}` if non-None (`identityVersion = 1`, else `0`).
   - Unconditionally enqueues `ModifyQuerySet{baseVersion: 0, newVersion: 1, modifications}` and sets `querySetVersion = 1`.
   - Sets `syncBarrier = {querySet: 1, identity: identityVersion}`, `syncBarrierActive = true`.
   - If `targetAuthRes == AuthRetrying`, raises `authFence` strictly after `ModifyQuerySet{0->1}` and BEFORE any replayed same-epoch `FrameRequest`s so prior-connection `Mutation`s wait behind the fence until auth recovery rather than executing anonymously or falsely failing with `ErrAuthChanged`.
   - Enqueues eligible ongoing requests (unsent `Action`s with `!everAttempted` + same-epoch `Mutation`s, assigning `requestId`s to any unnumbered rotation-queued requests) in ascending order strictly after `ModifyQuerySet` (or after `authFence` when `AuthRetrying`).

## 7. Authentication, Acting-As Identity & Credential Redaction

### 7.1 `AuthToken`, `UserIdentity` & `authEpoch`

- `AuthToken` is opaque; constructed only via `UserToken(jwt)`, `AdminToken(deployKey, actingAs)`, `NoToken()`.
- `UserIdentity` validated via `NewUserIdentity(UserIdentityInput)`: requires non-empty `TokenIdentifier` OR both non-empty `Issuer` and `Subject` (normalized to `Issuer + "|" + Subject`); encodes 21 optional standard camelCase fields (`nil` omitted, `""` / `false` preserved) and flattens non-colliding `CustomClaims` keys to the top level of `acting_as`.
- **`authEpoch` Rules (N8)**:
  - Starts at `1`.
  - Increments by `1` ONLY when replacing the desired auth source (`SetAuth`, `ClearAuth`, `SetAdminAuth`, `SetAuthFetcher`).
  - Does NOT increment on `AuthFetcher` transient failures during handshake or runtime refresh, nor on recovery back to a valid token — keeping same-fetcher pending/replayed requests in the same `authEpoch` so auth retry recovery executes them cleanly without spurious `ErrAuthChanged` errors. **Explicit Limitation**: returning a different user identity from the *same* installed `AuthFetcher` callback does not increment `authEpoch`; callers switching logical users MUST invoke `SetAuthFetcher`, `SetAuth`, or `ClearAuth`.

### 7.2 Auth Failure Policy & Credential Redaction

- **Dynamic Fetcher Failure (`AuthRetrying`, N4)**:
  - On `AuthFetcher` error, panic, timeout, or invalid token (whether during initial handshake or runtime resolution): log fixed diagnostic + `%T` error type ONLY (never `err.Error()` or panic value), clear stale authenticated `latestResults` on handshake fallback (preserving post-barrier anonymous `latestResults` on runtime `AuthResolving` fallback), emit `AuthStateFailed`, keep `authEpoch` unchanged, keep `authFence` raised after `ModifyQuerySet{0->1}` (so public queries proceed cleanly while requests stay fenced until recovery), and retry `fetcher(ctx, true)` on an **independent `authBackoff`** schedule (isolated from transport dial backoff and immune to `backoffResetWindow`) up to `authRetryBudget` (default `3`). When budget exhausts, fail fenced incomplete requests (including any previously attempted replayed incomplete `Mutation`, whose prior server execution outcome is therefore unknown) with `ErrAuthFailed` while keeping `authFence` up and retrying at capped `authBackoff` until recovery or caller changes auth.
- **Static `AuthError` Storm Protection (H6)**: Each `AuthError` increments `consecutiveAuthErrors` and emits `AuthStateFailed` without resetting transport backoff. For static auth sources, reaching `consecutiveAuthErrors >= 3` fails all pending requests with `ErrAuthFailed` while exponential backoff continues up to `maxBackoff` until auth changes or client closes.
- **Credential Redaction (M5)**: `AuthToken`, `Authenticate`, `ClientMessage`, and `outboundFrame` implement `String()`, `GoString()`, and `slog.LogValuer` returning `<redacted>` for secrets. No error string or `slog` record may ever emit JWTs, deploy keys, or arbitrary `AuthFetcher` error strings.
