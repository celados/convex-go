---
type: Spec
title: Convex Sync Protocol & Wire Codec Specification
description: >
  Exact wire format, Convex Value JSON encoding, Timestamp encoding, UDF path
  canonicalization, authentication token/identity serialization, authFence, replayBarrier,
  and pure sync state machine rules for convex-go.
status: draft
version: 0.2
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T14:50:00Z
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
  - `internal/transport` MUST invoke `conn.SetReadLimit(cfg.MaxMessageBytes)` immediately after the WebSocket handshake completes (default `MaxMessageBytes = 64 << 20`, i.e. 64 MiB; configurable via `WithMaxMessageBytes`, where `-1` disables the cap). Failing to override `coder/websocket`'s 32 KiB default would cause large `Transition` payloads to enter an infinite reconnect livelock.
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
- `KindString` — valid UTF-8 `string` (constructors `String(s)` MUST validate `utf8.ValidString(s)` and reject invalid UTF-8 so `encoding/json` never silently substitutes `U+FFFD`)
- `KindBytes` — `[]byte` (defensively copied on construction and accessor calls)
- `KindArray` — `[]Value` (ordered sequence; nil slice encodes as `[]`, not `null`)
- `KindObject` — `map[string]Value` (encoded with sorted keys for deterministic `QueryToken` hashing)

### 2.2 Wire JSON Encoding Rules (Outbound)

Encode outbound JSON using a writer/buffer with `enc.SetEscapeHTML(false)` so strings like `<`, `>`, `&` are not escaped to `\u003c`:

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

Decode using `json.NewDecoder` with `UseNumber()`, parsing numbers via `strconv.ParseFloat(..., 64)` and verifying no trailing JSON tokens remain after the root value. Duplicate object keys in incoming JSON follow standard RFC 8259 / `serde_json` last-wins semantics:

- `null` → `KindNull`
- `bool` → `KindBoolean`
- `string` → `KindString` (validated UTF-8)
- `json.Number` → parse via `strconv.ParseFloat(numStr, 64)` into `KindFloat64(f)` (reject overflow/malformed numbers).
- JSON array → `KindArray` (recursive).
- JSON object:
  - If `len(obj) == 1`:
    - Key `"$bytes"`: value MUST be JSON string; decode via `base64.StdEncoding.DecodeString` → `KindBytes`.
    - Key `"$integer"`: value MUST be JSON string; decode base64 and require exact length `8` bytes → `KindInt64(int64(binary.LittleEndian.Uint64(b)))`.
    - Key `"$float"`: value MUST be JSON string; decode base64 and require exact length `8` bytes → `f := math.Float64frombits(binary.LittleEndian.Uint64(b))`. Preserve exact `f` bits without NaN canonicalization. Reject finite normal and subnormal values (`!math.IsNaN(f) && !math.IsInf(f, 0) && f != 0`); accept `-0.0`, `+0.0`, `NaN`, `+Inf`, and `-Inf` (exact parity with Rust `FpCategory::Zero | Infinite | Nan` check in `convex-rs/src/value/json/mod.rs:89-93`).
    - Key `"$set"` or `"$map"`: FAIL decoding with explicit unsupported legacy type error.
    - Any other single key: decode recursively as `KindObject`.
  - If `len(obj) != 1`: decode all entries recursively as `KindObject` (`len == 0` yields empty object).

### 2.4 Total Equality & Ordering (`Value.Equal`)

Matching `convex-rs/src/value/sorting.rs`:

- Different `Kind`s are never equal (`Int64(1)` != `Float64(1.0)`).
- `KindFloat64` equality is exact IEEE 754 bit equality: `math.Float64bits(a) == math.Float64bits(b)` (equivalent to Rust `a.total_cmp(&b) == Ordering::Equal`). Thus `-0.0 != +0.0`, and identical `NaN` bit patterns compare equal. Decoded `NaN` bit patterns MUST NOT be modified/canonicalized.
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
    - `int`, `int8`, `int16`, `int32`: converted to `Float64(float64(v))` (matching JS `number`) IF `|v| <= (1<<53)-1`; reject out-of-range integers on 64-bit `int` (`>= 1<<53` or `<= -(1<<53)`) with explicit precision error. (On 32-bit platforms `int` always fits exact IEEE-754 double.)
    - `uint8`, `uint16`, `uint32`: converted to `Float64(float64(v))`.
    - **Strict `int64` / `uint64` / `uint` Rejection**: Any value whose `reflect.Kind` is `reflect.Int64`, `reflect.Uint64`, or `reflect.Uint` (including named types such as `type UserID int64` or `time.Duration`) is **rejected with an error** instructing callers to pass `convex.Int64(int64(v))` for Convex `v.int64()` or `float64(v)` for Convex `v.number()`. Note: `convex.Value` constructed via `convex.Int64(n)` has concrete type `Value` and skips the rejection rule, encoding as `$integer`.
    - Slices/arrays of supported elements (`[]any`, `[]Value`, `[]string`, `[]float64`, `[]int`, `[]bool`, etc.): recursively converted to `Array`.
    - String-keyed maps (`map[string]any`, `map[string]Value`, `Args`, or custom `map[string]T`): recursively converted to `Object` (validating outbound keys).
    - **Structs are rejected in `Args`** (explicitly documented asymmetry vs `DecodeValue`: callers pass explicit `Args` maps or `Value` objects so `int64` vs `float64` ambiguity never hides inside struct fields).
    - Any unsupported type (functions, channels, structs, non-string-key maps, complex numbers) returns a descriptive error synchronously in the caller goroutine.
- `func DecodeValue(v Value, dst any) error`:
  - Decodes a `Value` into Go target pointers (`*T`, structs honoring `json` tags and field names, primitives, `[]byte`, `*Value`, `any`), mapping `KindInt64` -> `int64`, `KindFloat64` -> `float64` (rejecting `NaN`/`±Inf` when targeting integer or non-float types), `KindBytes` -> `[]byte`.

## 3. Timestamp Encoding & Bounds

- `type Timestamp uint64`
- Valid range: `0 <= ts <= math.MaxInt64`. Any decoded or constructed timestamp `> math.MaxInt64` fails with `"timestamp overflow i64"`.
- **Two distinct wire encodings** (verified in `convex-backend/crates/convex/sync_types/src/types/json.rs`):
  - **8-byte little-endian base64 string**: used for `StateVersion.ts`, `Connect.maxObservedTimestamp`, and `MutationResponse.ts`. Decode requires exact 8-byte payload and `<= math.MaxInt64`.
  - **JSON integer (`int64`)**: used for `Transition.serverTs` (`optional int64`) and `Connect.clientTs` (`optional int64`).

## 4. UDF Path Validation, Canonicalization & `QueryToken`

`UdfPath` validation is **intentionally stricter than Rust's OS-dependent `PathBuf` parser**: paths are strictly POSIX forward-slash separated and reject empty segments (`//`), trailing `/`, `.`, `..`, and `\`, preventing platform-dependent path normalization bugs:

- **Splitting**: Find last `':'` in raw string `p`:
  - If present: `moduleStr = p[:idx]`, `funcStr = p[idx+1:]` (both validated).
  - If absent: `moduleStr = p`, `funcStr = nil` (defaults to `"default"` on canonicalization).
- **Identifier (`funcStr`) Rules**:
  - `1 <= len(s) <= 64`.
  - First byte: ASCII `[A-Za-z_]`.
  - All bytes: ASCII `[A-Za-z0-9_]`.
  - Contains at least one ASCII alphanumeric character (`[A-Za-z0-9]`).
- **Module Path (`moduleStr`) Rules**:
  - Non-empty; must NOT start or end with `'/'`, contain `'\\'`, or contain `"//"`.
  - Split on `'/'`. Reject any segment equal to `""`, `"."`, or `".."`.
  - Final segment extension check (matching Rust `Path::extension()`): find last `'.'` at byte index `> 0`; if found, substring after last `'.'` MUST equal `"js"`, else reject with `InvalidExtension`; if not found (or `'.'` only at index 0), append `".js"` upon canonicalization.
  - Every canonicalized segment MUST satisfy: `1 <= len(seg) <= 64`, every byte in `[A-Za-z0-9_.]`, and at least one `[A-Za-z0-9]`.
- **Canonical Form**: `"<canonicalModulePath>:<funcName>"` (e.g., `"messages:list"` -> `"messages.js:list"`, `"messages"` -> `"messages.js:default"`).
- **`QueryToken`**:
  - Deterministic canonical JSON encoding (with `SetEscapeHTML(false)` and recursively sorted object keys) of `{"args":[<encodedArgsObj>],"udfPath":"<canonicalUdfPath>"}`. `Int64(1)` and `Float64(1.0)` produce distinct `QueryToken`s.

## 5. Complete Wire Message Schemas

### 5.1 Client-to-Server Messages (`ClientMessage`)

- **`Connect`**:
  ```json
  {
    "type": "Connect",
    "sessionId": "550e8400-e29b-41d4-a716-446655440000",
    "connectionCount": 0,
    "lastCloseReason": "InitialConnect",
    "maxObservedTimestamp": "AAAAAAAAAAA=",
    "clientTs": 0
  }
  ```
  - `maxObservedTimestamp` omitted when `nil`; `lastCloseReason` always sent; `clientTs` fixed at `0`.

- **`ModifyQuerySet`**:
  ```json
  {
    "type": "ModifyQuerySet",
    "baseVersion": 0,
    "newVersion": 1,
    "modifications": [
      {
        "type": "Add",
        "queryId": 0,
        "udfPath": "messages.js:list",
        "args": [{"channel": "general"}]
      },
      {
        "type": "Remove",
        "queryId": 1
      }
    ]
  }
  ```
  - `args` in `Add` is always a 1-element array `[argsObj]`. Optional `journal` and `componentPath` omitted when unset.

- **`Mutation` & `Action`**:
  ```json
  {
    "type": "Mutation",
    "requestId": 0,
    "udfPath": "messages.js:send",
    "args": [{"body": "hello"}]
  }
  ```
  - `type` is `"Mutation"` or `"Action"`; optional `componentPath` omitted when unset.

- **`Authenticate`**:
  - `tokenType: "User"` with `"value": "<jwt>"`
  - `tokenType: "None"` (no `"value"`)
  - `tokenType: "Admin"` with `"value": "<deploy-key>"` and optional `"acting_as"`:
    ```json
    {
      "type": "Authenticate",
      "baseVersion": 2,
      "tokenType": "Admin",
      "value": "<deploy-key>",
      "acting_as": {
        "tokenIdentifier": "https://issuer.example|user-123",
        "email": "user@example.com",
        "isAdmin": true
      }
    }
    ```
  - **CRITICAL WIRE INVARIANT**: Outbound Admin impersonation MUST emit `"acting_as"` (matching `convex-backend` `AuthenticationTokenJson::Admin` which lacks `rename_all = "camelCase"`). Inbound/test decoders accept `"acting_as"` and alias `"impersonating"`, never `"actingAs"`.

### 5.2 Server-to-Client Messages (`ServerMessage`)

- **`Transition`**:
  - `startVersion`, `endVersion` (`{querySet: uint32, identity: uint32, ts: base64LE}`), `modifications` (`QueryUpdated`, `QueryFailed`, `QueryRemoved`), optional `clientClockSkew` (`int64`), optional `serverTs` (`int64`).
  - `QueryFailed.errorData` uses **3-state `Optional[Value]`**: absent key → `*FunctionError`; present key (including JSON `null`) → `*ConvexError`.
- **`TransitionChunk`**:
  - Decodes `chunk`, `partNumber`, `totalParts`, `transitionId`; state machine treats receipt as protocol error reconnect (`"UnexpectedTransitionChunk"`).
- **`MutationResponse`**:
  - `requestId` (`uint32`), `success` (`bool`), `result` (`Value` or error `string`), optional `ts` (base64 LE `u64`), `logLines`, `errorData` (3-state `Optional[Value]`).
- **`ActionResponse`**:
  - `requestId` (`uint32`), `success` (`bool`), `result` (`Value` or error `string`), `logLines`, `errorData` (3-state `Optional[Value]`). No `ts` field.
- **`AuthError`**:
  - `error` (`string`), optional `baseVersion` (`*uint32`), optional `authUpdateAttempted` (`*bool`).
- **`FatalError`**:
  - `error` (`string`).
- **`Ping`**:
  - `{"type":"Ping"}`. Resets transport inactivity timer; no state mutation.

## 6. Pure Session Reducer & Sync State Machine (`internal/sync`)

`internal/sync` owns BOTH the protocol bookkeeping (`Core`: subscriptions, `RemoteQuerySet`, `RequestManager`) AND the connection-session lifecycle (`Session`: `connPhase`, `connID`, `authGen`, `authEpoch`, `authFence`, `replayBarrier`, single ordered outbox, backoff decision, and timer triggers). `Session.Step(event)` is a pure function returning `[]Effect` with zero I/O, zero goroutines, zero `time.Now()`, and zero uninjected randomness.

### 6.1 Subscriptions, Wire `QueryID` Decoupling & Cross-Identity Cache Safety

- **Decoupled Identifiers (M4)**:
  - Public `SubscriberID` is a monotonic client-global `uint64` (never overflows in realistic process lifetimes) mapped internally to `LocalQuery`.
  - Wire `QueryID` (`uint32`) is decoupled from `SubscriberID`: on reconnect `Replay`, wire `QueryID`s are compactly reassigned starting from `0` for active `LocalQuery` entries (preventing `uint32` `QueryID` wraparound in long-lived services).
- **Deduplication & Cleanup**:
  - `Subscribe(udfPath, canonicalArgs)` deduplicates by `QueryToken`. When already subscribed, appends `SubscriberID` to that `LocalQuery` with no outbound `ModifyQuerySet`; when new, allocates next `wireQueryID`, increments `querySetVersion`, and appends `ModifyQuerySet{Add}` to the single outbound queue.
  - `Unsubscribe(subID)` returns `ErrUnknownSubscriber` if absent; when the last subscriber for a `LocalQuery` drops, removes `querySet`, `queryIDToToken`, `latestResults`, and `remoteQuerySet` entries and appends `ModifyQuerySet{Remove}`.
- **Identity-Scoped Result Cache (H3)**:
  - Each `latestResults` entry stores `{result FunctionResult, authEpoch uint64, identityVersion uint32}`.
  - Advancing `authEpoch` immediately clears `latestResults`.
  - `Subscribe` / `Query` returns an immediate cached result ONLY IF `phase == PhaseConnected && !replayBarrierActive && remoteVersion.Identity == localIdentityVersion && entry.authEpoch == currentAuthEpoch && entry.identityVersion == remoteVersion.Identity`. Otherwise the caller waits for the next authoritative `Transition` matching the current identity.

### 6.2 Single Outbound Queue & Auth Fence (C1)

There is **exactly one** ordered outbound queue, owned by `internal/sync`. All priority/prepend/dual-outbox mechanisms are forbidden:

- Messages are appended strictly in FIFO order to `outbox []outboundEntry`.
- `outbox` contains an optional `authFence` marker (an explicit fence index/state):
  - **`BeginAuthResolution(revoke bool)`**:
    - If `revoke` is true (replacing/revoking an active non-None identity on a connected session), appends `Authenticate{baseVersion: identityVersion, token: NoToken}` to `outbox`, increments `identityVersion`, and places `authFence` **immediately after** that `Authenticate(None)` (behind any previously queued business frames!).
    - If `revoke` is false (initial/reconnect or replacing already-anonymous auth), places `authFence` at the current queue position.
  - While `authFence` is active, `NextReady()` yields entries strictly **before** `authFence` (thus pre-existing User A frames queued ahead of `Authenticate(None)` flush in exact FIFO order under User A's identity, `Authenticate(None)` executes next, and any post-fence User B frames are held cleanly at the fence).
  - **`ResolveAuth(token)`**:
    - If `token` is non-None, inserts `Authenticate{baseVersion: identityVersion, token: token}` **at the exact `authFence` slot** and increments `identityVersion`.
    - Lowers `authFence`, allowing `NextReady()` to yield the newly inserted `Authenticate(token)` followed immediately by the queued business frames behind it.
  - `outbox` entries with `requestID != nil` also record `authEpoch` and remain revocable while still in `outbox` (before handoff to `writePump`).

### 6.3 `Transition`, `replayBarrier` (H4) & `RequestManager`

- **Version Check**: On `Transition`, require `msg.StartVersion == remoteVersion`; mismatch triggers `OnProtocolError("StartVersionMismatch")`.
- **State Update**: Update `maxObservedTimestamp = max(maxObservedTimestamp, msg.EndVersion.TS)`; apply `modifications` to `remoteQuerySet`; set `remoteVersion = msg.EndVersion`.
- **`replayBarrier` (H4)**:
  - `Replay` sets `replayBarrier = {querySet: 1, identity: expectedIdentityVersion}` and `replayBarrierActive = true`.
  - While `replayBarrierActive` is true:
    - If `msg.EndVersion.QuerySet < replayBarrier.QuerySet || msg.EndVersion.Identity < replayBarrier.Identity`: apply `Transition` to `remoteVersion`/`remoteQuerySet`/`maxObservedTimestamp`, and **suppress** both Mutation completion notifications and `WatchAll`/subscriber updates (prevents stale pre-replay snapshots from completing a Mutation ahead of replayed query results!).
    - Once `msg.EndVersion.QuerySet >= replayBarrier.QuerySet && msg.EndVersion.Identity >= replayBarrier.Identity`: clear `replayBarrierActive = false`, finalize eligible completed Mutations (`ts <= msg.EndVersion.TS`), diff against previous `latestResults` using `Value.Equal`, store `(result, authEpoch, remoteVersion.Identity)`, and emit subscriber & `WatchAll` updates.
- **RequestManager & `uint32` `requestId` Rotation (M4)**:
  - `requestId` increments monotonically (`0, 1, ...`). When `nextRequestID >= math.MaxUint32 - 1024`, enter `drainingForSessionRotation`: reject/pause or wait until active requests drain (or rotate cleanly at the next reconnect boundary), generate a new `sessionId` UUIDv4, trigger reconnect, and reset `nextRequestID = 0`.
  - `MutationResponse`: observe `msg.TS`; ignore unknown or already `Completed` IDs; error on `Type != Mutation`; record `Value`/`TS`/`Completed`. Error results complete immediately; success completes immediately iff `!replayBarrierActive && (msg.TS == nil || remoteVersion.TS >= *msg.TS)`, otherwise waits for a qualifying `Transition` past `replayBarrier`.
  - `ActionResponse`: ignore unknown/completed IDs; error on `Type != Action`; complete immediately.

### 6.4 Split Reconnect Lifecycle: `OnDisconnect` & `Replay` (H5, H7, M2)

Reconnect is split into two distinct pure transitions:

1. **`OnDisconnect(sentRequestIDs []uint32)`** (invoked the instant old-connection drain finishes, BEFORE backoff wait):
   - Calls `MarkRequestSent(id)` for every `id` in `sentRequestIDs` (frames whose `writePump` set `attempted == true`).
   - Immediately fails and notifies callers for:
     - Any ongoing `Action` with `Sent == true` (`"Connection lost while action was in flight"`).
     - Any incomplete request (`status != Completed`) with `request.authEpoch != currentAuthEpoch` (`*AuthChangedError{Err: ErrAuthChanged}` if `Sent`, or `ErrAuthChangedBeforeSend` if `!Sent`).
   - Clears `outbox` and lowers `authFence`, resets `remoteVersion = {0,0,0}`, `remoteQuerySet = {}`, `identityVersion = 0`, `querySetVersion = 0`.
   - Leaves `authEpoch` unchanged unless auth source changes or fetch later fails.

2. **`Replay(authDecision, authEpoch)`** (invoked when `Connect` succeeds and `authDecision` resolves on the new connection):
   - If `authEpoch` changed during auth resolution (e.g., `AuthFetcher` failed and fell back to anonymous, incrementing `authEpoch`!):
     - Immediately fails any remaining incomplete requests (`status != Completed`) whose `request.authEpoch != authEpoch` with `*AuthChangedError{Err: ErrAuthChangedBeforeSend}` — **NEVER** replays User A's mutations or actions anonymously!
     - Completed Mutations (`status == Completed` awaiting `Transition`) whose `authEpoch != authEpoch` are **NOT** re-emitted on the wire; they remain tracked locally and complete once `replayBarrier` clears at `endVersion.TS >= mutation.TS` (guaranteed because `Connect` transmitted `maxObservedTimestamp >= mutation.TS`).
   - Compactly reassigns wire `QueryID`s from `0` for active `LocalQuery` entries sorted by `SubscriberID`/`QueryID`.
   - Enqueues `Authenticate{baseVersion: 0, token: authDecision}` (only if non-None; sets `identityVersion = 1`, else `0`).
   - Unconditionally enqueues `ModifyQuerySet{baseVersion: 0, newVersion: 1, modifications}` (`modifications` sorted by wire `QueryID`) and sets `querySetVersion = 1`.
   - Sets `replayBarrier = {querySet: 1, identity: identityVersion}`, `replayBarrierActive = true`.
   - Resets `Sent = false` and enqueues eligible ongoing requests (unsent `Action`s + same-epoch `Mutation`s) in ascending `requestID` order strictly after `ModifyQuerySet`.

## 7. Authentication, Acting-As Identity & Credential Redaction

### 7.1 `AuthToken`, `UserIdentity` & `authEpoch`

- `AuthToken` is opaque; constructed only via `UserToken(jwt)`, `AdminToken(deployKey, actingAs)`, `NoToken()`.
- `UserIdentity` validated via `NewUserIdentity(UserIdentityInput)`: requires non-empty `TokenIdentifier` OR both non-empty `Issuer` and `Subject` (normalized to `Issuer + "|" + Subject`); encodes 21 optional standard camelCase fields (`nil` omitted, `""` / `false` preserved) and flattens non-colliding `CustomClaims` keys to the top level of `acting_as`.
- **`authEpoch` Rules**:
  - Starts at `1` (or `0`).
  - Increments by `1` ONLY on:
    1. Replacing the desired auth source (`SetAuth`, `ClearAuth`, `SetAdminAuth`, `SetAuthFetcher`).
    2. `AuthFetcher` failing / panicking / timing out and falling back to anonymous (`NoToken`).
    3. Recovering from an anonymous fallback back to a non-None `AuthToken` on a subsequent reconnect.
  - Does NOT increment when the same `AuthFetcher` succeeds with a refreshed token for the same logical identity (including `forceRefresh=true` on reconnect), preserving seamless mutation/action continuation across JWT rotation!

### 7.2 Auth Fetcher Failure Policy & Redaction

- **Never Reuse Stale Token**: If `AuthFetcher` errors, panics, times out, or returns an invalid `AuthToken`, the client logs a fixed credential-free diagnostic with `%T` error type only (NEVER `err.Error()` or panic value), increments `authEpoch`, clears `latestResults`, sets `AuthState = AuthStateFailed`, continues that connection anonymously (`NoToken`), retains the fetcher, and retries `fetcher(ctx, true)` on the next reconnect.
- **Static `AuthError` Storm Protection (H6)**: Each `AuthError` increments `consecutiveAuthErrors` and emits `AuthStateFailed` without resetting backoff. For static auth sources, reaching `consecutiveAuthErrors >= 3` fails all waiting/pending requests with `ErrAuthFailed` while backoff grows up to `maxBackoff` until the caller updates auth or closes the client.
- **Credential Redaction (M5)**: `AuthToken`, `Authenticate`, `ClientMessage`, and `outboundFrame` implement `String()`, `GoString()`, and `slog.LogValuer` returning `<redacted>` for secrets. No error string or `slog` record may ever emit JWTs, deploy keys, or arbitrary `AuthFetcher` error strings.
