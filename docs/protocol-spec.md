---
type: Spec
title: Convex Sync Protocol & Wire Codec Specification
description: >
  Exact wire format, Convex Value JSON encoding, Timestamp encoding, UDF path canonicalization,
  authentication token/identity serialization, and pure sync state machine rules for convex-go.
status: draft
version: 0.1
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T14:30:00Z
resource: https://github.com/get-convex/convex-rs/tree/v0.11.1
---

# Convex Sync Protocol & Wire Codec Specification

This document defines the exact wire protocol, data representations, validation rules, and pure state machine semantics implemented by `convex-go`. Primary reference is `get-convex/convex-rs` (`v0.11.1`, local snapshot at `/Users/dio/workspace/.scratch/convex-rs`) cross-checked against `get-convex/convex-backend`.

## 1. Endpoint & WebSocket Upgrade Handshake

- **URL Conversion (`deploymentToWSURL`)**:
  - Parse `deploymentURL` with `net/url.Parse`.
  - Scheme mapping: `"http"` or `"ws"` becomes `"ws"`; `"https"` or `"wss"` becomes `"wss"`; any other scheme is rejected with `ErrInvalidConfig`.
  - Host and port are preserved; empty host is rejected with `ErrInvalidConfig`.
  - Set path cleanly to `"/api/sync"` (normalize any trailing slash on a base path? Match `convex-rs` `deployment_to_ws_url`: overwrite path to `"/api/sync"` and strip query/fragment? Wait: let us explicitly set `u.Path = "/api/sync"`, `u.RawPath = ""` and preserve query only if caller passed one—matching `convex-rs` `deployment_url.set_path("api/sync")` which keeps host/port/query and sets path to `/api/sync`).
- **Required HTTP Upgrade Header**:
  - Header `Convex-Client` MUST be sent on every WebSocket handshake with value `go-<version>` (default `"go-dev"` or embedded module/build version, overridable via `WithClientID`). Reject empty `clientID` at client construction.
- **Deprecation Warning Headers**:
  - Inspect HTTP 101 upgrade response headers `x-convex-deprecation-state` and `x-convex-deprecation-message` (case-insensitive via `http.Header.Get`).
  - When both headers are non-empty, emit a structured `slog.Warn` log entry with state and message.
- **Initial `Connect` Frame**:
  - Immediately after the WebSocket handshake succeeds (before any `Authenticate`, `ModifyQuerySet`, `Mutation`, or `Action`), the connection transport sends `ClientMessage::Connect`:
    - `sessionId`: UUIDv4 hyphenated string (`xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx`), generated once via `crypto/rand` when `Client` is constructed and **reused across all reconnects** so the Convex server deduplicates retried mutations.
    - `connectionCount`: `uint32` starting at `0` for the first connection attempt and incremented by `1` on every subsequent dial attempt after failure or protocol reconnect.
    - `lastCloseReason`: string (`"InitialConnect"` on first attempt; otherwise the previous failure/close/reconnect reason string).
    - `maxObservedTimestamp`: omitted when `nil`; otherwise the base64-encoded 8-byte little-endian `uint64` of the highest `Timestamp` observed by `sync.Core`.
    - `clientTs`: optional `int64` Unix milliseconds (`time.Now().UnixMilli()`) — wait: `convex-rs` hardcodes `Some(0)`, whereas sending current Unix milliseconds (`time.Now().UnixMilli()`) lets `Transition.clientClockSkew` reflect real skew; either non-negative `int64` is valid wire protocol. We specify `clientTs: 0` (matching `convex-rs` `Some(0)`) or `time.Now().UnixMilli()`; let's standardize on `0` (matching `convex-rs` deterministically without injecting wall clock into handshake tests) and document that `clientClockSkew` is unused by the client.

## 2. Convex Value Type System & Wire JSON Codec

### 2.1 Lossless AST (`convex.Value`)

Convex has 8 exact value kinds. Go's standard `encoding/json` conflates `int64` vs `float64`, drops `-0.0` / `NaN` / `±Inf`, and does not distinguish `Bytes` from `String`. Therefore `convex.Value` is a closed discriminated value type with explicit `Kind`:

- `KindNull` — Convex `null`
- `KindBoolean` — `bool`
- `KindFloat64` — `float64` (IEEE 754 double, including `-0.0`, `NaN`, `+Inf`, `-Inf`)
- `KindInt64` — `int64` (64-bit signed integer; Convex BigInt)
- `KindString` — valid UTF-8 `string`
- `KindBytes` — `[]byte` (copied on construction/access so caller mutation cannot corrupt internal state)
- `KindArray` — `[]Value` (ordered sequence)
- `KindObject` — `map[string]Value` (encoded with sorted keys for deterministic `QueryToken` hashing)

### 2.2 Wire JSON Encoding Rules (Outbound)

- `KindNull` → `null`
- `KindBoolean(b)` → `true` / `false`
- `KindString(s)` → JSON string
- `KindInt64(n)` → `{"$integer":"<base64>"}` where `<base64>` is `base64.StdEncoding.EncodeToString` over the 8-byte little-endian two's-complement representation of `uint64(n)`.
- `KindBytes(b)` → `{"$bytes":"<base64>"}` where `<base64>` is `base64.StdEncoding.EncodeToString(b)` (`""` when empty).
- `KindFloat64(f)`:
  - If `math.IsNaN(f)` OR `math.IsInf(f, 0)` OR `(f == 0 && math.Signbit(f))` (`-0.0`): encode as `{"$float":"<base64>"}` where `<base64>` is `base64.StdEncoding.EncodeToString` over the 8-byte little-endian IEEE 754 `math.Float64bits(f)`.
  - Otherwise (finite normal, finite subnormal, `+0.0`): encode as a standard JSON number using `strconv.FormatFloat(f, 'g', -1, 64)` (shortest round-trip decimal representation, matching `serde_json` `float_roundtrip`).
- `KindArray(arr)` → JSON array `[elem0, elem1, ...]`. Note: a nil `[]Value` encodes as `[]`, NOT `null`.
- `KindObject(obj)` → JSON object `{k0: v0, ...}` with keys emitted in lexicographical UTF-8 byte order (matching Rust `BTreeMap<String, Value>`).
  - **Outbound Object Key Validation** (matching `convex-rs/sync_types/src/identifier.rs` `check_valid_field_name`):
    - Must NOT start with `'$'` (reserved for Convex special encodings).
    - Length MUST be `<= 1024` bytes.
    - Every byte MUST be printable non-control ASCII (`0x20 <= b && b <= 0x7E`, i.e., `b < 0x80` and not ASCII control `0x00..=0x1F` or `0x7F`).
    - Reject invalid keys with an explicit error before sending on the wire.

### 2.3 Wire JSON Decoding Rules (Inbound)

Decode using `json.NewDecoder` with `UseNumber()` so arbitrary numbers are parsed via `strconv.ParseFloat(..., 64)` (rejecting out-of-range overflow or malformed numbers rather than silent `int64` coercion) and trailing garbage tokens after the root value are rejected:

- `null` → `KindNull`
- `bool` → `KindBoolean`
- `string` → `KindString`
- `json.Number`:
  - Parse via `strconv.ParseFloat(numStr, 64)`. If error, reject as invalid/unrepresentable number.
  - Produces `KindFloat64(f)`. (Note: Convex wire JSON encodes all `Int64`s as `{"$integer": ...}`, never bare JSON numbers.)
- JSON array → `KindArray` (recursive)
- JSON object:
  - Note: reject duplicate keys in a JSON object OR document standard Go map last-wins? Wait: `serde_json` overwrites or preserves; checking key count after map build matches `convex-rs` `Map<String, Value>`:
  - If `len(obj) == 1`:
    - Key `"$bytes"`: value MUST be JSON string; decode via `base64.StdEncoding.DecodeString` → `KindBytes`. Any non-string or invalid base64 MUST fail decoding.
    - Key `"$integer"`: value MUST be JSON string; decode base64, require **exact length == 8 bytes** → `KindInt64(int64(binary.LittleEndian.Uint64(b)))`.
    - Key `"$float"`: value MUST be JSON string; decode base64, require **exact length == 8 bytes** → `f := math.Float64frombits(binary.LittleEndian.Uint64(b))`. Validate `f` is strictly non-regular: MUST be `math.IsNaN(f) || math.IsInf(f, 0) || (f == 0 && math.Signbit(f))`. If `f` is `+0.0`, finite normal, or finite subnormal, FAIL decoding (`"Float64 should be encoded as a JSON number"`, matching `convex-rs/src/value/json/mod.rs:89-93`).
    - Key `"$set"` or `"$map"`: FAIL decoding with explicit error (`"unsupported legacy Convex Set/Map type"`), matching `convex-rs`.
    - Any other single key: decode recursively as `KindObject` (even if the key starts with `'$'`, matching `convex-rs` `_ => ...`).
  - If `len(obj) != 1`: decode all entries recursively as `KindObject` (`len == 0` produces empty object).

### 2.4 Total Equality & Ordering (`Value.Equal`)

Matching `convex-rs/src/value/sorting.rs`:

- Different `Kind`s are never equal (e.g., `Int64(1)` != `Float64(1.0)`).
- `KindFloat64` equality uses IEEE 754 `total_cmp` semantics (bit-level total order):
  - `-0.0` is NOT equal to `+0.0` (`math.Float64bits(-0.0) != math.Float64bits(+0.0)`).
  - `NaN` IS equal to `NaN` (specifically, canonicalize or compare via IEEE `totalCmp` so two identical `NaN` bit patterns — or two quiet `NaN`s? In Rust `f64::total_cmp` compares sign + bit representation: two `NaN`s with identical payload & sign are equal, and all non-NaN values compare cleanly without breaking reflexivity!). Wait: if a query consistently returns `NaN` across two transitions, JavaScript produces canonical NaN bit patterns, so IEEE bit equality/total order prevents infinite false diffs when `old == new` fails under standard Go `f == f` (`NaN != NaN`). Document exact IEEE `totalOrder` comparison helper (`totalCmpFloat64(a, b float64) int`) matching Rust's `f64::total_cmp`.
- `KindBytes`: `bytes.Equal(a, b)`.
- `KindArray`: equal length and pairwise `Value.Equal`.
- `KindObject`: equal length, identical key set, pairwise `Value.Equal`.

### 2.5 Go Ergonomic Arguments (`Args`) & Result Unmarshaling

- `type Args map[string]any` (and `NewArgs` / `ArgsFromValues(map[string]Value)`):
  - Accepted Go types in `Args` conversion to `Value`:
    - `Value`: used directly
    - `nil`: `Null()`
    - `bool`: `Bool(v)`
    - `string`: `String(v)`
    - `[]byte`: `Bytes(v)`
    - `float64`: `Float64(v)`
    - `float32`: `Float64(float64(v))`
    - `int`, `int8`, `int16`, `int32`: converted to `Float64(float64(v))` — matching JS `number` — ONLY IF exact in IEEE 754 (`v >= -(1<<53)+1 && v <= (1<<53)-1`, or for 64-bit `int` check `abs(v) <= (1<<53)-1`, failing with explicit precision error if `|v| >= 1<<53` so 64-bit integers never silently corrupt!).
    - **Strict `int64` safety**: Bare `int64` in `Args` is **rejected with an error** instructing callers to pass `convex.Int64(v)` (for Convex `v.int64()` / `$integer`) or `float64(v)` / `int` (for Convex `v.number()`). Rationale: in Go `int64` is ambiguous between JS `number` (`v.number()`) and Convex `Int64` (`v.int64()`), and silently encoding `int64` as either breaks schema validation in the other half of cases! (This is an explicit safety improvement over `convex-elixir`'s integer-to-float coercion; `int` fits common Go literals like `Args{"limit": 10}` while `convex.Int64(id)` explicitly opts into `$integer`).
    - `[]any`, `[]Value`, `[]string`, `[]float64`, `[]int`, `[]bool`: recursively converted to `Array`.
    - `map[string]any`, `map[string]Value`, `Args`: recursively converted to `Object` (and validated for field name rules).
    - Any unsupported Go type (functions, channels, structs without `Value` conversion, non-string-key maps, `uint64`) returns a descriptive error immediately in the caller goroutine before touching the state machine.
- `func DecodeValue(v Value, dst any) error` (or `Value.Unmarshal(dst any) error`):
  - Decodes a `Value` into Go target pointers (`*T`, structs via `json` tags or `convex` struct fields, primitives, `[]byte`, `*Value`, `any`), preserving `Int64` -> `int64`, `Float64` -> `float64` (failing cleanly if `NaN`/`±Inf` into non-float), `Bytes` -> `[]byte`.

## 3. Timestamp Encoding & Bounds

- `type Timestamp uint64`
- Valid range: `0 <= ts <= math.MaxInt64` (`0x7FFFFFFFFFFFFFFF`). Any decoded or constructed timestamp `> math.MaxInt64` MUST fail validation (`"timestamp overflow i64"`), matching `convex-rs/sync_types/src/timestamp.rs`.
- **Two distinct wire encodings** (verified directly in `convex-backend/crates/convex/sync_types/src/types/json.rs`):
  - **8-byte little-endian base64 string**: used for `StateVersion.ts`, `Connect.maxObservedTimestamp`, and `MutationResponse.ts`. Decode requires exact 8-byte payload after base64 decode and `<= math.MaxInt64`.
  - **JSON integer (`int64`)**: used for `Transition.serverTs` (`optional int64`) and `Connect.clientTs` (`optional int64`). Never encode `serverTs` or `clientTs` as base64.

## 4. UDF Path Validation, Canonicalization & `QueryToken`

Matching `convex-rs/sync_types/src/{udf_path,module_path,path,identifier,function_name}.rs`:

- **Splitting**: Find the last `':'` in raw string `p`:
  - If `':'` is present: `moduleStr = p[:idx]`, `funcStr = p[idx+1:]` (both validated).
  - If `':'` is absent: `moduleStr = p`, `funcStr = nil` (defaults to `"default"` upon canonicalization).
- **Identifier (`funcStr`) Rules** (`checkValidIdentifier`):
  - Length: `1 <= len(s) <= 64`.
  - First byte: ASCII letter (`A-Z`, `a-z`) or `'_'`.
  - All bytes: ASCII alphanumeric (`A-Z`, `a-z`, `0-9`) or `'_'`.
  - Must contain at least one ASCII alphanumeric character (all-underscore identifiers like `"_"` or `"___"` are rejected).
- **Module Path (`moduleStr`) Rules**:
  - Must be non-empty and relative (reject leading `'/'`, backslash `'\\'`, empty segments `//`, `.` or `..` segments, or trailing `'/'`).
  - Split on `'/'` (POSIX forward slashes only — independent of host OS, fixing Rust's OS-dependent `PathBuf` quirk while enforcing identical POSIX validation).
  - If the final segment has an extension (contains `'.'`? Wait: inspect how Rust `Path::extension()` works: `"foo.bar.js"` has extension `"js"`, `"foo.ts"` has extension `"ts"`, `"."` / `".."` are invalid components, `".js"` has no stem? Wait: in Rust `PathBuf::from(".js").extension()` is `None` because leading dot is hidden file, then `canonicalize_path_buf` appends `.js` -> `.js.js`? Wait: in Rust `PathBuf::from("foo.bar").extension()` is `Some("bar")` -> rejected `"InvalidExtension"`, whereas `"foo/bar"` has `None` -> canonicalized `"foo/bar.js"`, and `"foo/bar.js"` has `Some("js")` -> kept as `"foo/bar.js"`! Let us match Rust's exact `extension()` semantics on the final segment: find last `'.'` at index `> 0`; if found, substring after last `'.'` MUST equal `"js"`, else reject with `InvalidExtension`; if not found (or `'.'` is at index 0), append `".js"` during canonicalization!).
  - After canonicalization, every segment MUST satisfy `checkValidPathComponent`:
    - `1 <= len(seg) <= 64`
    - Every byte in `[A-Za-z0-9_.]`
    - Contains at least one ASCII alphanumeric character (`A-Za-z0-9`).
- **Canonical Form**: `"<canonicalModulePath>:<funcName>"` (e.g., `"messages:list"` -> `"messages.js:list"`, `"messages"` -> `"messages.js:default"`, `"messages.js:list"` -> `"messages.js:list"`).
- **`QueryToken`**:
  - Uniquely identifies a `(canonicalUdfPath, canonicalArgs)` pair for local query deduplication.
  - Computed by deterministic JSON serialization of `{"args":[<encodedArgsObj>],"udfPath":"<canonicalUdfPath>"}` with object keys sorted at every nesting level and canonical `Value` encoding (`Int64(1)` and `Float64(1.0)` produce distinct `QueryToken`s!).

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
  - `maxObservedTimestamp` is omitted when unset.
  - `lastCloseReason` is always sent (`"InitialConnect"` initially).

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
        "udfPath": "messages:list",
        "args": [{"channel": "general"}]
      },
      {
        "type": "Remove",
        "queryId": 1
      }
    ]
  }
  ```
  - Note: in `Add`, `args` is **always** a 1-element JSON array wrapping the encoded argument object. Optional `journal` (`string`) and `componentPath` (`string`) are omitted when unset.

- **`Mutation`**:
  ```json
  {
    "type": "Mutation",
    "requestId": 0,
    "udfPath": "messages:send",
    "args": [{"body": "hello"}]
  }
  ```
  - Optional `componentPath` omitted when unset.

- **`Action`**:
  ```json
  {
    "type": "Action",
    "requestId": 1,
    "udfPath": "ai:generate",
    "args": [{"prompt": "hello"}]
  }
  ```
  - Optional `componentPath` omitted when unset.

- **`Authenticate`**:
  - User JWT:
    ```json
    {
      "type": "Authenticate",
      "baseVersion": 0,
      "tokenType": "User",
      "value": "<jwt>"
    }
    ```
  - Anonymous / Logout:
    ```json
    {
      "type": "Authenticate",
      "baseVersion": 1,
      "tokenType": "None"
    }
    ```
  - Admin (with optional impersonation):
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
  - **CRITICAL WIRE INVARIANT**: Verified in `get-convex/convex-backend/crates/convex/sync_types/src/types/json.rs` (`AuthenticationTokenJson::Admin`), `acting_as` uses snake_case on the wire (NOT `actingAs`; Rust struct had `#[serde(alias = "impersonating")]` with NO `rename_all = "camelCase"` on `AuthenticationTokenJson`). Outbound serialization MUST emit `"acting_as"` when `actingAs != nil` and omit it when `nil`. Test decoders may accept `"impersonating"` as an alias, never `"actingAs"`.

### 5.2 Server-to-Client Messages (`ServerMessage`)

- **`Transition`**:
  ```json
  {
    "type": "Transition",
    "startVersion": {"querySet": 0, "identity": 0, "ts": "AAAAAAAAAAA="},
    "endVersion":   {"querySet": 1, "identity": 0, "ts": "AQAAAAAAAAA="},
    "modifications": [
      {
        "type": "QueryUpdated",
        "queryId": 0,
        "value": {"ok": true},
        "logLines": ["log 1"],
        "journal": null
      },
      {
        "type": "QueryFailed",
        "queryId": 1,
        "errorMessage": "boom",
        "logLines": [],
        "journal": null,
        "errorData": {"code": "NOT_FOUND"}
      },
      {
        "type": "QueryRemoved",
        "queryId": 2
      }
    ],
    "clientClockSkew": 0,
    "serverTs": 1700000000000000000
  }
  ```
  - `serverTs` is decoded as optional `int64` (JSON number), validated in `[0, math.MaxInt64]` when present.
  - `QueryFailed.errorData` uses **3-state presence (`Optional[Value]`)**:
    - Key `"errorData"` absent → `Optional{Present: false}` → `FunctionError{Message: errorMessage}`
    - Key `"errorData"` present (even if JSON `null`!) → `Optional{Present: true, Value: decodedValue}` → `ConvexError{Message: errorMessage, Data: decodedValue}`.

- **`TransitionChunk`**:
  - Fields: `chunk` (`string`), `partNumber` (`uint32`), `totalParts` (`uint32`), `transitionId` (`string`).
  - Decodes cleanly in `internal/protocol`, then `sync.Core.ReceiveMessage` returns a protocol reconnect error (`"UnexpectedTransitionChunk"`), matching `convex-rs` (`TransitionChunk` is only enabled for npm clients).

- **`MutationResponse`**:
  - Fields: `requestId` (`uint32`), `success` (`bool`), `result` (`Value` when `success=true`, `string` when `success=false`), `ts` (optional base64 LE `u64` timestamp), `logLines` (`[]string`), `errorData` (`Optional[Value]`, valid when `success=false`).

- **`ActionResponse`**:
  - Fields: `requestId` (`uint32`), `success` (`bool`), `result` (`Value` when `success=true`, `string` when `success=false`), `logLines` (`[]string`), `errorData` (`Optional[Value]`, valid when `success=false`). Note: `ActionResponse` has NO `ts` field.

- **`AuthError`**:
  - Fields: `error` (`string`), `baseVersion` (`*uint32`), `authUpdateAttempted` (`*bool`). Triggers protocol reconnect.

- **`FatalError`**:
  - Fields: `error` (`string`). Triggers protocol reconnect.

- **`Ping`**:
  - Empty payload (`{"type":"Ping"}`). Keepalive; resets transport inactivity timer and produces no state change.

- **Unknown message / modification types or malformed payloads**:
  - Return structured decode error, causing connection tear-down and protocol reconnect with reason.

## 6. Pure State Machine (`internal/sync.Core`)

`sync.Core` has zero I/O, zero goroutines, and zero wall-clock calls. All transitions are deterministic functions of `(state, input)`.

### 6.1 Subscriptions & Local Query Deduplication

- `Subscribe(udfPath, canonicalArgs)`:
  - Validates and canonicalizes `udfPath`; computes `QueryToken`.
  - If `QueryToken` already exists in `querySet`: increments `numSubscribers` and `subscriptionIndex`; inserts `SubscriberID{QueryID, subscriptionIndex}` into `subscribers`; returns `{SubID, existingCachedResult}` with **no** outbound `ModifyQuerySet` message.
  - Otherwise: allocates monotonically increasing `queryID := nextQueryID; nextQueryID++`; increments `querySetVersion` (`base -> base+1`); records `LocalQuery`; inserts `SubscriberID{queryID, 0}`; enqueues `ModifyQuerySet{base, new, [Add{queryID, udfPath, args}]}`.
- `Unsubscribe(subID)`:
  - Unknown `subID` returns an explicit error (`ErrUnknownSubscriber`) — never panics in production code.
  - Removes `subID` from `subscribers`.
  - If `numSubscribers > 1`: decrements `numSubscribers` and returns with no outbound message.
  - If last subscriber (`numSubscribers == 1`): removes entry from `querySet`, `queryIDToToken`, `latestResults`, and `remoteQuerySet`; increments `querySetVersion`; enqueues `ModifyQuerySet{base, new, [Remove{queryID}]}`.

### 6.2 `Transition` Processing & Consistency

- Verify `msg.StartVersion == remoteVersion`; if not equal, return `ErrReconnect("StartVersionMismatch")`.
- Update `maxObservedTimestamp = max(maxObservedTimestamp, msg.EndVersion.TS)`.
- Apply `msg.Modifications` sequentially to `remoteQuerySet`:
  - `QueryUpdated`: log `logLines` via returned effects/callbacks; set `remoteQuerySet[queryID] = ValueResult(value)`.
  - `QueryFailed`: log `logLines`; set `remoteQuerySet[queryID]` to `*ConvexError` (if `errorData.Present`) or `*FunctionError` (if absent).
  - `QueryRemoved`: delete `queryID` from `remoteQuerySet`.
- Set `remoteVersion = msg.EndVersion`.
- Finalize any tracked requests whose commit timestamp `<= msg.EndVersion.TS` (see 6.3).
- Project `remoteQuerySet` onto currently active `queryIDToToken` keys (ignoring updates for queries already unsubscribed locally whose `Remove` is still in flight), compute changed queries against previous `latestResults` using `Value.Equal` (total IEEE equality), update `latestResults`, and emit:
  - Per-subscriber updates for `changedQueryIDs`.
  - Consistent `QueryResults` snapshot across ALL active subscribers (suitable for `WatchAll`).

### 6.3 `RequestManager` & Mutation/Transition Ordering

- Request IDs are session-scoped `uint32` (`nextRequestID++`) allocated monotonically and NEVER reset on reconnect.
- `PrepareMutation` / `PrepareAction` allocates `requestID`, records `Request{ID, Type, Status: Requested, Sent: false, Message}`, and enqueues the message.
- `MarkRequestSent(requestID)` sets `Sent = true`.
- `MutationResponse`:
  - Observe `msg.TS` into `maxObservedTimestamp` if non-nil.
  - Look up `requestID` in `ongoingRequests`:
    - Not found or already `Status == Completed`: ignore cleanly (expected on reconnect replay deduplication).
    - `request.Type != RequestMutation`: return `ErrReconnect("MismatchedRequestType")`.
  - Record `Value`, `TS`, `Status = Completed`.
  - If error result (`success == false`): remove from `ongoingRequests` and complete caller immediately.
  - If success (`success == true`): check `remoteVersion.TS >= msg.TS` (or `msg.TS == nil`):
    - **If reached** (handles server sending `Transition` before `MutationResponse`!): remove from `ongoingRequests` and complete caller immediately!
    - **If not yet reached**: keep in `ongoingRequests` until a `Transition` advances `remoteVersion.TS >= msg.TS` (guaranteeing that once `client.Mutation(...)` returns, all local subscriptions reflect at least that mutation's state!).
- `ActionResponse`:
  - Look up `requestID` (ignore if missing/completed; error if `Type != RequestAction`).
  - Complete caller immediately regardless of success or failure.

### 6.4 Reconnect Replay (`RebuildForReconnect(authDecision)`)

When reconnecting after transport close or protocol error:
1. Drain and discard any stale un-flushed outbox messages from the dead connection (their versions are obsolete).
2. Reset `remoteVersion = StateVersion{0, 0, 0}` and clear `remoteQuerySet` (Note: `latestResults` may either be cleared or preserved until first new Transition — matching `convex-rs`, keep `latestResults` for `GetQuery` / `Subscribe` initial value? Wait: let us check `convex-rs`! In `convex-rs`, `local_sync_state.latest_results.results` is NOT cleared on reconnect (`state.restart()` keeps `latest_results` while `remote_query_set = RemoteQuerySet::new()` and `optimistic_query_results` is NOT reset until first `Transition` replaces `self.query_results = server_query_results`, which preserves cached values across brief disconnects without flickering `nil`, whereas `convex-elixir` cleared `latest_results: %{}`! Specify explicitly: preserve `latest_results` across reconnect until first `Transition` computes the authoritative snapshot, matching `convex-rs`!).
3. Reset `identityVersion = 0`. If `authDecision` is `User` or `Admin`, enqueue `Authenticate{baseVersion: 0, token: authDecision}` and set `identityVersion = 1`. If `None`, emit NO `Authenticate` and leave `identityVersion = 0`.
4. Reset `querySetVersion = 0`. Collect all active `LocalQuery` entries sorted by `QueryID` ascending into `modifications` (`[]Add`). Enqueue `ModifyQuerySet{baseVersion: 0, newVersion: 1, modifications}` and set `querySetVersion = 1` (matching `convex-rs` `state.restart()` unconditionally emitting the initial `ModifyQuerySet{0 -> 1}` so server state version advances cleanly even with 0 queries!).
5. Call `RequestManager.Restart(authChangedAt)`:
   - Fail and remove any request where `request.ID < authChangedAt && request.Status != Completed` with error `"Authentication changed before the request completed"`.
   - Fail and remove any `Action` where `request.Sent == true` with error `"Connection lost while action was in flight"` (at-most-once guarantee for non-idempotent actions).
   - For all remaining ongoing requests (unsent `Action`s + all `Mutation`s including `Completed` ones awaiting a `Transition` at their `TS`), reset `Sent = false` and enqueue them in ascending `request.ID` order **strictly after** `Authenticate` and `ModifyQuerySet`.

## 7. Authentication, Acting-As Identity & Credential Redaction

### 7.1 `AuthToken` and `UserIdentity`

- `AuthToken` is an opaque value type constructed only via:
  - `UserToken(jwt string) (AuthToken, error)` (rejects empty `jwt`)
  - `AdminToken(deployKey string, actingAs *UserIdentity) (AuthToken, error)` (rejects empty `deployKey`)
  - `NoToken() AuthToken`
- `UserIdentity` is validated at construction (`NewUserIdentity(UserIdentityInput)`):
  - Must provide either non-empty `TokenIdentifier` OR both non-empty `Issuer` and `Subject`.
  - When `TokenIdentifier` is empty, normalize to `Issuer + "|" + Subject` (and always emit `tokenIdentifier` on wire).
  - Supports all 21 optional standard OpenID fields (`issuer`, `subject`, `name`, `givenName`, `familyName`, `nickname`, `preferredUsername`, `profileUrl`, `pictureUrl`, `websiteUrl`, `email`, `emailVerified`, `gender`, `birthday`, `timezone`, `language`, `phoneNumber`, `phoneNumberVerified`, `address`, `updatedAt`). Pointer fields omit `nil` and preserve `""` / `false`.
  - `CustomClaims map[string]any`: keys must be non-empty strings, values must convert to valid JSON, and keys MUST NOT collide with any of the 21 reserved camelCase wire field names (`tokenIdentifier`, `issuer`, `subject`, `name`, `givenName`, `familyName`, `nickname`, `preferredUsername`, `profileUrl`, `pictureUrl`, `websiteUrl`, `email`, `emailVerified`, `gender`, `birthday`, `timezone`, `language`, `phoneNumber`, `phoneNumberVerified`, `address`, `updatedAt`).
  - Flattened directly into the top level of the `acting_as` JSON object.

### 7.2 Authorization Barrier & Runtime Source Switching

- **Authorization Barrier**: Every new connection follows strict phase order: `Dial + Connect -> resolve desired auth (static or async AuthFetcher) -> emit Authenticate (if non-None) -> emit ModifyQuerySet + replayed requests -> mark Connected & release queued business calls`. No query, mutation, or action leaves before auth for that connection is resolved.
- **Fetcher `forceRefresh` Sequence**: Initial connection or runtime `SetAuthFetcher` calls `fetcher(ctx, false)`; every reconnect calls `fetcher(ctx, true)`.
- **Fetcher Failure / Panic Policy (Intentional Safety Divergence from `convex-rs`)**:
  - If `AuthFetcher` returns an error, panics (recovered), or returns an invalid `AuthToken`, the client logs a credential-free warning, **never reuses a stale/expired token** (`self.token`), continues that connection anonymously (`NoToken`), retains the fetcher, and calls `fetcher(ctx, true)` again on the next reconnect (matching `convex-elixir`).
- **Runtime `SetAuthFetcher` Safety**:
  - When replacing an authenticated static token (or active auth session) on a connected socket with a new `AuthFetcher`, the client FIRST emits `Authenticate(None)` at the current `identityVersion` (incrementing it and advancing `authChangedAt`), enters auth resolution (gating new business frames), and runs `fetcher(ctx, false)`. Thus a fetch failure cannot leave requests running under the previous credential.
- **Credential Redaction**:
  - `AuthToken` implements `fmt.Stringer`, `fmt.GoStringer`, and `slog.LogValuer` returning `<redacted>` for `credential` while preserving token kind (`User`/`Admin`/`None`) and `actingAs` metadata.
  - Errors, debug dumps, and `slog` messages must never format or log raw JWTs or deploy keys.
