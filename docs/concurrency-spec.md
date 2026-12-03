---
type: Spec
title: Concurrency, Lifecycle & Public Go API Specification
description: >
  Goroutine topology, single-owner actor loop, closed connection phase state machine,
  non-blocking outbox & writePump sent-tracking, coalescing mailboxes, context cancellation,
  and public Go API surface for convex-go.
status: draft
version: 0.1
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T14:30:00Z
---

# Concurrency, Lifecycle & Public Go API Specification

This specification defines the concurrency model, synchronization invariants, backpressure behavior, shutdown semantics, and idiomatic Go API of `convex-go`.

## 1. Goroutine Topology & Single-Owner Invariant

The client eliminates mutex-spaghetti and lock-inversion deadlocks by strictly isolating all protocol state to **one owner goroutine (`loop`)** and communicating with I/O pumps over typed channels:

- **`loop` goroutine (1 per `Client`)**:
  - **Lifetime**: Started in `NewClient`; exits only on `Client.Close()` (or root context? Note: `NewClient(ctx, ...)` uses `ctx` ONLY for initial readiness/construction if desired OR does `Client` outlive the dial `ctx`? Specify clearly: `NewClient(ctx, url, opts...)` creates an independent internal `rootCtx, cancelRoot` canceled by `Client.Close()`, and `ctx` passed to `NewClient` bounds initial setup / optional `WithWaitConnected` if ever added, NOT the long-lived background worker — wait: check standard Go practice! In Go, passing a 5s timeout `ctx` to `NewClient(ctx, url)` is common, so binding the client's lifetime to `ctx` would unexpectedly kill the client after 5s! Therefore `NewClient(ctx, ...)` MUST validate config synchronously (or respect `ctx` only if waiting, returning quickly after spawning `loop`), while `Client` lifetime is owned explicitly by `Client.Close()` via `rootCtx, cancelRoot`!).
  - **Owned State (no locks needed inside `loop`)**: `sync.Core`, `phase connPhase`, `connID uint64`, `authGen uint64`, `authSource`, `desiredAuthResolved`, `backoff`, `outbox []*outboundFrame`, `pendingFrames []*outboundFrame` (frames handed to active `writePump` for `attempted` scan on disconnect), `waiters map[uint32]requestWaiter`, `subs map[SubscriberID]*Subscription`, `watchAlls map[uint64]*WatchAllSubscription`, `connWatches map[uint64]*ConnectionStateWatch`, `lastServerResp`, `inactivityTimer`, `backoffTimer`, `activeTransportConn`.
  - **Hard Invariant**: `loop` MUST NEVER block on network I/O, user `AuthFetcher` callbacks, `time.Sleep`, or slow subscriber reads.

- **`connPump` / `dialAndReadPump` goroutine (at most 1 active connection generation)**:
  - **Lifetime**: Created per connection attempt (`connCtx, cancelConn`), tracked by `client.wg`, tagged with `connID`.
  - **Responsibilities**:
    1. Calls `transport.Dial(connCtx, wsURL, headers, maxObservedTimestamp, lastCloseReason, connectionCount, sessionID)`.
    2. On dial failure or `Connect` write failure: sends `evConnFailed{connID, err}` to `loop` and exits.
    3. On dial + `Connect` success: sends `evConnected{connID, conn, warnings}` and spawns paired `writePump(connCtx, connID, conn, writeCh)` (also tracked by `client.wg`), then enters `conn.ReadMessage(connCtx)` loop sending `evServerMessage{connID, msg}` until EOF/error, at which point it sends `evReadExited{connID, err}` and exits.

- **`writePump` goroutine (paired 1:1 with a connected `conn`)**:
  - **Lifetime**: Bound to `connCtx`, tracked by `client.wg`, tagged with `connID`.
  - **Responsibilities**: Loops reading `*outboundFrame` from `writeCh` (or `<-connCtx.Done()`). For each frame:
    1. Immediately executes `frame.attempted.Store(true)` **before** calling `conn.WriteMessage(connCtx, frame.msg)`.
    2. Calls `conn.WriteMessage(connCtx, frame.msg)`.
    3. If `WriteMessage` returns an error (other than pure pre-write cancellation? Wait: because `attempted.Store(true)` already ran before `WriteMessage`, any write failure — including mid-write or context-cancel race during write — conservatively counts as attempted, matching `convex-rs` `mark_request_sent` contract), sends `evWriteExited{connID, err}` and exits.
    4. When `writeCh` is closed or `connCtx.Done()` fires while idle between frames, sends `evWriteExited{connID, nil}` and exits.

- **`authFetcher` goroutine (at most 1 current `(connID, authGen)`)**:
  - **Lifetime**: Spawned on demand when `authSource` is dynamic fetcher; bound to `fetchCtx` (canceled on `Close()`, reconnect, or `SetAuth*` source replacement); tracked by `client.wg`.
  - **Responsibilities**: Calls user `fetcher(fetchCtx, forceRefresh)` inside `defer recover()` panic handler, normalizes errors/panics/invalid tokens to an explicit failure outcome, and sends `evAuthFetched{connID, authGen, result}` back to `loop`.

## 2. Closed Connection Phase State Machine (`connPhase`)

Inside `loop`, connection lifecycle is an explicit closed enum (Architecture Lens P1):

- **`PhaseDialing`**:
  - `dialAndReadPump` is dialing WS and sending `Connect`.
  - Public `ConnectionState()` = `StateConnecting`.
  - `outbox`: new business calls are queued in `sync.Core` / `outbox`, NOT dispatched (`writeCh` is `nil`).
  - Exits to: `PhaseResolvingAuth` (on `evConnected`), `PhaseDrainingOldConn` / `PhaseBackoffWait` (on `evConnFailed`), `PhaseClosed` (on `Close()`).

- **`PhaseResolvingAuth`**:
  - Transport is connected; waiting for static auth decision or `evAuthFetched{connID, authGen}` before releasing business traffic.
  - Public `ConnectionState()` = `StateConnecting`.
  - **Auth Barrier**: While in `PhaseResolvingAuth`, `writePump` is ONLY allowed to receive `Authenticate` frames (never `ModifyQuerySet`, `Mutation`, or `Action`).
  - Once auth resolves:
    1. Either enqueue `Authenticate` (if non-None) OR note anonymous auth.
    2. If entering from initial/reconnect handshake: build replay (`RebuildForReconnect` / flush initial `ModifyQuerySet` + pending requests) strictly after `Authenticate`.
    3. If entering from runtime `SetAuthFetcher` while already connected: `Authenticate(None)` was emitted on entry to `PhaseResolvingAuth`; upon fetch completion, emit new `Authenticate` (if non-None) and flush queued business frames.
    4. Transition to `PhaseConnected` and emit `StateConnected`.
  - Exits to: `PhaseConnected`, `PhaseDrainingOldConn` (on transport failure / protocol error / `AuthError`), `PhaseClosed`.

- **`PhaseConnected`**:
  - Auth barrier passed; `writeCh` is active whenever `len(outbox) > 0`.
  - Public `ConnectionState()` = `StateConnected`.
  - Runtime `SetAuth` / `SetAdminAuth` emits `Authenticate` immediately inline and advances `authChangedAt` while remaining `PhaseConnected`.
  - Runtime `SetAuthFetcher`: atomically replaces auth source, emits `Authenticate(None)` (if previous active token was non-None, or unconditionally? Specify: if previous active token != `NoToken`, emit `Authenticate(None)` and increment `identityVersion` & `authChangedAt`), transitions to `PhaseResolvingAuth` (`StateConnecting`) to fetch `forceRefresh=false`, ensuring no business call rides the revoked credential!
  - Exits to: `PhaseResolvingAuth` (on runtime `SetAuthFetcher`), `PhaseDrainingOldConn` (on `evReadExited`, `evWriteExited`, inactivity timeout, or `sync.Core` `ErrReconnect`), `PhaseClosed`.

- **`PhaseDrainingOldConn`**:
  - Entered whenever an active connection must be torn down before scheduling backoff/reconnect.
  - Immediately cancels `connCtx`, calls `conn.CloseNow()` (non-blocking force close of underlying socket so any blocked `Read` or `Write` unblocks immediately!), emits `StateConnecting`, and increments `connID++` **only when entering backoff/new dial** OR tracks `drainingConnID` vs wait flags `readExited && writeExited`!
  - **Critical ordering detail**: Let us make draining crisp and race-free:
    - Maintain per-connection flags `readActive bool`, `writeActive bool` inside `loop`.
    - When tearing down `c.connID`, `loop` sets `c.phase = PhaseDrainingOldConn`, captures `pendingReason`, cancels `connCtx`, calls `conn.CloseNow()`, closes `writeCh` (so `writePump` exits if idle), and continues processing `Close()`, API calls, and `evReadExited`/`evWriteExited` for `c.connID` without blocking.
    - Any `evServerMessage{connID == c.connID}` arriving during `PhaseDrainingOldConn` is discarded (stale messages after `AuthError`/disconnect MUST NOT touch `sync.Core`).
    - The moment `!readActive && !writeActive`:
      1. Scan `c.pendingFrames` (frames handed to that connection's `writePump`): for every frame with `frame.attempted.Load() == true` that carries a `Mutation`/`Action` `requestID`, call `core.MarkRequestSent(requestID)`. Clear `c.pendingFrames`.
      2. Drop any unhanded frames remaining in `c.outbox` (since `RebuildForReconnect` will rebuild the canonical reconnect outbox cleanly).
      3. Transition to `PhaseBackoffWait`, compute `delay := c.backoff.Fail()`, start `backoffTimer` (unless `delay == 0`).

- **`PhaseBackoffWait`**:
  - Public `ConnectionState()` = `StateConnecting`.
  - Waits for `backoffTimer` firing (non-blocking inside `loop`'s `select`), while still serving API calls (`Subscribe`, `Unsubscribe`, `Mutation`, `Action`, `SetAuth*`, `Close()`).
  - Note on `backoffTimer` reset vs `Close()`: stop timer properly on exit.
  - When `backoffTimer` fires:
    - If `authSource` is static: call `core.RebuildForReconnect(staticToken)` immediately OR defer `RebuildForReconnect` until `PhaseResolvingAuth` resolves after dial?
    - **CRITICAL DESIGN INSIGHT**: If `authSource` is a dynamic `AuthFetcher` (which may call `SetAuth` or wait for network connectivity on `forceRefresh=true`, like in `convex-rs` `test_auth_callback_waiting_on_the_connection_doesnt_deadlock`!), `AuthFetcher` MUST run AFTER dialing (during `PhaseResolvingAuth` after `Connect`), NOT before dialing! Wait: check `convex-rs` test line 177: in `convex-rs`, the callback waits for `reconnected.notified()` which fires AFTER `server.accept()`! So running `AuthFetcher` in `PhaseResolvingAuth` (after `Dial` + `Connect` succeeds) guarantees that a callback waiting on network readiness after reconnect never deadlocks `Dial`! And `core.RebuildForReconnect(authDecision)` runs right when auth resolves in `PhaseResolvingAuth` (Wait: what about `maxObservedTimestamp` needed by `Connect`? `core.MaxObservedTimestamp()` is read right before dialing, while `core.RebuildForReconnect` runs once `authDecision` resolves — or `RequestManager.Restart` fails expired actions at drain/reconnect time? Let us verify what happens if a caller calls `Unsubscribe` or `Mutation` during `PhaseBackoffWait` or `PhaseDialing`: those operations update `sync.Core` immediately, and if `RebuildForReconnect` runs at `PhaseResolvingAuth` completion, any subscription/mutation added during backoff/dialing is cleanly included in `ModifyQuerySet{0->1}` and `ongoingRequests`, AND `c.outbox` is populated once with exact versions! Let's verify this invariant carefully in Section 3!).

- **`PhaseClosed`**:
  - Terminal state entered on `Client.Close()`. All waiters fail with `ErrClientClosed`; all mailboxes close with `ErrClientClosed`; `loop` drains `wg.Wait()` and exits.

## 3. Non-Blocking Outbox Handoff & `RebuildForReconnect` Timing

Let us trace every edge case of outbox queueing and reconnect timing to verify zero gaps:

1. During `PhaseDialing` or `PhaseResolvingAuth` or `PhaseBackoffWait` or `PhaseDrainingOldConn`:
   - `Subscribe`, `Unsubscribe`, `Mutation`, `Action`, `SetAuth*` update `sync.Core` state immediately (registering waiters, allocating `requestID`, updating `LocalQuery` / `authChangedAt`), **except** `sync.Core` outbox messages created before `PhaseResolvingAuth` completes on a fresh/reconnected socket do NOT go into `writeCh` yet.
   - Instead, when `PhaseResolvingAuth` resolves on connection `connID`:
     - If this connection has NOT yet sent its initial session state (`needsInitialReplay == true`):
       - Call `core.RebuildForReconnect(resolvedToken)` -> produces `[Authenticate?, ModifyQuerySet(0->1), ongoingMutations/UnsentActions...]`.
       - Replace `c.outbox` with these freshly built frames and transition to `PhaseConnected`.
     - If this connection was ALREADY past initial replay (`needsInitialReplay == false`, i.e., runtime `SetAuthFetcher` swap on an existing connection):
       - Call `core.SetAuth(resolvedToken)` -> appends `Authenticate` to `c.outbox`? Wait: any `Subscribe`/`Mutation`/`Action` calls that arrived WHILE `SetAuthFetcher` was awaiting `evAuthFetched` were ALREADY appended to `core.outbox`! We only need `Authenticate(resolvedToken)` to go **in front of** any business frames queued after the fetcher started!
       - Make this structurally clean: during `PhaseResolvingAuth` after runtime `SetAuthFetcher`, keep business calls buffered in `core` (or `c.deferredOutbox`) until `Authenticate(resolvedToken)` is pushed first, OR enqueue `Authenticate(resolvedToken)` into `c.outbox` ahead of `c.deferredBizFrames`! Even simpler and impossible to misorder:
         - Whenever `core` produces messages while `c.phase != PhaseConnected`:
           - For initial connect / reconnect (`needsInitialReplay == true`), `core.RebuildForReconnect(resolvedToken)` drains/discards all pre-replay `core.outbox` messages and regenerates the canonical snapshot (`Authenticate?` + `ModifyQuerySet(0->1)` + `ongoingRequests`), so zero ordering bug is possible!
           - For runtime `SetAuthFetcher` (`needsInitialReplay == false`), `loop` does NOT drain `core` business messages to `c.outbox` while in `PhaseResolvingAuth`: it holds incoming `Subscribe`/`Unsubscribe`/`Mutation`/`Action` requests in `core.outbox` (or only emits `Authenticate(None)` directly via `c.writePriority(authNoneMsg)`), and when `evAuthFetched` completes, calls `core.SetAuth(resolvedToken)` and **prepends** that `Authenticate` before draining `core.outbox` into `c.outbox`!
         - Result: `Authenticate` is **mathematically guaranteed** to precede every business frame under both initial connect, reconnect, and runtime fetcher swap.

2. Inside `PhaseConnected`:
   - In `loop`'s `select`:
     - Prepare `var ch chan<- *outboundFrame; var next *outboundFrame`
     - Only if `c.phase == PhaseConnected && len(c.outbox) > 0`: `ch = c.writeCh; next = c.outbox[0]`
     - In `select`:
       - `case ch <- next`: pop `c.outbox[0]`, append `next` to `c.pendingFrames` (only needed if `next.requestID != nil`, so memory is bounded to at most in-flight requests!).
   - Because `writePump` reads from `writeCh` ONLY when not currently blocked in `WriteMessage`, `ch <- next` has zero lock-holding and only happens when `writePump` is ready for the next frame. If `writePump` IS stuck in `WriteMessage` on a dead TCP half-open socket, `c.outbox` buffers in `loop` without blocking `loop` from firing `inactivityTimer`, handling `Client.Close()`, or canceling `connCtx`!
   - Bounded pending list: `pendingFrames` only retains frames with `requestID != nil` whose request is still in `RequestManager`; or cleared completely whenever the connection drains.

## 4. Latest-Value Coalescing Mailbox (`mailbox[T]`)

Used by `Subscription`, `WatchAllSubscription`, and `ConnectionStateWatch` to guarantee slow consumers NEVER stall `loop` and never suffer missed wakeups or unbounded channel growth:

```go
type mailbox[T any] struct {
    mu       sync.Mutex
    latest   T
    hasValue bool
    closed   bool
    closeErr error
    notify   chan struct{} // buffered(1), signals new value available
    done     chan struct{} // closed once under sync.Once / mu on Close
}
```

- **`Publish(v T)`**:
  - Locks `mu`: if `closed`, unlocks and returns immediately. Otherwise sets `latest = v`, `hasValue = true`, unlocks.
  - Non-blocking signal: `select { case m.notify <- struct{}{}: default: }`. Never closes `notify` (eliminating send-on-closed-channel panic!).
- **`Close(err error)`**:
  - Locks `mu`: if already `closed`, unlocks and returns. Sets `closed = true`, `closeErr = err`, closes `m.done`, unlocks.
- **`Next(ctx context.Context) (T, error)`**:
  - **Ordering contract on `Close()`**:
    1. First check `if ctx.Err() != nil { return zero, ctx.Err() }` (respect caller cancellation immediately if already canceled).
    2. Lock `mu`:
       - If `hasValue` is true: consume `v := latest; hasValue = false; var zero T; latest = zero` (prevents retaining large old payloads), unlock, return `v, nil`. (Wait: what if `closed` is ALSO true, e.g., server sent final value then client closed? If `closed` is true due to `Client.Close()` or `sub.Close()`, callers expect `ErrClientClosed` / `ErrSubscriptionClosed` rather than stale unread values, OR drain? Specify explicitly: if `closed`, return `zero, closeErr` immediately so `Close()` is deterministic; otherwise if `hasValue`, consume and return `v, nil`!).
       - Unlock `mu`.
    3. `select`:
       - `case <-ctx.Done()`: return `zero, ctx.Err()`
       - `case <-m.done`: lock `mu`, read `closeErr`, unlock, return `zero, closeErr`
       - `case <-m.notify`: loop back to step 2 (re-checks `closed`, then `hasValue`).
- **Proof of No Lost Wakeup**:
  - Suppose `Next` checks `hasValue == false` and unlocks `mu` right before `Publish` runs. `Publish` sets `hasValue = true` and sends to `notify` (cap 1). `Next` enters `select`, immediately receives from `notify`, loops back, reads `hasValue == true`!
  - Suppose `Publish` fills `notify` (already len 1) and updates `latest` again. `Next` consumes `notify`, reads the newer `latest`, clears `hasValue = false`. If another `Publish` happens while `Next` was reading `notify`, `Next` checks `hasValue` under `mu` BEFORE sleeping on `select`, or `Publish` sets `notify` again. No wakeup can ever be lost.

## 5. Caller Context Cancellation & Lifecycle Rules

- **`Query(ctx, name, args)`**:
  - Calls `Subscribe(ctx, name, args)` with `defer sub.Close()` and waits for one `sub.Next(ctx)` result.
  - If the first `FunctionResult` is an error (`*ConvexError` or `*FunctionError`), returns `(Value{}, err)` cleanly.
- **`Mutation(ctx, name, args)` & `Action(ctx, name, args)`**:
  - Validated (`UdfPath` + `Args`) synchronously in caller goroutine before sending command to `loop`.
  - Sends command with `replyCh := make(chan requestOutcome, 1)` to `loop` selecting on `<-ctx.Done()` and `<-c.done`.
  - Once accepted by `loop`, waits on `<-replyCh` vs `<-ctx.Done()`.
  - If `<-ctx.Done()` fires before `replyCh`: asynchronously posts non-blocking/context-guarded `cmdCancelWaiter{requestID}` (or passes `waiterCtx`? Better: send `cmdCancelWaiter{requestID}` selecting on `<-c.done` only — `loop` never blocks so command send completes promptly as long as `loop` is alive) and returns `ctx.Err()`.
  - **Canceled Request Policy**:
    - Dropping the waiter inside `loop` frees caller memory.
    - If an `Action` has NOT yet been handed to `writePump` (`!attempted`) when `cmdCancelWaiter` arrives, `loop` cancels and removes it from `RequestManager` & `outbox` so it won't needlessly run remotely.
    - If a `Mutation` or already-attempted `Action` has already been dispatched, it continues cleanly in `RequestManager` (or if caller canceled an unstarted Mutation? Dropping unattempted Mutation is also safe and prevents surprise side effects after caller timeout! Specify: **any request still unattempted in `outbox` when its sole waiter cancels via `ctx.Done()` is removed before dispatch; once attempted on the wire, `Mutation` stays tracked through completion while `Action` obeys normal reconnect rules**).
- **`Client.Close()`**:
  - Protected by `sync.Once`, safe for concurrent calls, idempotent, returns `nil` (or waits for `wg.Wait()`).
  - Closes `rootCtx` (`cancelRoot()`), triggers `loop` to tear down active connection (`conn.CloseNow()`), fails all pending waiters with `ErrClientClosed`, closes all active subscriptions and watchers with `ErrClientClosed`, and waits `c.wg.Wait()` before returning so **zero background goroutines remain leaked** after `Close()` returns!

## 6. Inactivity Heartbeat & Exponential Backoff

- **Inactivity Check**:
  - `loop` runs a single `inactivityTimer` (or ticker) checking every `inactivityCheckInterval` (default `5s`).
  - `lastServerResponse` is initialized at dial completion (`evConnected`) and updated on **every** message or transport heartbeat (`evServerMessage`, including `Ping`, and optional WS ping/pong callback if supported).
  - If `now.Sub(lastServerResponse) > inactivityTimeout` (default `30s`) while `phase == PhaseConnected || phase == PhaseResolvingAuth`: trigger reconnect with reason `"InactiveServer"`.
- **Exponential Backoff**:
  - `initialBackoff` default `100ms`, `maxBackoff` default `15s`.
  - `Fail()` computes `min(initial * 2^failures, max)` (capping shift so large `failures` never overflows `time.Duration`), increments `failures`, and multiplies by `jitter` in `[0.0, 1.0)` (`math/rand/v2.Float64()`).
  - `Reset()` sets `failures = 0` when receiving the first valid server text message on a connection (matching `convex-rs`), or on reaching `PhaseConnected`? Wait: matching `convex-rs`, reset on any received `ServerMessage` (valid frame from server proves server communication succeeded).

## 7. Public Go API Surface (`package convex`)

```go
// Client management
func NewClient(ctx context.Context, deploymentURL string, opts ...Option) (*Client, error)
func (c *Client) Close() error

// Function execution
func (c *Client) Query(ctx context.Context, name string, args Args) (Value, error)
func (c *Client) Mutation(ctx context.Context, name string, args Args) (Value, error)
func (c *Client) Action(ctx context.Context, name string, args Args) (Value, error)

// Reactive subscriptions
func (c *Client) Subscribe(ctx context.Context, name string, args Args) (*Subscription, error)
func (s *Subscription) ID() SubscriberID
func (s *Subscription) Next(ctx context.Context) (Value, error)
func (s *Subscription) Close() error

// Consistent multi-query view
func (c *Client) WatchAll(ctx context.Context) (*WatchAllSubscription, error)
func (w *WatchAllSubscription) Next(ctx context.Context) (QueryResults, error)
func (w *WatchAllSubscription) Close() error

type QueryResults struct { ... }
func (qr QueryResults) Get(id SubscriberID) (Value, error, bool) // ok=false if no result yet; err!=nil if query failed
func (qr QueryResults) Len() int
func (qr QueryResults) IDs() []SubscriberID

// Connection state observation
type ConnectionState int
const (
    StateConnecting ConnectionState = iota
    StateConnected
)
func (c *Client) ConnectionState(ctx context.Context) (ConnectionState, error)
func (c *Client) WatchConnectionState(ctx context.Context) (*ConnectionStateWatch, error)
func (w *ConnectionStateWatch) Next(ctx context.Context) (ConnectionState, error)
func (w *ConnectionStateWatch) Close() error

// Authentication
type AuthFetcher func(ctx context.Context, forceRefresh bool) (AuthToken, error)
func (c *Client) SetAuth(ctx context.Context, token string) error      // empty string clears auth (NoToken)
func (c *Client) ClearAuth(ctx context.Context) error
func (c *Client) SetAdminAuth(ctx context.Context, deployKey string, actingAs *UserIdentity) error
func (c *Client) SetAuthFetcher(ctx context.Context, fetcher AuthFetcher) error // nil clears auth

// Options
func WithAuth(token AuthToken) Option
func WithAuthFetcher(fetcher AuthFetcher) Option
func WithClientID(clientID string) Option
func WithLogger(logger *slog.Logger) Option
func WithInactivityCheck(d time.Duration) Option
func WithInactivityTimeout(d time.Duration) Option
func WithBackoff(initial, max time.Duration) Option

// Errors
var (
    ErrClientClosed       = errors.New("convex: client closed")
    ErrSubscriptionClosed = errors.New("convex: subscription closed")
    ErrInvalidConfig      = errors.New("convex: invalid configuration")
)
type FunctionError struct { Message string }
type ConvexError struct { Message string; Data Value }
```

- **Option Validation Rules**:
  - `WithAuth` and `WithAuthFetcher` are mutually exclusive (`ErrInvalidConfig`).
  - `WithInactivityCheck` / `WithInactivityTimeout` must be `> 0` and `inactivityCheck <= inactivityTimeout`.
  - `WithBackoff(initial, max)` requires `initial > 0 && max >= initial`.
  - Passing `nil` `AuthToken` / invalid `AuthToken` or empty `clientID` returns `ErrInvalidConfig`.
  - Note on `WithTransport`: internal test hook (`internal/transport`) injected cleanly without polluting exported `convex` package surface (tests inside `package convex` or `internal/testutil` helper hook).
