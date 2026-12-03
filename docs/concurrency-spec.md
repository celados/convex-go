---
type: Spec
title: Concurrency, Lifecycle & Public Go API Specification
description: >
  Goroutine topology, pure Session reducer + thin effect loop, complete phase x event
  transition matrix, single FIFO events channel, unbuffered writeCh sent-tracking,
  non-blocking Close(), coalescing mailboxes, and public Go API surface for convex-go.
status: draft
version: 0.2
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T14:50:00Z
---

# Concurrency, Lifecycle & Public Go API Specification

This specification defines the concurrency model, synchronization invariants, complete `(phase × event)` transition matrix, backpressure behavior, shutdown semantics, and idiomatic Go API of `convex-go`.

## 1. Goroutine Topology, Hard Send Invariant & Thin Effect Loop

All protocol state, `connPhase`, `connID`, `authGen`, `authEpoch`, `authFence`, `replayBarrier`, `backoff` policy, and the single outbound queue live inside the pure synchronous reducer `internal/sync.Session`. The `loop` goroutine inside `Client` is a thin, non-blocking effect runner owning timers, channels, mailboxes, and waiter maps:

- **`loop` goroutine (1 per `Client`)**:
  - **Lifetime**: Spawned by `NewClient(deploymentURL, opts...)`; exits solely on `Client.Close()` (via `rootCtx` cancellation). `NewClient` has no `ctx` parameter so caller construction timeouts can never accidentally kill a background client.
  - **Shutdown Rule (H1)**: Upon exit, `loop` closes `c.loopDone`. `loop` NEVER calls `internalWG.Wait()`.
  - **Hard Non-Blocking Invariant**: `loop` MUST NEVER block on network I/O, `AuthFetcher` callbacks, `time.Sleep`, `internalWG.Wait()`, or subscriber mailbox reads.

- **Single FIFO `events` Channel & Hard Send Invariant (H1, M3)**:
  - All internal transport events (`evConnected`, `evConnFailed`, `evServerMessage`, `evReadExited`, `evWriteExited`) and `evAuthFetched` flow into `loop` through **one FIFO buffered channel `c.events`** (buffered e.g. `256`). Using a single FIFO channel guarantees `evConnected` is strictly processed before any `evServerMessage` or `evReadExited` from that connection.
  - **Hard Send Invariant**: Every non-`loop` goroutine sending onto `c.events` MUST guard the send with `select`:
    ```go
    select {
    case c.events <- ev:
    case <-c.loopDone:
        return
    }
    ```
    Thus no pump goroutine can ever deadlock against `Client.Close()` while `loop` is shutting down.

- **`dialAndReadPump` goroutine (at most 1 per active `connID`)**:
  - Tracked by `c.internalWG` (`Add(1)` before spawn, `defer c.internalWG.Done()`), bound to `connCtx`.
  - Dials WebSocket with `dialer.Dial(connCtx, ...)` (setting `SetReadLimit(cfg.MaxMessageBytes)` and writing `Connect` using `connCtx`).
  - On dial/handshake failure: sends `evConnFailed{connID, reason}` via guarded send and exits.
  - On success: creates unbuffered `writeCh := make(chan *outboundFrame)`, spawns `writePump` (`c.internalWG.Add(1)` before returning `evConnected`), sends `evConnected{connID, conn, writeCh, deprecationWarnings}` via guarded send, and loops calling `conn.ReadMessage(connCtx)`. Each decoded frame is sent as `evServerMessage{connID, msg}` via guarded send; on read error/EOF, sends `evReadExited{connID, reason}` and exits.

- **`writePump` goroutine (paired 1:1 with connected `connID`)**:
  - Tracked by `c.internalWG`, bound to `connCtx`.
  - Reads `*outboundFrame` from unbuffered `writeCh` until `writeCh` closes or `<-connCtx.Done()`.
  - For each received frame:
    1. Immediately sets `frame.attempted.Store(true)` **before** invoking `conn.WriteMessage(connCtx, frame.msg)`.
    2. Calls `conn.WriteMessage(connCtx, frame.msg)` (using `connCtx` only; never per-frame timeout contexts).
    3. On write error: sends `evWriteExited{connID, err}` via guarded send and exits.
    4. On clean close (`writeCh` closed or `connCtx.Done()` between writes): sends `evWriteExited{connID, nil}` via guarded send and exits.

- **`authFetcher` goroutine (on-demand per `(connID, authGen)`)**:
  - **Excluded from `c.internalWG` (H1)**: Because `AuthFetcher` executes arbitrary user code (which might ignore `ctx` or even call `c.Close()`), `authFetcher` goroutines are **NOT** added to `c.internalWG`. Instead, they receive a `fetchCtx` canceled on `Close()`, reconnect, or auth-source change, run inside `defer recover()`, and send `evAuthFetched{connID, authGen, outcome}` via the `<-c.loopDone` guarded select. `Client.Close()` guarantees zero leaked internal goroutines; user callbacks must honor `ctx` to exit promptly.

## 2. Closed Connection Phase Machine (`connPhase`) & Transition Matrix

`internal/sync.Session` owns `phase connPhase` as a closed 6-state enum:
`PhaseDialing`, `PhaseResolvingAuth`, `PhaseConnected`, `PhaseDrainingOldConn`, `PhaseBackoffWait`, `PhaseClosed`.

### 2.1 Complete `(phase × event)` Behavior Specification (M3)

- **`PhaseDialing`** (`ConnectionState = StateConnecting`, `dialTimer` armed to `dialTimeout`):
  - `evConnected{connID}` (matching current `connID`): stop `dialTimer`; advance into `PhaseResolvingAuth`, start `authFetch` (if fetcher) or resolve static token immediately (`Replay`). Note: `lastServerResponse` is initialized at `evConnected`, and inactivity timer runs.
  - `evConnFailed{connID}` or `evDialTimeout{connID}`: stop `dialTimer`; transition directly to `PhaseBackoffWait` (no active `writePump`/`readPump` to drain); compute backoff delay and arm `backoffTimer`.
  - `cmdSubscribe` / `cmdUnsubscribe` / `cmdMutation` / `cmdAction`: mutate `Core` state immediately; queued business messages stay in `Session` outbox until `Replay` regenerates canonical session messages after auth resolves.
  - `cmdSetAuth` / `cmdSetAdminAuth` / `cmdSetAuthFetcher`: atomically replace desired auth source, increment `authEpoch`, clear `latestResults`, fail incomplete requests from prior `authEpoch` (with `ErrAuthChangedBeforeSend`), emit `AuthState`. Remain in `PhaseDialing`.
  - `cmdClose`: cancel `connCtx`, transition to `PhaseClosed`.

- **`PhaseResolvingAuth`** (`ConnectionState = StateConnecting`, `authFetchTimer` armed to `authFetchTimeout`, `inactivityTimer` active):
  - `evAuthFetched{connID, authGen, token}` (matching current `(connID, authGen)`):
    - Stop `authFetchTimer`.
    - If fetch succeeded with valid token:
      - If recovering from prior anonymous fallback, increment `authEpoch` and clear `latestResults`.
      - If `needsInitialReplay` is true: call `Core.Replay(token, authEpoch)`, set `replayBarrier`, transition to `PhaseConnected` (`StateConnected`), emit `ConnectionEvent`.
      - If `needsInitialReplay` is false (runtime `SetAuthFetcher` on an already-connected socket): call `Core.ResolveAuth(token)` (inserts `Authenticate(token)` at `authFence` and lowers fence), transition to `PhaseConnected` (`StateConnected`).
    - If fetch failed / panicked / timed out / invalid token:
      - Log credential-free diagnostic (`%T` error type only), increment `authEpoch`, clear `latestResults`, set `AuthState = AuthStateFailed`, resolve as `NoToken`.
      - If `needsInitialReplay`: call `Core.Replay(NoToken, authEpoch)` (which fails any stale-`authEpoch` incomplete requests with `ErrAuthChangedBeforeSend` — NEVER replaying User A's requests anonymously!), transition to `PhaseConnected`.
      - If `!needsInitialReplay`: call `Core.ResolveAuth(NoToken)` (which lowers `authFence` keeping `Authenticate(None)` already emitted on entry), fail any incomplete requests queued before `authEpoch`, transition to `PhaseConnected`.
  - `evAuthFetchTimeout{connID, authGen}` (matching current `(connID, authGen)`): cancel `fetchCtx` and execute the exact fetch-failure path above (`NoToken`, `authEpoch++`, `AuthStateFailed`).
  - `cmdSetAuth` / `cmdSetAdminAuth` (during `PhaseResolvingAuth`):
    - Cancel `fetchCtx`, increment `authGen` and `authEpoch`, clear `latestResults`, replace desired auth source.
    - If `needsInitialReplay`: fail prior-epoch incomplete requests and resolve immediately via `Core.Replay(newToken, authEpoch)` -> `PhaseConnected`.
    - If `!needsInitialReplay`: fail prior-epoch incomplete requests and call `Core.ResolveAuth(newToken)` -> `PhaseConnected`.
  - `cmdSetAuthFetcher` (during `PhaseResolvingAuth`):
    - Cancel old `fetchCtx`, increment `authGen` and `authEpoch`, clear `latestResults`, replace fetcher, fail prior-epoch incomplete requests. Notice: if `!needsInitialReplay`, `Authenticate(None)` was ALREADY emitted on entering `PhaseResolvingAuth` and `authFence` is already up, so no duplicate `Authenticate(None)` is needed! Start new `authFetcher(ctx, false)` and reset `authFetchTimer`.
  - `cmdSubscribe` / `cmdUnsubscribe` / `cmdMutation` / `cmdAction`:
    - Mutate `Core` immediately; any generated outbound frames are appended behind `authFence` (if `!needsInitialReplay`) or buffered until `Replay` (if `needsInitialReplay`). Never dispatched before auth resolves.
  - `evServerMessage` (`Ping` updates `lastServerResponse`; `AuthError` / `FatalError` / unexpected `Transition` before replay triggers teardown into `PhaseDrainingOldConn`).
  - `evReadExited` / `evWriteExited` / `evInactivityTimeout`: enter `PhaseDrainingOldConn`.
  - `cmdClose`: cancel `connCtx` & `fetchCtx`, close transport, enter `PhaseClosed`.

- **`PhaseConnected`** (`ConnectionState = StateConnected`, `inactivityTimer` active):
  - `Ready` frames (`Core.NextReady()`) are handed to unbuffered `c.writeCh` via `loop`'s `select`.
  - `evServerMessage`: feed `Core.ReceiveMessage`. Reset `lastServerResponse`; reset `backoff` ONLY when `msg` is a `Transition` advancing `remoteVersion` past `replayBarrier`. On `AuthError` / `FatalError` / `StartVersionMismatch` / `UnexpectedTransitionChunk`, enter `PhaseDrainingOldConn` (preserving `AuthError` counter & `AuthStateFailed`).
  - `cmdSetAuth` / `cmdSetAdminAuth`: increment `authEpoch`, clear `latestResults`, enqueue `Authenticate` into `Core` single FIFO outbox, reset `consecutiveAuthErrors`. Stay in `PhaseConnected` (and on reconnect `authEpoch` mismatch fails prior-epoch incomplete requests).
  - `cmdSetAuthFetcher`: increment `authGen` and `authEpoch`, clear `latestResults`, reset `consecutiveAuthErrors`, replace source with fetcher; call `Core.BeginAuthResolution(revoke: activeToken != NoToken)` (which appends `Authenticate(None)` if active token was non-None and raises `authFence` behind it); transition to `PhaseResolvingAuth` (`StateConnecting`, `needsInitialReplay = false`), arm `authFetchTimer`, and spawn `authFetcher(ctx, false)`.
  - `evReadExited` / `evWriteExited` / `evInactivityTimeout`: enter `PhaseDrainingOldConn`.
  - `cmdClose`: cancel `connCtx`, close transport, enter `PhaseClosed`.

- **`PhaseDrainingOldConn`** (`ConnectionState = StateConnecting`):
  - Entered immediately on any teardown from `PhaseResolvingAuth` or `PhaseConnected`.
  - Action on entry: store `lastCloseReason`; set `state = StateConnecting`; cancel `connCtx`, cancel `fetchCtx`, call `conn.CloseNow()`, close `c.writeCh` once; mark whichever of `readActive`/`writeActive` remain true.
  - Any subsequent `evServerMessage` or `evAuthFetched` arriving for the draining connection is ignored.
  - `cmdSubscribe` / `cmdUnsubscribe` / `cmdMutation` / `cmdAction` / `cmdSetAuth*`: update `Core`/desired auth immediately (messages stay pending until next `Replay`).
  - Wait non-blockingly for both `!readActive && !writeActive` via `evReadExited{connID}` and `evWriteExited{connID}`:
    - Once both have exited (establishing strict happens-before with `writePump`): scan `pendingFrames` for `frame.attempted.Load() == true`, collect `sentRequestIDs`, and immediately call `Core.OnDisconnect(sentRequestIDs)` (which fails in-flight `Action`s and stale-epoch requests **immediately** without waiting for backoff or next dial!).
    - Increment `connID++`.
    - Compute `delay := backoff.Fail()` and arm `backoffTimer`; transition to `PhaseBackoffWait`.
  - `cmdClose`: transition to `PhaseClosed` (external `Client.Close()` waits `<-c.loopDone` then `c.internalWG.Wait()`).

- **`PhaseBackoffWait`** (`ConnectionState = StateConnecting`, `backoffTimer` armed):
  - `evBackoffFired`: increment `connectionCount`, spawn new `dialAndReadPump` with `connID`, `connCtx`, `maxObservedTimestamp`, `lastCloseReason`, arm `dialTimer`; transition to `PhaseDialing`.
  - `cmdSubscribe` / `cmdUnsubscribe` / `cmdMutation` / `cmdAction` / `cmdSetAuth*`: update `Core` / desired auth / `authEpoch` immediately while timer runs.
  - `cmdClose`: stop `backoffTimer`, transition to `PhaseClosed`.

- **`PhaseClosed`** (terminal state):
  - Cancel `rootCtx`, `connCtx`, `fetchCtx`; call `conn.CloseNow()` if any; close `writeCh` if open; fail all waiters with `ErrClientClosed`; close all subscription/watch mailboxes with `ErrClientClosed`; exit `loop` (defer `close(c.loopDone)`).

## 3. Unbuffered `writeCh` Handoff & Eliminating `attempted` TOCTOU (M1)

1. `c.writeCh` is strictly **unbuffered** (`make(chan *outboundFrame)`).
2. In `PhaseConnected`, `loop` peeks `frame, ok := c.session.NextReady()`. Only when `ok` is true does `loop` enable `case c.writeCh <- frame:` in `select`.
3. When `c.writeCh <- frame` succeeds:
   - `c.session.PopReady()` removes the frame from the reducer queue; if `frame.requestID != nil`, `frame` is appended to `c.pendingFrames`.
   - From this instant, the frame is **non-cancelable**: caller `ctx.Done()` removes only the waiter notification target (`waiters[id]`), never touching `RequestManager` or `pendingFrames`.
4. Only requests still inside `c.session`'s queue (not yet handed over `writeCh`) can be canceled and purged when `cmdCancelWaiter` arrives.
5. `frame.attempted.Load()` is ONLY read by `loop` after `writePump` sends `evWriteExited{connID}`, guaranteeing a formal memory-model happens-before edge with `frame.attempted.Store(true)`.

## 4. Latest-Value Coalescing Mailbox (`mailbox[T]`)

Used by `Subscription`, `WatchAllSubscription`, and `ConnectionStateWatch`:

```go
type mailbox[T any] struct {
    mu       sync.Mutex
    latest   T
    hasValue bool
    closed   bool
    closeErr error
    notify   chan struct{} // cap 1, never closed
    done     chan struct{} // closed once under mu on Close
}
```

- **`Publish(v T)`**: Under `mu`, if `closed` return immediately; else set `latest = v`, `hasValue = true`. Unlock and execute `select { case m.notify <- struct{}{}: default: }`.
- **`Close(err error)`**: Under `mu`, if `closed` return immediately; set `closed = true`, `closeErr = err`, close `m.done`.
- **`Next(ctx context.Context) (T, error)`**:
  1. If `ctx.Err() != nil`, return `zero, ctx.Err()`.
  2. Lock `mu`: if `closed`, unlock and return `zero, closeErr`; if `hasValue`, take `v := latest`, clear `hasValue = false` and zero out `latest`, unlock and return `v, nil`; unlock.
  3. Wait in `select` on `<-ctx.Done()`, `<-m.done`, or `<-m.notify` (looping to step 2 on `m.notify`).
- Checking `closed` before `hasValue` makes `sub.Close()` / `client.Close()` immediately deterministic.

## 5. Caller Cancellation, `Close()` & Error Separation (Choice G)

- **`Subscription.Next(ctx) (FunctionResult, error)`**:
  - Returns `(FunctionResult, nil)` whenever the Convex query yields a value OR a Convex UDF error (`*FunctionError` / `*ConvexError` inside `FunctionResult`, accessed via `res.Value()`, `res.Err()`, or `res.Unwrap() (Value, error)`).
  - Returns `(FunctionResult{}, err)` ONLY when `ctx` cancels (`ctx.Err()`), `sub.Close()` was called (`ErrSubscriptionClosed`), or `client.Close()` was called (`ErrClientClosed`).
  - Thus standard Go loops checking `if err != nil` never terminate on transient query errors while keeping the reactive subscription open.
- **`Query(ctx, name, args)`**: Calls `Subscribe` + `defer sub.Close()` and awaits one `sub.Next(ctx)`, returning `res.Unwrap()` (or transport/ctx error).
- **`Mutation(ctx, ...)` & `Action(ctx, ...)`**: Synchronous input validation (`UdfPath` + `Args`); registers waiter in `loop`; if `ctx.Done()` fires before reply, sends `cmdCancelWaiter{requestID}` (guarded by `<-c.loopDone`) and returns `ctx.Err()`.
- **`Client.Close()`**: Idempotent (`sync.Once`), cancels `rootCtx`, waits `<-c.loopDone`, then calls `c.internalWG.Wait()`, returning `nil`. Guarantees zero leaked internal goroutines upon return.

## 6. Inactivity Heartbeat, Timeouts & Exponential Backoff

- **Timeouts**:
  - `dialTimeout` default `15s` (`WithDialTimeout`).
  - `authFetchTimeout` default `15s` (`WithAuthFetchTimeout`).
  - `inactivityCheckInterval` default `5s` (`WithInactivityCheck`).
  - `inactivityTimeout` default `30s` (`WithInactivityTimeout`): resets `lastServerResponse` on every valid incoming WS frame (including `Ping`). Timeout triggers `"InactiveServer"` teardown into `PhaseDrainingOldConn`.
- **Exponential Backoff (H6)**:
  - `initialBackoff` default `100ms`, `maxBackoff` default `15s` (`WithBackoff`), with injected RNG source (`func() float64`) for deterministic `synctest` verification.
  - `Fail()` caps shift exponent to avoid overflow, increments `failures`, returns `jitter * min(initial * 2^failures, max)`.
  - **`Reset()` Rule**: `backoff.Reset()` and `consecutiveAuthErrors = 0` run ONLY when `phase == PhaseConnected` and a `Transition` advances `remoteVersion` past `replayBarrier`. `AuthError`, `FatalError`, and `Ping` NEVER reset backoff.

## 7. Public Go API Surface (`package convex`)

```go
// Client lifecycle
func NewClient(deploymentURL string, opts ...Option) (*Client, error)
func (c *Client) Close() error

// Function execution
func (c *Client) Query(ctx context.Context, name string, args Args) (Value, error)
func (c *Client) Mutation(ctx context.Context, name string, args Args) (Value, error)
func (c *Client) Action(ctx context.Context, name string, args Args) (Value, error)

// Reactive subscriptions
type FunctionResult struct { ... }
func (r FunctionResult) IsOK() bool
func (r FunctionResult) Value() Value
func (r FunctionResult) Err() error
func (r FunctionResult) Unwrap() (Value, error)

func (c *Client) Subscribe(ctx context.Context, name string, args Args) (*Subscription, error)
func (s *Subscription) ID() SubscriberID
func (s *Subscription) Next(ctx context.Context) (FunctionResult, error)
func (s *Subscription) Close() error

// Consistent multi-query view
func (c *Client) WatchAll(ctx context.Context) (*WatchAllSubscription, error)
func (w *WatchAllSubscription) Next(ctx context.Context) (QueryResults, error)
func (w *WatchAllSubscription) Close() error

type QueryResults struct { ... }
func (qr QueryResults) Get(id SubscriberID) (FunctionResult, bool)
func (qr QueryResults) Len() int
func (qr QueryResults) IDs() []SubscriberID

// Connection & Auth state observation
type ConnectionState int
const (
    StateConnecting ConnectionState = iota
    StateConnected
)
type AuthState int
const (
    AuthStateNone AuthState = iota
    AuthStateAuthenticated
    AuthStateFailed
)
type ConnectionEvent struct {
    State     ConnectionState
    Epoch     uint64
    AuthState AuthState
}

func (c *Client) ConnectionState(ctx context.Context) (ConnectionState, error)
func (c *Client) AuthState(ctx context.Context) (AuthState, error)
func (c *Client) WatchConnectionState(ctx context.Context) (*ConnectionStateWatch, error)
func (w *ConnectionStateWatch) Next(ctx context.Context) (ConnectionEvent, error)
func (w *ConnectionStateWatch) Close() error

// Authentication
type AuthFetcher func(ctx context.Context, forceRefresh bool) (AuthToken, error)
func (c *Client) SetAuth(ctx context.Context, token string) error      // empty string clears auth
func (c *Client) ClearAuth(ctx context.Context) error
func (c *Client) SetAdminAuth(ctx context.Context, deployKey string, actingAs *UserIdentity) error
func (c *Client) SetAuthFetcher(ctx context.Context, fetcher AuthFetcher) error // nil clears auth

// Options
func WithAuth(token AuthToken) Option
func WithAuthFetcher(fetcher AuthFetcher) Option
func WithClientID(clientID string) Option
func WithLogger(logger *slog.Logger) Option
func WithMaxMessageBytes(n int64) Option
func WithDialTimeout(d time.Duration) Option
func WithAuthFetchTimeout(d time.Duration) Option
func WithInactivityCheck(d time.Duration) Option
func WithInactivityTimeout(d time.Duration) Option
func WithBackoff(initial, max time.Duration) Option

// Errors
var (
    ErrClientClosed           = errors.New("convex: client closed")
    ErrSubscriptionClosed     = errors.New("convex: subscription closed")
    ErrInvalidConfig          = errors.New("convex: invalid configuration")
    ErrAuthFailed             = errors.New("convex: authentication failed")
    ErrAuthChanged            = errors.New("convex: authentication changed before request completed")
    ErrAuthChangedBeforeSend  = errors.New("convex: authentication changed before request was sent")
)
type FunctionError struct { Message string }
type ConvexError struct { Message string; Data Value }
type AuthChangedError struct { Err error } // Unwrap() returns ErrAuthChanged or ErrAuthChangedBeforeSend
```

- **Option Validation Rules**:
  - `WithAuth` and `WithAuthFetcher` are mutually exclusive (`ErrInvalidConfig`).
  - `WithDialTimeout`, `WithAuthFetchTimeout`, `WithInactivityCheck`, `WithInactivityTimeout` must be `> 0`, with `inactivityCheck <= inactivityTimeout`.
  - `WithBackoff(initial, max)` requires `initial > 0 && max >= initial`.
  - `WithMaxMessageBytes(n)` requires `n > 0 || n == -1`.
  - Invalid `AuthToken` or empty `clientID` returns `ErrInvalidConfig`.
