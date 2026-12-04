---
type: Spec
title: Concurrency, Lifecycle & Public Go API Specification
description: >
  Goroutine topology, pure Session reducer with orthogonal authResolution inside
  PhaseConnected, complete (phase x event) transition matrix, single FIFO events channel,
  unbuffered writeCh handoff, non-blocking Close(), coalescing mailboxes, and Go API surface.
status: accepted
version: 0.3
generated:
  by: antigravity/gemini-pro-orchestrator-neon
  at: 2026-12-03T15:00:00Z
---

# Concurrency, Lifecycle & Public Go API Specification

This specification defines the concurrency model, synchronization invariants, complete `(phase × event)` transition matrix, backpressure behavior, shutdown semantics, and idiomatic Go API of `convex-go`.

## 1. Goroutine Topology, Hard Send Invariant & Thin Effect Loop

All protocol state, `connPhase`, orthogonal `authResolution`, `connID`, `authGen`, `authEpoch`, `authFence`, `syncBarrier`, `backoff` state, and the single outbound queue live inside the pure synchronous reducer `internal/sync.Session`. The `loop` goroutine inside `Client` is a thin, non-blocking effect runner owning timers, channels, mailboxes, and waiter maps:

- **`loop` goroutine (1 per `Client`)**:
  - **Lifetime**: Spawned by `NewClient(deploymentURL, opts...)`; exits solely on `Client.Close()` canceling `rootCtx` (single unified shutdown trigger).
  - **Shutdown Rule (H1)**: Upon exit, `loop` closes `c.loopDone`. `loop` NEVER calls `internalWG.Wait()`.
  - **Hard Non-Blocking Invariant**: `loop` MUST NEVER block on network I/O, `AuthFetcher` callbacks, `time.Sleep`, `internalWG.Wait()`, or subscriber mailbox reads.

- **Single FIFO `events` Channel & Hard Send Invariant (H1, M3)**:
  - All internal transport events (`evConnected`, `evConnFailed`, `evServerMessage`, `evReadExited`, `evWriteExited`) and `evAuthFetched` flow into `loop` through **one FIFO buffered channel `c.events`** (`cap 256`). Using a single FIFO channel guarantees `evConnected` is strictly processed before any `evServerMessage` or `evReadExited` from that connection.
  - **Hard Send Invariant**: Every non-`loop` goroutine sending onto `c.events` MUST guard the send with `select`:
    ```go
    select {
    case c.events <- ev:
    case <-c.loopDone:
        return
    }
    ```

- **`dialAndReadPump` goroutine (spawned per `connID`)**:
  - Tracked by `c.internalWG` (`Add(1)` before spawn, `defer c.internalWG.Done()`), bound to `connCtx`.
  - **Spawning Rule (N5)**: `connID` is allocated at dial spawn (`NewClient` and `evBackoffFired`), NEVER at drain completion.
  - Calls `dialer.Dial(connCtx, ...)` (applying `SetReadLimit(cfg.MaxMessageBytes)` and writing `Connect` with `connCtx`).
  - **Late-Dial Check (N5)**: Immediately after `Dial` returns, checks `if connCtx.Err() != nil`: if canceled, calls `conn.CloseNow()` and exits without spawning `writePump` or sending `evConnected`.
  - On dial failure: sends `evConnFailed{connID, reason}` via guarded send and exits.
  - On success: creates unbuffered `writeCh := make(chan *outboundFrame)`, spawns `writePump` (`c.internalWG.Add(1)` before sending `evConnected`), sends `evConnected{connID, conn, writeCh, warnings}` via guarded send, and loops calling `conn.ReadMessage(connCtx)`. Each decoded frame is sent as `evServerMessage{connID, msg}`; on error/EOF, sends `evReadExited{connID, reason}` and exits.

- **`writePump` goroutine (paired 1:1 with connected `connID`)**:
  - Tracked by `c.internalWG`, bound to `connCtx`.
  - Loops reading `*outboundFrame` from unbuffered `writeCh` until `writeCh` closes or `<-connCtx.Done()`.
  - Calls `conn.WriteMessage(connCtx, frame.msg)` (using `connCtx` only).
  - On error: sends `evWriteExited{connID, err}` via guarded send and exits.
  - On clean close (`writeCh` closed or `connCtx.Done()` between writes): sends `evWriteExited{connID, nil}` via guarded send and exits.

- **`authFetcher` goroutine (on-demand per `(connID, authGen)`)**:
  - **Excluded from `c.internalWG` (H1)**: Because `AuthFetcher` executes arbitrary user code (which might ignore `ctx` or call `c.Close()`), `authFetcher` goroutines are NOT added to `c.internalWG`. They receive a `fetchCtx` canceled on `rootCtx.Done()`, reconnect, or auth-source change, run inside `defer recover()`, and send `evAuthFetched{connID, authGen, outcome}` via the `<-c.loopDone` guarded select.

## 2. Transport `connPhase` & Orthogonal `authResolution` State Machine (N1, N4, N5)

Transport `connPhase` is a closed 6-state enum:
`PhaseDialing`, `PhaseHandshaking`, `PhaseConnected`, `PhaseDraining`, `PhaseBackoff`, `PhaseClosed`.

Inside `PhaseConnected`, orthogonal substate `authResolution` is a closed 3-state enum:
`AuthResolved`, `AuthResolving(gen)`, `AuthRetrying(gen)`.

### 2.1 Complete `(phase × event)` Transition Matrix

- **`PhaseDialing`** (`ConnectionState = StateConnecting`, `dialTimer` armed):
  - `evConnected{connID}` (matching current `connID`): stop `dialTimer`, set `readActive=true`, `writeActive=true`, initialize `lastServerResponse`, arm `inactivityTimer`:
    - If auth source is static/none: call `Core.Replay(staticToken, authEpoch)`, transition to `PhaseConnected` (`authResolution = AuthResolved`, `StateConnected`), emit `ConnectionEvent`.
    - If auth source is dynamic `AuthFetcher`: transition to `PhaseHandshaking`, arm `authFetchTimer`, emit `EffStartAuthFetch(connID, authGen, forceRefresh: connectionCount > 0 || forceNextAuthRefresh)`.
  - `evConnected{connID}` (stale `connID != current`, N5): emit `EffCloseStaleConn{conn, writeCh}` immediately.
  - `evDialTimeout{connID}` or `evConnFailed{connID}` (matching `connID`): stop `dialTimer`, emit `EffCancelConn(connID)` (canceling `connCtx`), compute `delay := backoff.Fail()`, arm `backoffTimer`, transition to `PhaseBackoff`.
  - `cmdSubscribe` / `cmdUnsubscribe` / `cmdMutation` / `cmdAction`: mutate `Core` domain state ONLY (zero outbox frames generated outside `PhaseConnected`, N6).
  - `cmdSetAuth` / `cmdSetAdminAuth` / `cmdSetAuthFetcher`: increment `authEpoch`, clear `latestResults`, replace desired auth source, fail incomplete requests from prior `authEpoch` (`ErrAuthChangedBeforeSend`), emit `AuthState`. Stay in `PhaseDialing`.
  - `cmdRefreshAuth` (dynamic `AuthFetcher` only): set `forceNextAuthRefresh = true` so the initial dial (`connectionCount == 0`) forces a token refresh on connect.
  - `cmdReconnect`: stop `dialTimer`, cancel `connID`, reset transport backoff, increment `connID`, and immediately dial a fresh connection.
  - `rootCtx.Done()`: transition to `PhaseClosed`.

- **`PhaseHandshaking`** (`ConnectionState = StateConnecting`, `authFetchTimer` + `inactivityTimer` active):
  - `evAuthFetched{connID, authGen}` (matching current `(connID, authGen)`) or `evAuthFetchTimeout`:
    - Stop `authFetchTimer`.
    - On valid token: clear any anonymous-phase `latestResults` if coming from `AuthRetrying`; call `Core.Replay(token, authEpoch)`, reset `authBackoff`; transition to `PhaseConnected` (`authResolution = AuthResolved`, `StateConnected`), emit `ConnectionEvent`.
    - On fetch error/timeout/panic/invalid token: log `%T` only, keep `authEpoch` unchanged, clear `latestResults`, emit `AuthStateFailed`, call `Core.Replay(NoToken, authEpoch)`, **raise `authFence` strictly after `ModifyQuerySet{0->1}` and BEFORE replayed requests** (failing fenced requests with `ErrAuthFailed` only if `authRetryCount >= authRetryBudget`), arm `authRetryTimer` using independent `authBackoff.Fail()`, transition to `PhaseConnected` (`authResolution = AuthRetrying`, `StateConnected`), emit `ConnectionEvent`.
  - `cmdSetAuth` / `cmdSetAdminAuth`: cancel `fetchCtx`, stop `authFetchTimer`, increment `authGen` & `authEpoch`, clear `latestResults`, replace source, call `Core.Replay(newToken, authEpoch)`, transition to `PhaseConnected` (`AuthResolved`, `StateConnected`).
  - `cmdSetAuthFetcher`: cancel old `fetchCtx`, increment `authGen` & `authEpoch`, clear `latestResults`, replace fetcher, fail prior-epoch incomplete requests (`ErrAuthChangedBeforeSend`), restart `authFetchTimer` and `EffStartAuthFetch(connID, authGen, false)`.
  - `cmdSubscribe` / `cmdUnsubscribe` / `cmdMutation` / `cmdAction`: mutate `Core` domain state ONLY (zero outbox frames, N6).
  - `cmdRefreshAuth` (dynamic `AuthFetcher` only): increment `authGen++`, restart `authFetchTimer`, emit `EffStartAuthFetch(connID, authGen, forceRefresh: true)`.
  - `cmdReconnect`: set `immediateReconnect = true`, reset transport backoff, enter `PhaseDraining`.
  - `evServerMessage`: `Ping` resets `lastServerResponse`; `AuthError` / `FatalError` / unexpected `Transition` enters `PhaseDraining`.
  - `evReadExited` / `evWriteExited` / `evInactivityTimeout`: enter `PhaseDraining`.
  - `rootCtx.Done()`: transition to `PhaseClosed`.

- **`PhaseConnected`** (`ConnectionState = StateConnected`, `inactivityTimer` active; `authResolution` ∈ `{AuthResolved, AuthResolving, AuthRetrying}`):
  - `Ready` frames (`Core.NextReady()`, stopping strictly at `authFence` when `authResolution != AuthResolved`) flow across unbuffered `writeCh` to `writePump`.
  - `evServerMessage` (processed uniformly across ALL three `authResolution` substates! N1):
    - `Transition`: update `remoteVersion`, `remoteQuerySet`, `maxObservedTimestamp`. Once past `syncBarrier`, publish updates, finalize eligible `Mutation`s, and arm `backoffResetTimer` (`1s` stability window, N8).
    - `MutationResponse` / `ActionResponse` / `Ping`: handled normally in `Core` (keeping A's in-flight requests running cleanly during `AuthResolving`!).
    - `AuthError` / `FatalError` / `StartVersionMismatch` / `UnexpectedTransitionChunk`: enter `PhaseDraining` (incrementing `consecutiveAuthErrors` on `AuthError`; if static auth reaches `>= 3`, fail pending requests with `ErrAuthFailed`).
  - `cmdSetAuth` / `cmdSetAdminAuth`: cancel `fetchCtx`/timers if resolving/retrying; increment `authGen` & `authEpoch`, clear `latestResults`, reset `consecutiveAuthErrors`, replace source; fail post-fence `!everAttempted` prior-epoch requests (`ErrAuthChangedBeforeSend`, physically purged from outbox + `RequestManager`, N2); if `authResolution != AuthResolved`, call `Core.ResolveAuth(newToken)` and set `AuthResolved`, else enqueue `Authenticate(newToken)` directly (elevating `syncBarrier.identity`). Stay `PhaseConnected`.
  - `cmdSetAuthFetcher`: increment `authGen` & `authEpoch`, clear `latestResults`, reset `consecutiveAuthErrors`, replace source; fail post-fence `!everAttempted` prior-epoch requests; if `authResolution == AuthResolved`, call `Core.BeginAuthResolution(revoke: activeToken != NoToken)` (appending `Authenticate(None)` if active token was non-None, elevating `syncBarrier.identity`, and raising `authFence`); set `authResolution = AuthResolving`, arm `authFetchTimer`, emit `EffStartAuthFetch(connID, authGen, false)`. (Invariant: whenever `authResolution != AuthResolved` in `PhaseConnected`, `authFence` is always raised; thus `AuthResolving` and `AuthRetrying` already have `authFence` up and never emit duplicate `Authenticate(None)`.) Stay `PhaseConnected` (`StateConnected`, no fake disconnect event!).
  - `cmdRefreshAuth` (dynamic `AuthFetcher` only; no-op when static/none): stop `authRetryTimer`, increment `authGen++`, arm `authFetchTimer`, emit `EffStartAuthFetch(connID, authGen, forceRefresh: true)`. If `authResolution == AuthResolved`, set internal `inBandRefreshing = true` (leaving `authResolution == AuthResolved` and no `authFence` so cache and in-flight requests remain active; note sending `Authenticate` still elevates `syncBarrier.identity` until acknowledged by `Transition`).
  - `evAuthFetched` / `evAuthFetchTimeout` (matching `(connID, authGen)` in `PhaseConnected` when `authResolution != AuthResolved` or `inBandRefreshing`):
    - On valid token (in-band `AuthResolved` path): if identity kind or Admin `actingAs` changed, advance `authEpoch++` and clear `latestResults`, otherwise preserve `authEpoch` and cached query results; enqueue `Authenticate(token)` when needed (elevating `syncBarrier.identity`), reset `authBackoff`, emit `ConnectionEvent`.
    - On valid token (`AuthResolving`/`AuthRetrying` fence path): clear `latestResults` if recovering from `AuthRetrying`; call `Core.ResolveAuth(token)` (inserts `Authenticate(token)` at `authFence`, elevates `syncBarrier.identity`, lowers `authFence`), set `AuthStateAuthenticated`, reset `authRetryCount` and `authBackoff`, set `authResolution = AuthResolved`.
    - On failure/timeout/panic/invalid token (in-band `AuthResolved` path): log `%T` only, keep `authResolution == AuthResolved` (preserving `authResolution != AuthResolved => authFence` and keeping active wire credentials untouched), set `inBandRetryPending = true`, and arm `authRetryTimer` with `authBackoff.Fail()` without incrementing `authRetryCount` or emitting `AuthStateFailed`.
    - On failure/timeout/panic/invalid token (`AuthResolving`/`AuthRetrying` fence path): log `%T` only, keep `authEpoch` unchanged, clear `latestResults`, hoist any queued `FrameModifyQuerySet` ahead of `authFence` (`hoistFencedQueryModifications`), emit `AuthStateFailed`, increment `authRetryCount`; if `authRetryCount >= authRetryBudget` (default `3`), fail & physically remove fenced incomplete requests with `ErrAuthFailed` while keeping `authFence` raised; transition to `authResolution = AuthRetrying` and arm `authRetryTimer` with independent `authBackoff.Fail()`.
  - `evAuthRetryFired` (in `AuthRetrying`, or in `AuthResolved` when `inBandRetryPending && ev.AuthGen == authGen`): emit `EffStartAuthFetch(connID, authGen, true)` and arm `authFetchTimer` (preserving `inBandRefreshing = true` on the in-band path).
  - `evBackoffResetFired`: if still `PhaseConnected`, `authResolution == AuthResolved`, and past `syncBarrier`, call `backoff.Reset()`.
  - `cmdReconnect`: set `immediateReconnect = true`, reset transport backoff, enter `PhaseDraining` (sent in-flight actions fail with `ErrActionInFlight` at drain completion).
  - `evReadExited` / `evWriteExited` / `evInactivityTimeout` / `evSessionRotationNeeded`: enter `PhaseDraining`.
  - `rootCtx.Done()`: transition to `PhaseClosed`.

- **`PhaseDraining`** (`ConnectionState = StateConnecting`):
  - On entry: store `lastCloseReason`, emit `StateConnecting`, stop timers (`authFetchTimer`, `authRetryTimer`, `backoffResetTimer`, `inactivityTimer`), emit `EffCancelConn(connID)` (`cancelConn()`, `cancelFetch()`, `conn.CloseNow()`, close `writeCh`).
  - Discard stale `evServerMessage` / `evAuthFetched` from draining `connID`.
  - `cmdSubscribe` / `cmdUnsubscribe` / `cmdMutation` / `cmdAction` / `cmdSetAuth*`: mutate `Core` domain state / desired auth ONLY (zero outbox additions).
  - Once `!readActive && !writeActive` (via `evReadExited{connID}` and `evWriteExited{connID}`):
    - Call `Core.OnDisconnect()` (failing sent `Action`s with `ErrActionInFlight` and stale-epoch incomplete requests immediately, resetting `remoteVersion`/`remoteQuerySet`/versions, clearing outbox, lowering `authFence`, and atomically rotating `sessionId` + resetting `nextRequestID = 0` iff `rotatingSession && zero everAttempted requests remain`).
    - If `immediateReconnect` is set: clear `immediateReconnect`, increment `connID++` & `connectionCount`, arm `dialTimer`, emit `EffStartDial`, transition directly to `PhaseDialing` (skipping `PhaseBackoff`).
    - Otherwise: compute `delay := backoff.Fail()`, arm `backoffTimer`, transition to `PhaseBackoff`.
  - `cmdReconnect`: set `immediateReconnect = true`, preserve any existing `lastCloseReason`, reset transport backoff.
  - `cmdRefreshAuth` (dynamic `AuthFetcher` only): set `forceNextAuthRefresh = true`.
  - `rootCtx.Done()`: transition to `PhaseClosed`.

- **`PhaseBackoff`** (`ConnectionState = StateConnecting`, `backoffTimer` armed):
  - `evBackoffFired`: increment `connID++`, increment `connectionCount`, arm `dialTimer`, emit `EffStartDial(connID, ...)`, transition to `PhaseDialing`.
  - `cmdReconnect`: stop `backoffTimer`, reset transport backoff, increment `connID++` & `connectionCount`, arm `dialTimer`, emit `EffStartDial`, transition immediately to `PhaseDialing`.
  - `cmdRefreshAuth` (dynamic `AuthFetcher` only): set `forceNextAuthRefresh = true`.
  - `cmdSubscribe` / `cmdUnsubscribe` / `cmdMutation` / `cmdAction` / `cmdSetAuth*`: mutate `Core` domain state / desired auth ONLY.
  - `rootCtx.Done()`: stop `backoffTimer`, transition to `PhaseClosed`.

- **`PhaseClosed`** (terminal state):
  - Cancel all contexts, `CloseNow()` active transport, close `writeCh` if open, fail all pending waiters with `ErrClientClosed`, close all mailboxes with `ErrClientClosed`, exit `loop` (`defer close(c.loopDone)`).

## 3. Unbuffered `writeCh` Handoff & Sticky `everAttempted` (M1, N2, N8)

1. `c.writeCh` is strictly **unbuffered** (`make(chan *outboundFrame)`).
2. In `PhaseConnected`, `loop` peeks `frame, ok := c.session.NextReady()` (which returns nothing at or past `authFence`). Only when `ok` is true does `loop` enable `case c.writeCh <- frame:` in `select`.
3. The instant `c.writeCh <- frame` succeeds, `loop` calls `c.session.MarkPopped(frame)` which pops the frame and marks `Request.everAttempted = true` (sticky, never reset on reconnect).
4. Because handoff over unbuffered `writeCh` means `writePump` is actively receiving it for immediate write, `frame` is **non-cancelable** once handed off; caller `ctx.Done()` drops only the `waiters[id]` notification target. No separate `atomic.Bool` `attempted` or `pendingFrames` list is required.
5. `PhaseDraining` still waits for `!readActive && !writeActive` before calling `Core.OnDisconnect()`, ensuring the dead `writePump` has fully exited before the next connection spawns.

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

- **`Publish(v T)`**: Under `mu`, if `closed` return; set `latest = v`, `hasValue = true`; unlock; `select { case m.notify <- struct{}{}: default: }`.
- **`Close(err error)`**: Under `mu`, if `closed` return; set `closed = true`, `closeErr = err`, close `m.done`.
- **`Next(ctx context.Context) (T, error)`**:
  1. If `ctx.Err() != nil`, return `zero, ctx.Err()`.
  2. Under `mu`: if `closed`, return `zero, closeErr`; if `hasValue`, pop `latest`, clear `hasValue = false` and zero `latest`, return `v, nil`.
  3. Wait in `select` on `<-ctx.Done()`, `<-m.done`, or `<-m.notify` (loop to step 2 on `m.notify`).

## 5. Caller Cancellation, Waiter Channels & `Client.Close()` (Choice G, N8)

- **Waiter `replyCh`**: Every `Mutation`/`Action` waiter registers a **buffered channel `make(chan requestOutcome, 1)`** so `loop` never blocks delivering a completed outcome even if the caller canceled concurrently.
- **`Subscription.Next(ctx) (FunctionResult, error)`**:
  - Returns `(FunctionResult, nil)` for both values and Convex UDF errors (`*FunctionError` / `*ConvexError`).
  - Returns `(FunctionResult{}, err)` ONLY on `ctx.Err()`, `ErrSubscriptionClosed`, or `ErrClientClosed`.
- **`Query(ctx, name, args)`**: Calls `Subscribe` + `defer sub.Close()`, awaits one `sub.Next(ctx)`, and returns `res.Unwrap()`.
- **`Mutation(ctx, ...)` & `Action(ctx, ...)`**: Synchronous `UdfPath` + `Args` validation; registers `replyCh` (cap 1) in `loop`; if `ctx.Done()` fires before reply, sends `cmdCancelWaiter{requestID}` (guarded by `<-c.loopDone`) which removes the waiter and physically purges the request iff `!everAttempted` and still inside `outbox`.
- **`MutationOnline(ctx, ...)`**: Checks `CanAdmitOnlineRequest()` (`PhaseConnected && AuthResolved && PublicAuthAuthenticated && !rotatingSession`) and `ctx.Err()` atomically inside `loop` (returning `ErrUnavailable` or `ctx.Err()` immediately without queueing). Outcomes are:
  - `(MutationResult{Value, TS}, nil)` when the mutation commits (including if `MutationResponse` already succeeded before a disconnect/`Close`, letting subscriptions catch up to `TS` on reconnect);
  - Function/application or auth errors (`*FunctionError`, `*ConvexError`, `*AuthChangedError`, `ErrAuthFailed`);
  - `ErrUnavailable` on admission rejection or on disconnect / static `AuthError` exhaustion while `!everAttempted` (guaranteed never sent or replayed);
  - `ErrUnknown` on disconnect or static `AuthError` exhaustion while `everAttempted && status != StatusCompleted` (kept in `Session` to replay with the same `SessionID` and `RequestID` unless `authEpoch` changes), on `ctx.Done()` after admission (kept in `Session` if already `everAttempted`), or on `Close()` while `everAttempted && status != StatusCompleted`;
  - `ErrClientClosed` if `Close()` occurs before admission or while `!everAttempted`.
- **`Client.Close()`**: Idempotent (`sync.Once`), cancels `rootCtx`, waits `<-c.loopDone`, then calls `c.internalWG.Wait()`, returning `nil`. Guarantees zero leaked internal goroutines.

## 6. Inactivity Heartbeat, Timeouts & Exponential Backoff

- `dialTimeout`: default `15s` (`WithDialTimeout`).
- `authFetchTimeout`: default `15s` (`WithAuthFetchTimeout`).
- `inactivityCheckInterval`: validated option (`WithInactivityCheck`, default `5s`); inactivity expiration itself runs via an exact resettable `inactivityTimeout` timer (`WithInactivityTimeout`, default `30s`) reset on every valid incoming WS frame (including `Ping`).
- `backoffResetWindow`: default `1s` (`WithBackoffResetWindow`): armed only after a `Transition` advances `remoteVersion` past `syncBarrier` in `PhaseConnected` with `authResolution == AuthResolved`; resets transport `backoff` only if the connection stays healthy across that window (`AuthError`, `FatalError`, `Ping`, and `AuthRetrying` never reset backoff). Auth retries use an independent `authBackoff` instance.
- Exponential backoff: `initial = 100ms`, `max = 15s` (`WithBackoff`), overflow-safe shift, injected RNG jitter (`func() float64`).

## 7. Public Go API Surface (`package convex`)

```go
// Client lifecycle
func NewClient(deploymentURL string, opts ...Option) (*Client, error)
func (c *Client) Close() error
func (c *Client) Reconnect(ctx context.Context) error

// Function execution
func (c *Client) Query(ctx context.Context, name string, args Args) (Value, error)
func (c *Client) Mutation(ctx context.Context, name string, args Args) (Value, error)
func (c *Client) MutationWithTS(ctx context.Context, name string, args Args) (MutationResult, error)
func (c *Client) MutationOnline(ctx context.Context, name string, args Args) (MutationResult, error)
func (c *Client) Action(ctx context.Context, name string, args Args) (Value, error)

// Reactive subscriptions
type FunctionResult struct { ... }
func (r FunctionResult) IsOK() bool
func (r FunctionResult) Value() Value
func (r FunctionResult) Err() error
func (r FunctionResult) TS() uint64
func (r FunctionResult) Unwrap() (Value, error)

type MutationResult struct { Value Value; TS uint64 }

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
func (qr QueryResults) TS() uint64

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
func (c *Client) RefreshAuth(ctx context.Context) error

// Options
func WithAuth(token AuthToken) Option
func WithAuthFetcher(fetcher AuthFetcher) Option
func WithHTTPClient(hc *http.Client) Option
func WithClientID(clientID string) Option
func WithLogger(logger *slog.Logger) Option
func WithMaxMessageBytes(n int64) Option
func WithDialTimeout(d time.Duration) Option
func WithAuthFetchTimeout(d time.Duration) Option
func WithInactivityCheck(d time.Duration) Option
func WithInactivityTimeout(d time.Duration) Option
func WithBackoff(initial, max time.Duration) Option
func WithBackoffResetWindow(d time.Duration) Option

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
