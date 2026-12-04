package convex

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/celados/convex-go/internal/backoff"
	"github.com/celados/convex-go/internal/protocol"
	csync "github.com/celados/convex-go/internal/sync"
	"github.com/celados/convex-go/internal/transport"
)

const eventQueueCap = 256

// AuthFetcher resolves authentication credentials dynamically when connecting or refreshing auth.
type AuthFetcher func(ctx context.Context, forceRefresh bool) (AuthToken, error)

type outboundFrame struct {
	msg protocol.ClientMessage
}

func (f outboundFrame) String() string {
	if f.msg == nil {
		return "<nil>"
	}
	return f.msg.String()
}

func (f outboundFrame) GoString() string { return f.String() }

func (f outboundFrame) LogValue() slog.Value {
	if f.msg == nil {
		return slog.StringValue("<nil>")
	}
	return f.msg.LogValue()
}

type connHandle struct {
	id      uint64
	ctx     context.Context
	cancel  context.CancelFunc
	conn    transport.Conn
	writeCh chan outboundFrame
}

type timerSlot struct {
	active bool
	connID uint64
	gen    uint64
	timer  *time.Timer
	ch     <-chan time.Time
}

type evDialConnectedInternal struct {
	connID     uint64
	conn       transport.Conn
	depWarning string
}

type evSubscribeCmd struct {
	udfPath protocol.UdfPath
	args    protocol.Value
	box     *mailbox[FunctionResult]
	replyCh chan SubscriberID
}

type evWatchAllCmd struct {
	box     *mailbox[QueryResults]
	replyCh chan uint64
}

type evCloseWatchAllCmd struct {
	id uint64
}

type evWatchConnCmd struct {
	box     *mailbox[ConnectionEvent]
	replyCh chan uint64
}

type evCloseWatchConnCmd struct {
	id uint64
}

type evGetConnStateCmd struct {
	replyCh chan csync.ConnectionEvent
}

type requestCreateResult struct {
	waiterID uint64
	err      error
}

type evRequestCmd struct {
	ctx        context.Context
	onlineOnly bool
	reqType    csync.RequestType
	udfPath    protocol.UdfPath
	args       protocol.Value
	createdCh  chan requestCreateResult
	replyCh    chan csync.RequestOutcome
}

type evSetAuthStaticCmd struct {
	token protocol.AuthToken
}

type evSetAuthFetcherCmd struct {
	fetcher AuthFetcher
}

// Client is a reactive, concurrent-safe WebSocket client for Convex.
type Client struct {
	wsURL           string
	clientID        string
	maxMessageBytes int64
	logger          *slog.Logger
	dialer          transport.Dialer

	rootCtx    context.Context
	rootCancel context.CancelFunc

	events   chan any
	loopDone chan struct{}

	// Tracks ONLY internal transport goroutines (dialGoroutine, readPump, writePump).
	// User AuthFetcher goroutines are intentionally excluded so Close() never blocks on user callbacks.
	internalWG sync.WaitGroup
	closeOnce  sync.Once

	// State below is exclusively owned by loop().
	session         *csync.Session
	timers          [6]timerSlot
	conns           map[uint64]*connHandle
	activeConn      *connHandle
	authFetcher     AuthFetcher
	authFetchCancel context.CancelFunc
	authFetchGen    uint64
	authFetchConnID uint64

	subs        map[SubscriberID]*mailbox[FunctionResult]
	watchAlls   map[uint64]*mailbox[QueryResults]
	connWatches map[uint64]*mailbox[ConnectionEvent]
	waiters     map[uint64]chan csync.RequestOutcome
	nextWatchID uint64
}

// NewClient dials and manages a persistent WebSocket sync session against deploymentURL.
func NewClient(deploymentURL string, opts ...Option) (*Client, error) {
	wsURL, err := transport.DeploymentToWSURL(deploymentURL)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}

	cfg := defaultClientConfig()
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}

	authSource := csync.SourceStatic
	if cfg.fetcherSet {
		authSource = csync.SourceFetcher
	}

	sessionCfg := csync.Config{
		SessionID:          cfg.sessionIDGen(),
		NewSessionID:       cfg.sessionIDGen,
		AuthSource:         authSource,
		InitialToken:       cfg.staticAuth.raw.Clone(),
		AuthRetryBudget:    cfg.authRetryBudget,
		DialTimeout:        cfg.dialTimeout,
		AuthFetchTimeout:   cfg.authFetchTimeout,
		InactivityTimeout:  cfg.inactivityTimeout,
		BackoffResetWindow: cfg.backoffResetWindow,
		Backoff:            backoff.New(cfg.backoffInitial, cfg.backoffMax, cfg.randFloat),
	}

	rootCtx, rootCancel := context.WithCancel(context.Background())

	c := &Client{
		wsURL:           wsURL,
		clientID:        cfg.clientID,
		maxMessageBytes: cfg.maxMessageBytes,
		logger:          cfg.logger,
		dialer:          cfg.dialer,
		rootCtx:         rootCtx,
		rootCancel:      rootCancel,
		events:          make(chan any, eventQueueCap),
		loopDone:        make(chan struct{}),
		session:         csync.NewSession(sessionCfg),
		conns:           make(map[uint64]*connHandle),
		authFetcher:     cfg.authFetcher,
		subs:            make(map[SubscriberID]*mailbox[FunctionResult]),
		watchAlls:       make(map[uint64]*mailbox[QueryResults]),
		connWatches:     make(map[uint64]*mailbox[ConnectionEvent]),
		waiters:         make(map[uint64]chan csync.RequestOutcome),
		nextWatchID:     1,
	}

	go c.loop()
	return c, nil
}

// Close shuts down the Client idempotently and waits for all internal transport goroutines to exit.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.rootCancel()
		<-c.loopDone
		c.internalWG.Wait()
		// Close any connection sent concurrently into buffered c.events right as loopDone closed.
		c.drainQueuedDialConns()
	})
	return nil
}

// Query performs a one-shot Convex query evaluation and cancels its underlying subscription.
func (c *Client) Query(ctx context.Context, name string, args Args) (Value, error) {
	sub, err := c.Subscribe(ctx, name, args)
	if err != nil {
		return Value{}, err
	}
	defer func() { _ = sub.Close() }()

	res, err := sub.Next(ctx)
	if err != nil {
		return Value{}, err
	}
	return res.Unwrap()
}

// Subscribe creates a reactive subscription pushing coalesced query updates.
func (c *Client) Subscribe(ctx context.Context, name string, args Args) (*Subscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	udfPath, err := protocol.ParseUdfPath(name)
	if err != nil {
		return nil, err
	}
	protoArgs, err := argsToProtocolObject(args)
	if err != nil {
		return nil, err
	}

	box := newMailbox[FunctionResult]()
	replyCh := make(chan SubscriberID, 1)
	if !c.sendEvent(evSubscribeCmd{
		udfPath: udfPath,
		args:    protoArgs,
		box:     box,
		replyCh: replyCh,
	}) {
		box.Close(ErrClientClosed)
		return nil, ErrClientClosed
	}

	var subID SubscriberID
	select {
	case subID = <-replyCh:
	case <-c.loopDone:
		box.Close(ErrClientClosed)
		return nil, ErrClientClosed
	}

	sub := &Subscription{
		id:  subID,
		box: box,
		onClose: func(id SubscriberID) {
			c.sendEvent(csync.EvUnsubscribe{SubID: uint64(id)})
		},
	}

	if err := ctx.Err(); err != nil {
		_ = sub.Close()
		return nil, err
	}
	return sub, nil
}

// WatchAll subscribes to atomic multi-query QueryResults snapshots across all active Client subscriptions.
func (c *Client) WatchAll(ctx context.Context) (*WatchAllSubscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	box := newMailbox[QueryResults]()
	replyCh := make(chan uint64, 1)
	if !c.sendEvent(evWatchAllCmd{box: box, replyCh: replyCh}) {
		box.Close(ErrClientClosed)
		return nil, ErrClientClosed
	}

	var id uint64
	select {
	case id = <-replyCh:
	case <-c.loopDone:
		box.Close(ErrClientClosed)
		return nil, ErrClientClosed
	}

	watch := &WatchAllSubscription{
		id:  id,
		box: box,
		onClose: func(wid uint64) {
			c.sendEvent(evCloseWatchAllCmd{id: wid})
		},
	}

	if err := ctx.Err(); err != nil {
		_ = watch.Close()
		return nil, err
	}
	return watch, nil
}

// Mutation executes a Convex mutation, waiting until its writes are visible on a reactive Transition.
func (c *Client) Mutation(ctx context.Context, name string, args Args) (Value, error) {
	v, _, err := c.executeRequest(ctx, csync.RequestMutation, name, args, false)
	return v, err
}

// MutationWithTS executes a Convex mutation and returns both its return value and commit timestamp.
func (c *Client) MutationWithTS(ctx context.Context, name string, args Args) (MutationResult, error) {
	v, ts, err := c.executeRequest(ctx, csync.RequestMutation, name, args, false)
	if err != nil {
		return MutationResult{}, err
	}
	return MutationResult{Value: v, TS: ts}, nil
}

// MutationOnline executes a Convex mutation only if the Client is currently connected and
// authenticated inside the session loop. Outcomes are:
//   - MutationResult{Value, TS}, nil when the mutation commits (including if MutationResponse
//     succeeded before a disconnect/Close while reactive subscriptions catch up to TS on reconnect).
//   - Function/application or auth-change errors (*FunctionError, *ConvexError, *AuthChangedError).
//   - ErrUnavailable when rejected at admission or disconnected before transport handoff (never sent).
//   - ErrUnknown when disconnected or Client.Close runs after transport handoff without a
//     MutationResponse, or when ctx cancels after admission (may still commit via reconnect replay
//     with the same SessionID and RequestID unless authEpoch changes).
//   - ErrClientClosed when closed before admission or before transport handoff.
//   - ctx.Err() if ctx was already canceled before admission.
func (c *Client) MutationOnline(ctx context.Context, name string, args Args) (MutationResult, error) {
	v, ts, err := c.executeRequest(ctx, csync.RequestMutation, name, args, true)
	if err != nil {
		return MutationResult{}, err
	}
	return MutationResult{Value: v, TS: ts}, nil
}

// Action executes a Convex action at most once.
func (c *Client) Action(ctx context.Context, name string, args Args) (Value, error) {
	v, _, err := c.executeRequest(ctx, csync.RequestAction, name, args, false)
	return v, err
}

func (c *Client) executeRequest(ctx context.Context, reqType csync.RequestType, name string, args Args, onlineOnly bool) (Value, uint64, error) {
	if err := ctx.Err(); err != nil {
		return Value{}, 0, err
	}
	udfPath, err := protocol.ParseUdfPath(name)
	if err != nil {
		return Value{}, 0, err
	}
	protoArgs, err := argsToProtocolObject(args)
	if err != nil {
		return Value{}, 0, err
	}

	cmd := evRequestCmd{
		ctx:        ctx,
		onlineOnly: onlineOnly,
		reqType:    reqType,
		udfPath:    udfPath,
		args:       protoArgs,
		createdCh:  make(chan requestCreateResult, 1),
		replyCh:    make(chan csync.RequestOutcome, 1),
	}
	if !c.sendEvent(cmd) {
		return Value{}, 0, ErrClientClosed
	}

	var res requestCreateResult
	select {
	case res = <-cmd.createdCh:
	case <-c.loopDone:
		select {
		case res = <-cmd.createdCh:
		default:
			return Value{}, 0, ErrClientClosed
		}
	}
	if res.err != nil {
		return Value{}, 0, res.err
	}
	waiterID := res.waiterID

	if err := ctx.Err(); err != nil && !onlineOnly {
		c.sendEvent(csync.EvCancelWaiter{WaiterID: waiterID})
		return Value{}, 0, err
	}

	outcomeValue := func(out csync.RequestOutcome) (Value, uint64, error) {
		v, reqErr := requestOutcomeToValue(out)
		if reqErr != nil {
			return Value{}, 0, reqErr
		}
		return v, uint64(out.TS), nil
	}

	select {
	case out := <-cmd.replyCh:
		return outcomeValue(out)
	case <-ctx.Done():
		select {
		case out := <-cmd.replyCh:
			return outcomeValue(out)
		default:
		}
		c.sendEvent(csync.EvCancelWaiter{WaiterID: waiterID})
		if onlineOnly {
			return Value{}, 0, ErrUnknown
		}
		return Value{}, 0, ctx.Err()
	case <-c.loopDone:
		select {
		case out := <-cmd.replyCh:
			return outcomeValue(out)
		default:
		}
		if onlineOnly {
			return Value{}, 0, ErrUnknown
		}
		return Value{}, 0, ErrClientClosed
	}
}

// ConnectionState returns the current ConnectionState snapshot.
func (c *Client) ConnectionState(ctx context.Context) (ConnectionState, error) {
	ev, err := c.fetchConnState(ctx)
	if err != nil {
		return 0, err
	}
	return ev.State, nil
}

// AuthState returns the current AuthState snapshot.
func (c *Client) AuthState(ctx context.Context) (AuthState, error) {
	ev, err := c.fetchConnState(ctx)
	if err != nil {
		return 0, err
	}
	return ev.AuthState, nil
}

func (c *Client) fetchConnState(ctx context.Context) (ConnectionEvent, error) {
	if err := ctx.Err(); err != nil {
		return ConnectionEvent{}, err
	}
	replyCh := make(chan csync.ConnectionEvent, 1)
	if !c.sendEvent(evGetConnStateCmd{replyCh: replyCh}) {
		return ConnectionEvent{}, ErrClientClosed
	}
	select {
	case ev := <-replyCh:
		return fromSyncConnectionEvent(ev), nil
	case <-ctx.Done():
		return ConnectionEvent{}, ctx.Err()
	case <-c.loopDone:
		return ConnectionEvent{}, ErrClientClosed
	}
}

// WatchConnectionState observes coalesced ConnectionEvent transitions.
func (c *Client) WatchConnectionState(ctx context.Context) (*ConnectionStateWatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	box := newMailbox[ConnectionEvent]()
	replyCh := make(chan uint64, 1)
	if !c.sendEvent(evWatchConnCmd{box: box, replyCh: replyCh}) {
		box.Close(ErrClientClosed)
		return nil, ErrClientClosed
	}

	var id uint64
	select {
	case id = <-replyCh:
	case <-c.loopDone:
		box.Close(ErrClientClosed)
		return nil, ErrClientClosed
	}

	watch := &ConnectionStateWatch{
		id:  id,
		box: box,
		onClose: func(wid uint64) {
			c.sendEvent(evCloseWatchConnCmd{id: wid})
		},
	}

	if err := ctx.Err(); err != nil {
		_ = watch.Close()
		return nil, err
	}
	return watch, nil
}

// SetAuth configures a static user JWT token, or clears auth when token is empty.
func (c *Client) SetAuth(ctx context.Context, token string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if token == "" {
		return c.ClearAuth(ctx)
	}
	tok, err := UserToken(token)
	if err != nil {
		return err
	}
	if !c.sendEvent(evSetAuthStaticCmd{token: tok.raw}) {
		return ErrClientClosed
	}
	return nil
}

// ClearAuth switches authentication to anonymous (None).
func (c *Client) ClearAuth(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.sendEvent(evSetAuthStaticCmd{token: protocol.NoToken()}) {
		return ErrClientClosed
	}
	return nil
}

// SetAdminAuth configures admin deploy-key authentication with optional actingAs impersonation.
func (c *Client) SetAdminAuth(ctx context.Context, deployKey string, actingAs *UserIdentity) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tok, err := AdminToken(deployKey, actingAs)
	if err != nil {
		return err
	}
	if !c.sendEvent(evSetAuthStaticCmd{token: tok.raw}) {
		return ErrClientClosed
	}
	return nil
}

// SetAuthFetcher configures a dynamic AuthFetcher callback, or clears auth if fetcher is nil.
func (c *Client) SetAuthFetcher(ctx context.Context, fetcher AuthFetcher) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if fetcher == nil {
		return c.ClearAuth(ctx)
	}
	if !c.sendEvent(evSetAuthFetcherCmd{fetcher: fetcher}) {
		return ErrClientClosed
	}
	return nil
}

// RefreshAuth triggers a dynamic AuthFetcher call with forceRefresh=true and re-authenticates
// on the active connection without clearing caches or aborting in-flight requests when the identity
// kind/actingAs stays the same (use SetAuth/SetAuthFetcher/ClearAuth to switch accounts; identity
// kind or actingAs changes advance authEpoch and clear cached query results). Sending Authenticate
// elevates syncBarrier.Identity until acknowledged by a server Transition. RefreshAuth is a no-op
// returning nil when no dynamic AuthFetcher is configured.
func (c *Client) RefreshAuth(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.sendEvent(csync.EvRefreshAuth{}) {
		return ErrClientClosed
	}
	return nil
}

// Reconnect immediately drains any active or connecting WebSocket and dials a fresh connection
// without waiting for exponential backoff. Any already-sent in-flight Action fails with
// ErrActionInFlight, while unacknowledged mutations replay cleanly on the next connection.
func (c *Client) Reconnect(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.sendEvent(csync.EvReconnect{Reason: "Reconnect"}) {
		return ErrClientClosed
	}
	return nil
}

// sendEvent is a hard guarded send (H1): non-loop goroutines MUST select on <-c.loopDone.
func (c *Client) sendEvent(ev any) bool {
	select {
	case c.events <- ev:
		return true
	case <-c.loopDone:
		return false
	}
}

func (c *Client) loop() {
	defer func() {
		c.cleanupOnLoopExit()
		close(c.loopDone)
	}()

	if closed := c.stepAndRunEffects(csync.EvStart{}); closed {
		return
	}

	for {
		if c.rootCtx.Err() != nil {
			c.stepAndRunEffects(csync.EvClose{})
			return
		}

		var outCh chan<- outboundFrame
		var outFrame outboundFrame
		if entry, ok := c.session.NextReady(); ok && c.activeConn != nil && c.activeConn.writeCh != nil {
			outCh = c.activeConn.writeCh
			outFrame = outboundFrame{msg: entry.Message}
		}

		select {
		case <-c.rootCtx.Done():
			c.stepAndRunEffects(csync.EvClose{})
			return

		case ev := <-c.events:
			if c.handleLoopEvent(ev) {
				return
			}

		case outCh <- outFrame:
			c.session.PopReady()

		case <-c.timers[csync.TimerDial].ch:
			slot := &c.timers[csync.TimerDial]
			slot.active = false
			slot.ch = nil
			if c.stepAndRunEffects(csync.EvDialTimeout{ConnID: slot.connID}) {
				return
			}

		case <-c.timers[csync.TimerAuthFetch].ch:
			slot := &c.timers[csync.TimerAuthFetch]
			slot.active = false
			slot.ch = nil
			if c.authFetchCancel != nil && c.authFetchGen == slot.gen {
				c.authFetchCancel()
				c.authFetchCancel = nil
			}
			if c.stepAndRunEffects(csync.EvAuthFetchTimeout{ConnID: slot.connID, AuthGen: slot.gen}) {
				return
			}

		case <-c.timers[csync.TimerAuthRetry].ch:
			slot := &c.timers[csync.TimerAuthRetry]
			slot.active = false
			slot.ch = nil
			if c.stepAndRunEffects(csync.EvAuthRetryFired{ConnID: slot.connID, AuthGen: slot.gen}) {
				return
			}

		case <-c.timers[csync.TimerInactivity].ch:
			slot := &c.timers[csync.TimerInactivity]
			slot.active = false
			slot.ch = nil
			if c.stepAndRunEffects(csync.EvInactivityTimeout{ConnID: slot.connID}) {
				return
			}

		case <-c.timers[csync.TimerBackoff].ch:
			slot := &c.timers[csync.TimerBackoff]
			slot.active = false
			slot.ch = nil
			if c.stepAndRunEffects(csync.EvBackoffFired{}) {
				return
			}

		case <-c.timers[csync.TimerBackoffReset].ch:
			slot := &c.timers[csync.TimerBackoffReset]
			slot.active = false
			slot.ch = nil
			if c.stepAndRunEffects(csync.EvBackoffResetFired{ConnID: slot.connID}) {
				return
			}
		}
	}
}

func (c *Client) handleLoopEvent(ev any) bool {
	switch e := ev.(type) {
	case csync.EvUnsubscribe:
		delete(c.subs, SubscriberID(e.SubID))
		return c.stepAndRunEffects(e)

	case csync.EvCancelWaiter:
		delete(c.waiters, e.WaiterID)
		return c.stepAndRunEffects(e)

	case csync.Event:
		return c.stepAndRunEffects(e)

	case evDialConnectedInternal:
		if e.depWarning != "" {
			c.logger.Warn("convex: server deprecation notice", "warning", e.depWarning)
		}
		effects := c.session.Step(csync.EvDialConnected{ConnID: e.connID})
		stale := false
		for _, eff := range effects {
			if _, ok := eff.(csync.EffCloseStaleConn); ok {
				stale = true
				break
			}
		}
		h := c.conns[e.connID]
		if stale || h == nil {
			_ = e.conn.CloseNow()
		} else {
			h.conn = e.conn
			h.writeCh = make(chan outboundFrame)
			c.activeConn = h
			c.internalWG.Add(2)
			go c.runReadPump(h)
			go c.runWritePump(h)
		}
		return c.runEffects(effects)

	case evSubscribeCmd:
		subID := SubscriberID(0)
		effects := c.session.Step(csync.EvSubscribe{
			UdfPath: e.udfPath,
			Args:    e.args,
		})
		for _, eff := range effects {
			if sc, ok := eff.(csync.EffSubscribeCreated); ok {
				subID = SubscriberID(sc.SubscriberID)
				c.subs[subID] = e.box
				if sc.Cached != nil {
					e.box.Publish(functionOutcomeToResult(*sc.Cached, uint64(sc.CachedTS)))
				}
			}
		}
		e.replyCh <- subID
		return c.runEffects(effects)

	case evWatchAllCmd:
		id := c.nextWatchID
		c.nextWatchID++
		c.watchAlls[id] = e.box
		if snap, ts, ok := c.session.Snapshot(); ok && len(snap) > 0 {
			e.box.Publish(convertSnapshot(snap, uint64(ts)))
		}
		e.replyCh <- id
		return false

	case evCloseWatchAllCmd:
		delete(c.watchAlls, e.id)
		return false

	case evWatchConnCmd:
		id := c.nextWatchID
		c.nextWatchID++
		c.connWatches[id] = e.box
		e.box.Publish(fromSyncConnectionEvent(c.session.ConnectionState()))
		e.replyCh <- id
		return false

	case evCloseWatchConnCmd:
		delete(c.connWatches, e.id)
		return false

	case evGetConnStateCmd:
		e.replyCh <- c.session.ConnectionState()
		return false

	case evRequestCmd:
		if e.onlineOnly {
			if !c.session.CanAdmitOnlineRequest() {
				e.createdCh <- requestCreateResult{err: ErrUnavailable}
				return false
			}
			if err := e.ctx.Err(); err != nil {
				e.createdCh <- requestCreateResult{err: err}
				return false
			}
		}
		effects := c.session.Step(csync.EvRequest{
			Type:       e.reqType,
			UdfPath:    e.udfPath,
			Args:       e.args,
			OnlineOnly: e.onlineOnly,
		})
		for _, eff := range effects {
			switch x := eff.(type) {
			case csync.EffRequestCreated:
				c.waiters[x.WaiterID] = e.replyCh
				e.createdCh <- requestCreateResult{waiterID: x.WaiterID}
			case csync.EffRequestRejected:
				_, err := requestOutcomeToValue(csync.RequestOutcome{Kind: x.Kind})
				e.createdCh <- requestCreateResult{err: err}
			}
		}
		return c.runEffects(effects)

	case evSetAuthStaticCmd:
		c.authFetcher = nil
		if c.authFetchCancel != nil {
			c.authFetchCancel()
			c.authFetchCancel = nil
		}
		return c.stepAndRunEffects(csync.EvSetAuthStatic{Token: e.token})

	case evSetAuthFetcherCmd:
		c.authFetcher = e.fetcher
		return c.stepAndRunEffects(csync.EvSetAuthFetcher{})
	}
	return false
}

func (c *Client) stepAndRunEffects(ev csync.Event) bool {
	return c.runEffects(c.session.Step(ev))
}

func (c *Client) runEffects(effects []csync.Effect) bool {
	closed := false
	for _, eff := range effects {
		switch x := eff.(type) {
		case csync.EffStartDial:
			connCtx, connCancel := context.WithCancel(c.rootCtx)
			h := &connHandle{id: x.ConnID, ctx: connCtx, cancel: connCancel}
			c.conns[x.ConnID] = h
			c.internalWG.Add(1)
			go c.runDial(h, transport.DialConfig{
				WSURL:           c.wsURL,
				ClientID:        c.clientID,
				MaxMessageBytes: c.maxMessageBytes,
				SessionID:       x.SessionID,
				ConnectionCount: x.ConnectionCount,
				LastCloseReason: x.LastCloseReason,
				MaxObservedTS:   x.MaxObservedTS,
			})

		case csync.EffCancelConn:
			c.cancelConnHandle(x.ConnID)

		case csync.EffCloseStaleConn:
			c.cancelConnHandle(x.ConnID)

		case csync.EffStartAuthFetch:
			c.startAuthFetch(x)

		case csync.EffArmTimer:
			c.armTimer(x.Kind, x.ConnID, x.Gen, x.Delay)

		case csync.EffStopTimer:
			c.stopTimer(x.Kind)

		case csync.EffNotifyRequest:
			if ch, ok := c.waiters[x.WaiterID]; ok {
				delete(c.waiters, x.WaiterID)
				ch <- x.Outcome
			}

		case csync.EffNotifySubscriber:
			if box, ok := c.subs[SubscriberID(x.SubscriberID)]; ok {
				box.Publish(functionOutcomeToResult(x.Outcome, uint64(x.TS)))
			}

		case csync.EffNotifyWatchAll:
			qr := convertSnapshot(x.Snapshot, uint64(x.TS))
			for _, box := range c.watchAlls {
				box.Publish(qr)
			}

		case csync.EffEmitConnectionState:
			pubEv := fromSyncConnectionEvent(x.Event)
			for _, box := range c.connWatches {
				box.Publish(pubEv)
			}

		case csync.EffLog:
			switch x.Level {
			case "error":
				c.logger.Error(x.Message, "errType", x.ErrType)
			case "warn":
				c.logger.Warn(x.Message, "errType", x.ErrType)
			case "debug":
				c.logger.Debug(x.Message)
			default:
				c.logger.Info(x.Message, "errType", x.ErrType)
			}

		case csync.EffClosed:
			closed = true
		}
	}
	return closed
}

func (c *Client) cancelConnHandle(connID uint64) {
	if c.authFetchCancel != nil && c.authFetchConnID == connID {
		c.authFetchCancel()
		c.authFetchCancel = nil
	}
	h, ok := c.conns[connID]
	if !ok {
		return
	}
	delete(c.conns, connID)
	if c.activeConn == h {
		c.activeConn = nil
	}
	h.cancel()
	if h.conn != nil {
		_ = h.conn.CloseNow()
	}
}

func (c *Client) startAuthFetch(eff csync.EffStartAuthFetch) {
	if c.authFetchCancel != nil {
		c.authFetchCancel()
	}
	fetchCtx, fetchCancel := context.WithCancel(c.rootCtx)
	c.authFetchCancel = fetchCancel
	c.authFetchGen = eff.AuthGen
	c.authFetchConnID = eff.ConnID
	fetcher := c.authFetcher

	// Intentionally NOT added to c.internalWG (H1: Close() never blocks on user callbacks).
	go func(connID, authGen uint64, forceRefresh bool, fctx context.Context, fc context.CancelFunc, fn AuthFetcher) {
		defer fc()
		var (
			tok     protocol.AuthToken
			success bool
			errType string
		)
		func() {
			defer func() {
				if r := recover(); r != nil {
					success = false
					errType = "panic"
				}
			}()
			if fn == nil {
				errType = "nil_fetcher"
				return
			}
			resTok, err := fn(fctx, forceRefresh)
			if err != nil {
				success = false
				errType = fmt.Sprintf("%T", err)
				return
			}
			if !resTok.IsValid() {
				success = false
				errType = "invalid_token"
				return
			}
			tok = resTok.raw.Clone()
			success = true
		}()

		c.sendEvent(csync.EvAuthFetched{
			ConnID:  connID,
			AuthGen: authGen,
			Success: success,
			Token:   tok,
			ErrType: errType,
		})
	}(eff.ConnID, eff.AuthGen, eff.ForceRefresh, fetchCtx, fetchCancel, fetcher)
}

func (c *Client) runDial(h *connHandle, cfg transport.DialConfig) {
	defer c.internalWG.Done()
	conn, depWarn, err := c.dialer.Dial(h.ctx, cfg)
	if err != nil {
		c.sendEvent(csync.EvDialFailed{ConnID: h.id, Reason: transport.ClassifyDialError(err)})
		return
	}
	// Late dial completion after DialTimeout / Close canceled h.ctx (M3 / N5):
	// close immediately without spawning pumps or entering Handshaking/Connected.
	if h.ctx.Err() != nil {
		_ = conn.CloseNow()
		return
	}
	if !c.sendEvent(evDialConnectedInternal{connID: h.id, conn: conn, depWarning: depWarn}) {
		_ = conn.CloseNow()
	}
}

func (c *Client) runReadPump(h *connHandle) {
	defer c.internalWG.Done()
	for {
		msg, err := h.conn.ReadMessage(h.ctx)
		if err != nil {
			c.sendEvent(csync.EvReadExited{ConnID: h.id, Reason: fmt.Sprintf("%T", err)})
			return
		}
		if !c.sendEvent(csync.EvServerMessage{ConnID: h.id, Message: msg}) {
			return
		}
	}
}

func (c *Client) runWritePump(h *connHandle) {
	defer c.internalWG.Done()
	for {
		select {
		case <-h.ctx.Done():
			c.sendEvent(csync.EvWriteExited{ConnID: h.id, Reason: "context_canceled"})
			return
		case frame := <-h.writeCh:
			if err := h.conn.WriteMessage(h.ctx, frame.msg); err != nil {
				c.sendEvent(csync.EvWriteExited{ConnID: h.id, Reason: fmt.Sprintf("%T", err)})
				return
			}
		}
	}
}

func (c *Client) armTimer(kind csync.TimerKind, connID, gen uint64, delay time.Duration) {
	slot := &c.timers[kind]
	if slot.timer == nil {
		slot.timer = time.NewTimer(delay)
	} else {
		slot.timer.Reset(delay)
	}
	slot.active = true
	slot.connID = connID
	slot.gen = gen
	slot.ch = slot.timer.C
}

func (c *Client) stopTimer(kind csync.TimerKind) {
	slot := &c.timers[kind]
	if slot.timer != nil {
		slot.timer.Stop()
	}
	slot.active = false
	slot.ch = nil
}

func (c *Client) drainQueuedDialConns() {
	for {
		select {
		case ev := <-c.events:
			if d, ok := ev.(evDialConnectedInternal); ok && d.conn != nil {
				_ = d.conn.CloseNow()
			}
		default:
			return
		}
	}
}

func (c *Client) cleanupOnLoopExit() {
	for i := range c.timers {
		c.stopTimer(csync.TimerKind(i))
	}
	if c.authFetchCancel != nil {
		c.authFetchCancel()
		c.authFetchCancel = nil
	}
	for id := range c.conns {
		c.cancelConnHandle(id)
	}

	c.drainQueuedDialConns()

	for id, box := range c.subs {
		box.Close(ErrClientClosed)
		delete(c.subs, id)
	}
	for id, box := range c.watchAlls {
		box.Close(ErrClientClosed)
		delete(c.watchAlls, id)
	}
	for id, box := range c.connWatches {
		box.Close(ErrClientClosed)
		delete(c.connWatches, id)
	}
	for wid, ch := range c.waiters {
		delete(c.waiters, wid)
		ch <- csync.RequestOutcome{Kind: csync.FailClientClosed}
	}
}

func convertSnapshot(snap map[uint64]csync.FunctionOutcome, ts uint64) QueryResults {
	out := make(map[SubscriberID]FunctionResult, len(snap))
	for k, v := range snap {
		out[SubscriberID(k)] = functionOutcomeToResult(v, ts)
	}
	return newQueryResults(out, ts)
}

func functionOutcomeToResult(o csync.FunctionOutcome, ts uint64) FunctionResult {
	if o.IsOK {
		return NewValueResult(Value{raw: o.Value}).withTS(ts)
	}
	if o.ErrorData.Present {
		return NewErrorResult(&ConvexError{
			Message: o.ErrMsg,
			Data:    Value{raw: o.ErrorData.Value},
		}).withTS(ts)
	}
	return NewErrorResult(&FunctionError{Message: o.ErrMsg}).withTS(ts)
}

func requestOutcomeToValue(out csync.RequestOutcome) (Value, error) {
	switch out.Kind {
	case csync.FailNone:
		return Value{raw: out.Result.Value}, nil
	case csync.FailFunction:
		return Value{}, functionOutcomeToResult(out.Result, uint64(out.TS)).Err()
	case csync.FailActionInFlight:
		return Value{}, &FunctionError{Message: "connection lost while action was in flight"}
	case csync.FailAuthChanged:
		return Value{}, &AuthChangedError{Err: ErrAuthChanged}
	case csync.FailAuthChangedBeforeSend:
		return Value{}, &AuthChangedError{Err: ErrAuthChangedBeforeSend}
	case csync.FailAuthFailed:
		return Value{}, ErrAuthFailed
	case csync.FailClientClosed:
		return Value{}, ErrClientClosed
	case csync.FailUnavailable:
		return Value{}, ErrUnavailable
	case csync.FailUnknown:
		return Value{}, ErrUnknown
	default:
		return Value{}, errors.New("convex: unknown request outcome")
	}
}
