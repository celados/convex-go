package sync

import (
	"fmt"
	"slices"
	"time"

	"github.com/celados/convex-go/internal/backoff"
	"github.com/celados/convex-go/internal/protocol"
)

// ConnPhase is the closed 6-state transport lifecycle enum.
type ConnPhase uint8

const (
	PhaseDialing ConnPhase = iota
	PhaseHandshaking
	PhaseConnected
	PhaseDraining
	PhaseBackoff
	PhaseClosed
)

func (p ConnPhase) String() string {
	switch p {
	case PhaseDialing:
		return "Dialing"
	case PhaseHandshaking:
		return "Handshaking"
	case PhaseConnected:
		return "Connected"
	case PhaseDraining:
		return "Draining"
	case PhaseBackoff:
		return "Backoff"
	case PhaseClosed:
		return "Closed"
	default:
		return fmt.Sprintf("Phase(%d)", p)
	}
}

// AuthResolution is the orthogonal authentication resolution substate inside PhaseConnected.
type AuthResolution uint8

const (
	AuthResolved AuthResolution = iota
	AuthResolving
	AuthRetrying
)

// PublicConnectionState mirrors ConnectionState (Connecting | Connected).
type PublicConnectionState uint8

const (
	PublicConnecting PublicConnectionState = iota
	PublicConnected
)

// PublicAuthState mirrors AuthState (None | Authenticated | Failed).
type PublicAuthState uint8

const (
	PublicAuthNone PublicAuthState = iota
	PublicAuthAuthenticated
	PublicAuthFailed
)

// ConnectionEvent records connection state transitions with monotonic epoch and auth status.
type ConnectionEvent struct {
	State     PublicConnectionState
	Epoch     uint64
	AuthState PublicAuthState
}

// TimerKind identifies logical timers scheduled by Session and executed by Client loop.
type TimerKind uint8

const (
	TimerDial TimerKind = iota
	TimerAuthFetch
	TimerAuthRetry
	TimerInactivity
	TimerBackoff
	TimerBackoffReset
)

// FrameKind classifies entries in Session's single ordered outbox.
type FrameKind uint8

const (
	FrameAuthenticate FrameKind = iota
	FrameModifyQuerySet
	FrameRequest
)

// OutboxEntry is an entry in Session's single FIFO outbox.
type OutboxEntry struct {
	Kind      FrameKind
	WaiterID  uint64
	RequestID uint32
	AuthEpoch uint64
	Message   protocol.ClientMessage
}

// AuthSourceKind selects None/Static vs dynamic Fetcher.
type AuthSourceKind uint8

const (
	SourceStatic AuthSourceKind = iota
	SourceFetcher
)

// Config parameterizes a Session reducer without I/O or wall-clock dependencies.
type Config struct {
	SessionID            string
	NewSessionID         func() string
	AuthSource           AuthSourceKind
	InitialToken         protocol.AuthToken
	InitialNextRequestID uint32
	AuthRetryBudget      int
	StaticAuthErrorLimit int
	DialTimeout          time.Duration
	AuthFetchTimeout     time.Duration
	InactivityTimeout    time.Duration
	BackoffResetWindow   time.Duration
	Backoff              backoff.Backoff
}

// Session is the pure synchronous reducer driving convex-go's protocol and connection lifecycle.
type Session struct {
	cfg  Config
	core *Core

	phase          ConnPhase
	authResolution AuthResolution
	authSource     AuthSourceKind
	desiredStatic  protocol.AuthToken
	activeToken    protocol.AuthToken

	connID          uint64
	connectionCount uint32
	authGen         uint64
	authEpoch       uint64
	sessionID       string
	lastCloseReason string

	readActive  bool
	writeActive bool

	immediateReconnect   bool
	inBandRefreshing     bool
	inBandRetryPending   bool
	forceNextAuthRefresh bool

	authBackoff           backoff.Backoff
	authRetryCount        int
	consecutiveAuthErrors int

	pubConnState PublicConnectionState
	pubEpoch     uint64
	pubAuthState PublicAuthState

	// Single FIFO outbox + optional fence boundary.
	outbox      []*OutboxEntry
	fenceActive bool
	fenceIdx    int

	// Active request waiters (WaiterID -> present); removed when canceled.
	activeWaiters map[uint64]struct{}
}

// Event is an input into Session.Step.
type Event interface {
	isEvent()
}

type EvStart struct{}
type EvDialConnected struct{ ConnID uint64 }
type EvDialFailed struct {
	ConnID uint64
	Reason string
}
type EvDialTimeout struct{ ConnID uint64 }
type EvAuthFetched struct {
	ConnID  uint64
	AuthGen uint64
	Success bool
	Token   protocol.AuthToken
	ErrType string
}
type EvAuthFetchTimeout struct {
	ConnID  uint64
	AuthGen uint64
}
type EvAuthRetryFired struct {
	ConnID  uint64
	AuthGen uint64
}
type EvServerMessage struct {
	ConnID  uint64
	Message protocol.ServerMessage
}
type EvReadExited struct {
	ConnID uint64
	Reason string
}
type EvWriteExited struct {
	ConnID uint64
	Reason string
}
type EvInactivityTimeout struct{ ConnID uint64 }
type EvBackoffFired struct{}
type EvBackoffResetFired struct{ ConnID uint64 }
type EvClose struct{}

type EvSetAuthStatic struct{ Token protocol.AuthToken }
type EvSetAuthFetcher struct{}
type EvRefreshAuth struct{}
type EvReconnect struct{ Reason string }

type EvSubscribe struct {
	UdfPath protocol.UdfPath
	Args    protocol.Value
	SubID   *uint64
}
type EvUnsubscribe struct{ SubID uint64 }
type EvRequest struct {
	Type       RequestType
	UdfPath    protocol.UdfPath
	Args       protocol.Value
	OnlineOnly bool
}
type EvCancelWaiter struct{ WaiterID uint64 }

func (EvStart) isEvent()             {}
func (EvDialConnected) isEvent()     {}
func (EvDialFailed) isEvent()        {}
func (EvDialTimeout) isEvent()       {}
func (EvAuthFetched) isEvent()       {}
func (EvAuthFetchTimeout) isEvent()  {}
func (EvAuthRetryFired) isEvent()    {}
func (EvServerMessage) isEvent()     {}
func (EvReadExited) isEvent()        {}
func (EvWriteExited) isEvent()       {}
func (EvInactivityTimeout) isEvent() {}
func (EvBackoffFired) isEvent()      {}
func (EvBackoffResetFired) isEvent() {}
func (EvClose) isEvent()             {}
func (EvSetAuthStatic) isEvent()     {}
func (EvSetAuthFetcher) isEvent()    {}
func (EvRefreshAuth) isEvent()       {}
func (EvReconnect) isEvent()         {}
func (EvSubscribe) isEvent()         {}
func (EvUnsubscribe) isEvent()       {}
func (EvRequest) isEvent()           {}
func (EvCancelWaiter) isEvent()      {}

// Effect is a declarative side effect returned by Session.Step for execution by loop.
type Effect interface {
	isEffect()
}

type EffStartDial struct {
	ConnID          uint64
	SessionID       string
	ConnectionCount uint32
	LastCloseReason string
	MaxObservedTS   *protocol.Timestamp
}
type EffCancelConn struct{ ConnID uint64 }
type EffCloseStaleConn struct{ ConnID uint64 }
type EffStartAuthFetch struct {
	ConnID       uint64
	AuthGen      uint64
	ForceRefresh bool
}
type EffArmTimer struct {
	Kind   TimerKind
	ConnID uint64
	Gen    uint64
	Delay  time.Duration
}
type EffStopTimer struct{ Kind TimerKind }
type EffNotifyRequest struct {
	WaiterID uint64
	Outcome  RequestOutcome
}
type EffNotifySubscriber struct {
	SubscriberID uint64
	Outcome      FunctionOutcome
	TS           protocol.Timestamp
}
type EffNotifyWatchAll struct {
	Snapshot map[uint64]FunctionOutcome
	TS       protocol.Timestamp
}
type EffEmitConnectionState struct{ Event ConnectionEvent }
type EffLog struct {
	Level   string
	Message string
	ErrType string
}
type EffSubscribeCreated struct {
	SubscriberID uint64
	Cached       *FunctionOutcome
	CachedTS     protocol.Timestamp
}
type EffRequestCreated struct {
	WaiterID uint64
}
type EffRequestRejected struct {
	Kind RequestFailureKind
}
type EffClosed struct{}

func (EffStartDial) isEffect()           {}
func (EffCancelConn) isEffect()          {}
func (EffCloseStaleConn) isEffect()      {}
func (EffStartAuthFetch) isEffect()      {}
func (EffArmTimer) isEffect()            {}
func (EffStopTimer) isEffect()           {}
func (EffNotifyRequest) isEffect()       {}
func (EffNotifySubscriber) isEffect()    {}
func (EffNotifyWatchAll) isEffect()      {}
func (EffEmitConnectionState) isEffect() {}
func (EffLog) isEffect()                 {}
func (EffSubscribeCreated) isEffect()    {}
func (EffRequestCreated) isEffect()      {}
func (EffRequestRejected) isEffect()     {}
func (EffClosed) isEffect()              {}

// NewSession constructs a Session reducer starting with authEpoch = 1.
func NewSession(cfg Config) *Session {
	if cfg.AuthRetryBudget <= 0 {
		cfg.AuthRetryBudget = 3
	}
	if cfg.StaticAuthErrorLimit <= 0 {
		cfg.StaticAuthErrorLimit = 3
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 15 * time.Second
	}
	if cfg.AuthFetchTimeout <= 0 {
		cfg.AuthFetchTimeout = 15 * time.Second
	}
	if cfg.InactivityTimeout <= 0 {
		cfg.InactivityTimeout = 30 * time.Second
	}
	if cfg.BackoffResetWindow <= 0 {
		cfg.BackoffResetWindow = time.Second
	}
	if cfg.InitialToken.Kind() == 0 && !cfg.InitialToken.IsValid() {
		cfg.InitialToken = protocol.NoToken()
	}

	initAuthState := PublicAuthNone
	if cfg.AuthSource == SourceStatic && cfg.InitialToken.Kind() != protocol.AuthKindNone {
		initAuthState = PublicAuthAuthenticated
	}

	core := NewCore()
	core.nextRequestID = cfg.InitialNextRequestID

	return &Session{
		cfg:             cfg,
		core:            core,
		phase:           PhaseDialing,
		authResolution:  AuthResolved,
		authSource:      cfg.AuthSource,
		desiredStatic:   cfg.InitialToken.Clone(),
		activeToken:     protocol.NoToken(),
		authBackoff:     cfg.Backoff,
		connID:          1,
		authEpoch:       1,
		sessionID:       cfg.SessionID,
		lastCloseReason: "InitialConnect",
		pubConnState:    PublicConnecting,
		pubEpoch:        1,
		pubAuthState:    initAuthState,
		activeWaiters:   make(map[uint64]struct{}),
	}
}

// Phase returns the current transport phase.
func (s *Session) Phase() ConnPhase { return s.phase }

// AuthResolution returns the current orthogonal auth substate.
func (s *Session) AuthResolution() AuthResolution { return s.authResolution }

// ConnID returns the active connection generation ID.
func (s *Session) ConnID() uint64 { return s.connID }

// AuthEpoch returns the current auth epoch (starts at 1).
func (s *Session) AuthEpoch() uint64 { return s.authEpoch }

// FenceActive reports whether outbox forwarding is currently paused behind authFence.
func (s *Session) FenceActive() bool { return s.fenceActive }

// MaxObservedTimestamp returns the highest timestamp observed by Core.
func (s *Session) MaxObservedTimestamp() *protocol.Timestamp {
	return s.core.MaxObservedTimestamp()
}

// SessionID returns the active Convex session ID.
func (s *Session) SessionID() string { return s.sessionID }

// CanAdmitOnlineRequest reports whether an online-only mutation can be admitted immediately
// without offline queueing, pending auth resolution, or awaiting session rotation.
func (s *Session) CanAdmitOnlineRequest() bool {
	return s.phase == PhaseConnected &&
		s.authResolution == AuthResolved &&
		s.pubAuthState == PublicAuthAuthenticated &&
		!s.core.rotatingSession &&
		s.core.nextRequestID < MaxRequestIDBeforeRotation
}

// ConnectionState returns current public state.
func (s *Session) ConnectionState() ConnectionEvent {
	return ConnectionEvent{
		State:     s.pubConnState,
		Epoch:     s.pubEpoch,
		AuthState: s.pubAuthState,
	}
}

// Snapshot returns the current consistent WatchAll snapshot and logical timestamp
// when connected, auth-resolved, and past any sync barrier.
func (s *Session) Snapshot() (map[uint64]FunctionOutcome, protocol.Timestamp, bool) {
	if s.phase != PhaseConnected || s.authResolution != AuthResolved || !s.core.barrierSatisfied() {
		return nil, 0, false
	}
	return s.core.buildSnapshot(s.authEpoch), s.core.remoteVersion.TS, true
}

// NextReady returns the head frame ready for unbuffered writeCh handoff (never past authFence).
func (s *Session) NextReady() (*OutboxEntry, bool) {
	if s.phase != PhaseConnected {
		return nil, false
	}
	limit := len(s.outbox)
	if s.fenceActive {
		limit = s.fenceIdx
	}
	if limit <= 0 || len(s.outbox) == 0 {
		return nil, false
	}
	return s.outbox[0], true
}

// PopReady pops the head frame after unbuffered writeCh handoff and marks sticky EverAttempted.
func (s *Session) PopReady() *OutboxEntry {
	if len(s.outbox) == 0 {
		return nil
	}
	entry := s.outbox[0]
	s.outbox = s.outbox[1:]
	if s.fenceActive && s.fenceIdx > 0 {
		s.fenceIdx--
	}
	if entry.Kind == FrameRequest {
		if req, ok := s.core.requests[entry.WaiterID]; ok {
			req.EverAttempted = true
		}
	}
	return entry
}

// Step processes one event synchronously and returns resulting side effects.
func (s *Session) Step(ev Event) []Effect {
	if s.phase == PhaseClosed {
		return nil
	}
	var eff []Effect

	switch e := ev.(type) {
	case EvStart:
		eff = append(eff,
			EffArmTimer{Kind: TimerDial, ConnID: s.connID, Delay: s.cfg.DialTimeout},
			EffStartDial{
				ConnID:          s.connID,
				SessionID:       s.sessionID,
				ConnectionCount: s.connectionCount,
				LastCloseReason: s.lastCloseReason,
				MaxObservedTS:   s.core.MaxObservedTimestamp(),
			},
		)

	case EvClose:
		return s.enterClosed()

	case EvDialConnected:
		if e.ConnID != s.connID || s.phase != PhaseDialing {
			return []Effect{EffCloseStaleConn(e)}
		}
		eff = append(eff, EffStopTimer{Kind: TimerDial})
		s.readActive = true
		s.writeActive = true
		eff = append(eff, EffArmTimer{Kind: TimerInactivity, ConnID: s.connID, Delay: s.cfg.InactivityTimeout})

		if s.authSource == SourceStatic {
			s.forceNextAuthRefresh = false
			tok := s.desiredStatic.Clone()
			eff = append(eff, s.replayAndEnterConnected(tok, AuthResolved)...)
		} else {
			forceRefresh := s.connectionCount > 0 || s.forceNextAuthRefresh
			s.forceNextAuthRefresh = false
			s.phase = PhaseHandshaking
			s.authGen++
			eff = append(eff,
				EffArmTimer{Kind: TimerAuthFetch, ConnID: s.connID, Gen: s.authGen, Delay: s.cfg.AuthFetchTimeout},
				EffStartAuthFetch{ConnID: s.connID, AuthGen: s.authGen, ForceRefresh: forceRefresh},
			)
		}

	case EvDialFailed:
		if e.ConnID != s.connID || s.phase != PhaseDialing {
			return nil
		}
		eff = append(eff, EffStopTimer{Kind: TimerDial}, EffCancelConn{ConnID: s.connID})
		s.lastCloseReason = e.Reason
		eff = append(eff, s.enterBackoff()...)

	case EvDialTimeout:
		if e.ConnID != s.connID || s.phase != PhaseDialing {
			return nil
		}
		eff = append(eff, EffCancelConn{ConnID: s.connID})
		s.lastCloseReason = "DialTimeout"
		eff = append(eff, s.enterBackoff()...)

	case EvAuthFetched:
		if e.ConnID != s.connID || e.AuthGen != s.authGen || !s.isAwaitingAuth() {
			return nil
		}
		eff = append(eff, EffStopTimer{Kind: TimerAuthFetch})
		eff = append(eff, s.handleAuthOutcome(e.Success, e.Token, e.ErrType)...)

	case EvAuthFetchTimeout:
		if e.ConnID != s.connID || e.AuthGen != s.authGen || !s.isAwaitingAuth() {
			return nil
		}
		eff = append(eff, s.handleAuthOutcome(false, protocol.NoToken(), "AuthFetchTimeout")...)

	case EvAuthRetryFired:
		if e.ConnID != s.connID || s.phase != PhaseConnected {
			return nil
		}
		if s.authResolution == AuthRetrying {
			s.authGen++
			eff = append(eff,
				EffArmTimer{Kind: TimerAuthFetch, ConnID: s.connID, Gen: s.authGen, Delay: s.cfg.AuthFetchTimeout},
				EffStartAuthFetch{ConnID: s.connID, AuthGen: s.authGen, ForceRefresh: true},
			)
		} else if s.authResolution == AuthResolved && s.inBandRetryPending && e.AuthGen == s.authGen {
			s.inBandRetryPending = false
			s.inBandRefreshing = true
			s.authGen++
			eff = append(eff,
				EffArmTimer{Kind: TimerAuthFetch, ConnID: s.connID, Gen: s.authGen, Delay: s.cfg.AuthFetchTimeout},
				EffStartAuthFetch{ConnID: s.connID, AuthGen: s.authGen, ForceRefresh: true},
			)
		}

	case EvServerMessage:
		if e.ConnID != s.connID || (s.phase != PhaseHandshaking && s.phase != PhaseConnected) {
			return nil
		}
		eff = append(eff, EffArmTimer{Kind: TimerInactivity, ConnID: s.connID, Delay: s.cfg.InactivityTimeout})
		eff = append(eff, s.handleServerMessage(e.Message)...)

	case EvReadExited:
		if e.ConnID != s.connID {
			return nil
		}
		s.readActive = false
		eff = append(eff, s.onPumpExited(e.Reason)...)

	case EvWriteExited:
		if e.ConnID != s.connID {
			return nil
		}
		s.writeActive = false
		eff = append(eff, s.onPumpExited(e.Reason)...)

	case EvInactivityTimeout:
		if e.ConnID != s.connID || (s.phase != PhaseHandshaking && s.phase != PhaseConnected) {
			return nil
		}
		eff = append(eff, s.enterDraining("InactiveServer")...)

	case EvBackoffFired:
		if s.phase != PhaseBackoff {
			return nil
		}
		eff = append(eff, s.startImmediateDial()...)

	case EvBackoffResetFired:
		if e.ConnID != s.connID || s.phase != PhaseConnected || s.authResolution != AuthResolved || !s.core.barrierSatisfied() {
			return nil
		}
		s.cfg.Backoff.Reset()

	case EvSetAuthStatic:
		eff = append(eff, s.handleSetAuthStatic(e.Token)...)

	case EvSetAuthFetcher:
		eff = append(eff, s.handleSetAuthFetcher()...)

	case EvRefreshAuth:
		eff = append(eff, s.handleRefreshAuth()...)

	case EvReconnect:
		eff = append(eff, s.handleReconnect(e.Reason)...)

	case EvSubscribe:
		eff = append(eff, s.handleSubscribe(e)...)

	case EvUnsubscribe:
		msg, _ := s.core.unsubscribe(e.SubID, s.phase == PhaseConnected)
		if msg != nil {
			s.appendQueryModification(*msg)
		}

	case EvRequest:
		if e.OnlineOnly && (e.Type != RequestMutation || !s.CanAdmitOnlineRequest()) {
			return []Effect{EffRequestRejected{Kind: FailUnavailable}}
		}
		req := s.core.prepareRequest(e.Type, e.UdfPath, e.Args, s.authEpoch, e.OnlineOnly)
		s.activeWaiters[req.WaiterID] = struct{}{}
		eff = append(eff, EffRequestCreated{WaiterID: req.WaiterID})
		if s.phase == PhaseConnected {
			if req.RequestIDAssigned {
				s.outbox = append(s.outbox, &OutboxEntry{
					Kind:      FrameRequest,
					WaiterID:  req.WaiterID,
					RequestID: req.RequestID,
					AuthEpoch: req.AuthEpoch,
					Message:   req.buildWireMessage(),
				})
			}
			eff = append(eff, s.maybeRotateSessionOnDrain()...)
		}

	case EvCancelWaiter:
		eff = append(eff, s.handleCancelWaiter(e.WaiterID)...)
	}

	return eff
}

func (s *Session) emitConnEvent(state PublicConnectionState, authState PublicAuthState) []Effect {
	s.pubConnState = state
	s.pubAuthState = authState
	s.pubEpoch++
	return []Effect{EffEmitConnectionState{Event: ConnectionEvent{
		State:     state,
		Epoch:     s.pubEpoch,
		AuthState: authState,
	}}}
}

func (s *Session) authStateForToken(tok protocol.AuthToken) PublicAuthState {
	if tok.Kind() == protocol.AuthKindNone {
		return PublicAuthNone
	}
	return PublicAuthAuthenticated
}

func (s *Session) appendQueryModification(msg protocol.ModifyQuerySetMessage) {
	entry := &OutboxEntry{
		Kind:    FrameModifyQuerySet,
		Message: msg,
	}
	// In AuthRetrying, public ModifyQuerySet bypasses the Mutation/Action fence (N4);
	// in AuthResolving, all new frames stay behind the fence.
	if s.fenceActive && s.authResolution == AuthRetrying {
		s.outbox = slices.Insert(s.outbox, s.fenceIdx, entry)
		s.fenceIdx++
		return
	}
	s.outbox = append(s.outbox, entry)
}

func (s *Session) handleSubscribe(e EvSubscribe) []Effect {
	allowCache := s.phase == PhaseConnected && (s.authResolution == AuthResolved || s.authResolution == AuthRetrying)
	subID, cached, cachedTS, msg, err := s.core.subscribe(e.UdfPath, e.Args, s.phase == PhaseConnected, allowCache, s.authEpoch)
	if err != nil {
		return []Effect{EffLog{Level: "error", Message: "subscribe query token error", ErrType: fmt.Sprintf("%T", err)}}
	}
	if msg != nil {
		s.appendQueryModification(*msg)
	}
	return []Effect{EffSubscribeCreated{SubscriberID: subID, Cached: cached, CachedTS: cachedTS}}
}

func (s *Session) removeFromOutbox(waiterID uint64) {
	for i, entry := range s.outbox {
		if entry.Kind == FrameRequest && entry.WaiterID == waiterID {
			s.outbox = append(s.outbox[:i], s.outbox[i+1:]...)
			if s.fenceActive && i < s.fenceIdx {
				s.fenceIdx--
			}
			return
		}
	}
}

func (s *Session) handleCancelWaiter(waiterID uint64) []Effect {
	delete(s.activeWaiters, waiterID)
	req, ok := s.core.requests[waiterID]
	if !ok || req.EverAttempted {
		return nil
	}
	// Only cancel and physically purge requests not yet handed to writePump (M1 / N2).
	s.removeFromOutbox(waiterID)
	s.core.removeRequest(req)
	return s.maybeRotateSessionOnDrain()
}

func (s *Session) handleSetAuthStatic(tok protocol.AuthToken) []Effect {
	var eff []Effect
	s.authSource = SourceStatic
	s.desiredStatic = tok.Clone()
	s.inBandRefreshing = false
	s.inBandRetryPending = false
	s.forceNextAuthRefresh = false
	s.authGen++
	s.authEpoch++
	s.authBackoff.Reset()
	s.consecutiveAuthErrors = 0
	s.authRetryCount = 0
	s.core.clearLatestResults()

	newAuthState := s.authStateForToken(tok)

	switch s.phase {
	case PhaseDialing, PhaseDraining, PhaseBackoff:
		eff = append(eff, s.failStaleEpochPoint1()...)
		eff = append(eff, s.emitConnEvent(s.pubConnState, newAuthState)...)

	case PhaseHandshaking:
		eff = append(eff, EffStopTimer{Kind: TimerAuthFetch})
		eff = append(eff, s.replayAndEnterConnected(tok, AuthResolved)...)

	case PhaseConnected:
		eff = append(eff, EffStopTimer{Kind: TimerAuthFetch}, EffStopTimer{Kind: TimerAuthRetry})
		eff = append(eff, s.failStaleEpochPoint1()...)
		if s.authResolution != AuthResolved {
			eff = append(eff, s.resolveAuthFence(tok)...)
		} else {
			s.enqueueAuthenticate(tok)
		}
		s.authResolution = AuthResolved
		eff = append(eff, s.emitConnEvent(PublicConnected, newAuthState)...)
	}
	return eff
}

func (s *Session) handleSetAuthFetcher() []Effect {
	var eff []Effect
	s.authSource = SourceFetcher
	s.desiredStatic = protocol.NoToken()
	s.inBandRefreshing = false
	s.inBandRetryPending = false
	s.forceNextAuthRefresh = false
	s.authGen++
	s.authEpoch++
	s.authBackoff.Reset()
	s.consecutiveAuthErrors = 0
	s.authRetryCount = 0
	s.core.clearLatestResults()

	switch s.phase {
	case PhaseDialing, PhaseDraining, PhaseBackoff:
		eff = append(eff, s.failStaleEpochPoint1()...)
		eff = append(eff, s.emitConnEvent(s.pubConnState, PublicAuthNone)...)

	case PhaseHandshaking:
		eff = append(eff, s.failStaleEpochPoint1()...)
		eff = append(eff,
			EffArmTimer{Kind: TimerAuthFetch, ConnID: s.connID, Gen: s.authGen, Delay: s.cfg.AuthFetchTimeout},
			EffStartAuthFetch{ConnID: s.connID, AuthGen: s.authGen, ForceRefresh: false},
		)

	case PhaseConnected:
		eff = append(eff, EffStopTimer{Kind: TimerAuthRetry})
		eff = append(eff, s.failStaleEpochPoint1()...)
		if s.authResolution == AuthResolved {
			s.beginAuthResolution(s.activeToken.Kind() != protocol.AuthKindNone)
		}
		s.authResolution = AuthResolving
		// Keep PhaseConnected + StateConnected (N1): pre-fence frames continue flushing and ServerMessages run cleanly.
		eff = append(eff,
			EffArmTimer{Kind: TimerAuthFetch, ConnID: s.connID, Gen: s.authGen, Delay: s.cfg.AuthFetchTimeout},
			EffStartAuthFetch{ConnID: s.connID, AuthGen: s.authGen, ForceRefresh: false},
		)
	}
	return eff
}

func (s *Session) handleRefreshAuth() []Effect {
	if s.phase == PhaseClosed || s.authSource != SourceFetcher {
		return nil
	}
	switch s.phase {
	case PhaseDialing, PhaseDraining, PhaseBackoff:
		// Only PhaseDialing before first connect reads forceNextAuthRefresh; subsequent dials already force-refresh because connectionCount > 0.
		s.forceNextAuthRefresh = true
		return nil

	case PhaseHandshaking:
		s.forceNextAuthRefresh = false
		s.authGen++
		return []Effect{
			EffArmTimer{Kind: TimerAuthFetch, ConnID: s.connID, Gen: s.authGen, Delay: s.cfg.AuthFetchTimeout},
			EffStartAuthFetch{ConnID: s.connID, AuthGen: s.authGen, ForceRefresh: true},
		}

	case PhaseConnected:
		s.forceNextAuthRefresh = false
		s.inBandRetryPending = false
		s.authGen++
		if s.authResolution == AuthResolved {
			s.inBandRefreshing = true
		}
		return []Effect{
			EffStopTimer{Kind: TimerAuthRetry},
			EffArmTimer{Kind: TimerAuthFetch, ConnID: s.connID, Gen: s.authGen, Delay: s.cfg.AuthFetchTimeout},
			EffStartAuthFetch{ConnID: s.connID, AuthGen: s.authGen, ForceRefresh: true},
		}
	}
	return nil
}

func (s *Session) handleReconnect(reason string) []Effect {
	if s.phase == PhaseClosed {
		return nil
	}
	if reason == "" {
		reason = "Reconnect"
	}
	switch s.phase {
	case PhaseDialing:
		oldConnID := s.connID
		s.lastCloseReason = reason
		s.cfg.Backoff.Reset()
		eff := []Effect{
			EffStopTimer{Kind: TimerDial},
			EffCancelConn{ConnID: oldConnID},
		}
		return append(eff, s.startImmediateDial()...)

	case PhaseHandshaking, PhaseConnected:
		s.immediateReconnect = true
		s.cfg.Backoff.Reset()
		return s.enterDraining(reason)

	case PhaseDraining:
		s.immediateReconnect = true
		if s.lastCloseReason == "" {
			s.lastCloseReason = reason
		}
		s.cfg.Backoff.Reset()
		return nil

	case PhaseBackoff:
		s.lastCloseReason = reason
		s.cfg.Backoff.Reset()
		eff := []Effect{EffStopTimer{Kind: TimerBackoff}}
		return append(eff, s.startImmediateDial()...)
	}
	return nil
}

func (s *Session) startImmediateDial() []Effect {
	s.connID++
	s.connectionCount++
	s.phase = PhaseDialing
	return []Effect{
		EffArmTimer{Kind: TimerDial, ConnID: s.connID, Delay: s.cfg.DialTimeout},
		EffStartDial{
			ConnID:          s.connID,
			SessionID:       s.sessionID,
			ConnectionCount: s.connectionCount,
			LastCloseReason: s.lastCloseReason,
			MaxObservedTS:   s.core.MaxObservedTimestamp(),
		},
	}
}

func sameAuthIdentity(a, b protocol.AuthToken) bool {
	if a.Kind() != b.Kind() {
		return false
	}
	if a.Kind() == protocol.AuthKindAdmin {
		return a.ActingAs().Equal(b.ActingAs())
	}
	return true
}

func (s *Session) handleAuthOutcome(success bool, tok protocol.AuthToken, errType string) []Effect {
	wasInBand := s.inBandRefreshing
	s.inBandRefreshing = false
	s.inBandRetryPending = false

	var eff []Effect
	if success && tok.IsValid() {
		if !wasInBand && s.authResolution == AuthRetrying {
			// Clear any anonymous-phase query cache on recovery without splitting the active fetcher's authEpoch.
			s.core.clearLatestResults()
		}
		s.authBackoff.Reset()
		s.authRetryCount = 0
		s.consecutiveAuthErrors = 0
		newAuthState := s.authStateForToken(tok)

		if s.phase == PhaseHandshaking {
			eff = append(eff, s.replayAndEnterConnected(tok, AuthResolved)...)
		} else if wasInBand && s.authResolution == AuthResolved {
			if !sameAuthIdentity(s.activeToken, tok) {
				// Identity kind or Admin actingAs changed on RefreshAuth; isolate subsequent requests in a new authEpoch.
				s.authEpoch++
				s.core.clearLatestResults()
			}
			if tok.Kind() != protocol.AuthKindNone || s.activeToken.Kind() != protocol.AuthKindNone {
				s.enqueueAuthenticate(tok)
			}
			eff = append(eff, s.emitConnEvent(PublicConnected, newAuthState)...)
		} else {
			eff = append(eff, s.resolveAuthFence(tok)...)
			s.authResolution = AuthResolved
			eff = append(eff, s.emitConnEvent(PublicConnected, newAuthState)...)
		}
		return eff
	}

	// Fetch failed / panicked / timed out / returned invalid token (N4 / M5).
	if errType == "" {
		errType = "AuthFetchError"
	}
	eff = append(eff, EffLog{Level: "warn", Message: "auth token fetch failed", ErrType: errType})

	if wasInBand && s.phase == PhaseConnected && s.authResolution == AuthResolved {
		// Active token stays valid on the wire; stay AuthResolved so authResolution != AuthResolved => fenceActive holds,
		// and schedule a silent in-band retry without disturbing in-flight requests or incrementing authRetryCount.
		s.inBandRetryPending = true
		delay := s.authBackoff.Fail()
		eff = append(eff, EffArmTimer{Kind: TimerAuthRetry, ConnID: s.connID, Gen: s.authGen, Delay: delay})
		return eff
	}

	s.authRetryCount++

	if s.phase == PhaseHandshaking {
		// Clear stale pre-disconnect authenticated cache before falling back to anonymous AuthRetrying.
		s.core.clearLatestResults()
		eff = append(eff, s.replayAndEnterConnected(protocol.NoToken(), AuthRetrying)...)
		if s.authRetryCount >= s.cfg.AuthRetryBudget {
			eff = append(eff, s.failFencedRequestsWithError(FailAuthFailed)...)
		}
		delay := s.authBackoff.Fail()
		eff = append(eff, EffArmTimer{Kind: TimerAuthRetry, ConnID: s.connID, Gen: s.authGen, Delay: delay})
		return eff
	}

	s.authResolution = AuthRetrying
	s.hoistFencedQueryModifications()
	if s.authRetryCount >= s.cfg.AuthRetryBudget {
		eff = append(eff, s.failFencedRequestsWithError(FailAuthFailed)...)
	}
	if s.pubAuthState != PublicAuthFailed {
		eff = append(eff, s.emitConnEvent(PublicConnected, PublicAuthFailed)...)
	}
	delay := s.authBackoff.Fail()
	eff = append(eff, EffArmTimer{Kind: TimerAuthRetry, ConnID: s.connID, Gen: s.authGen, Delay: delay})
	return eff
}

// hoistFencedQueryModifications promotes any FrameModifyQuerySet queued behind authFence during
// AuthResolving ahead of fenceIdx (preserving their relative BaseVersion order) before AuthRetrying
// allows subsequent ModifyQuerySet frames to insert directly at fenceIdx.
func (s *Session) hoistFencedQueryModifications() {
	if !s.fenceActive || s.fenceIdx >= len(s.outbox) {
		return
	}
	head := slices.Clone(s.outbox[:s.fenceIdx])
	var tail []*OutboxEntry
	for _, entry := range s.outbox[s.fenceIdx:] {
		if entry.Kind == FrameModifyQuerySet {
			head = append(head, entry)
		} else {
			tail = append(tail, entry)
		}
	}
	s.fenceIdx = len(head)
	s.outbox = append(head, tail...)
}

func (s *Session) beginAuthResolution(revoke bool) {
	if revoke {
		s.enqueueAuthenticate(protocol.NoToken())
	}
	s.fenceActive = true
	s.fenceIdx = len(s.outbox)
}

func (s *Session) resolveAuthFence(tok protocol.AuthToken) []Effect {
	if !s.fenceActive {
		s.enqueueAuthenticate(tok)
		return nil
	}
	if tok.Kind() != protocol.AuthKindNone {
		baseVer := s.core.identityVersion
		s.core.identityVersion++
		s.core.elevateIdentityBarrier(s.core.identityVersion)
		s.activeToken = tok.Clone()
		entry := &OutboxEntry{
			Kind:      FrameAuthenticate,
			AuthEpoch: s.authEpoch,
			Message: protocol.AuthenticateMessage{
				BaseVersion: baseVer,
				Token:       tok.Clone(),
			},
		}
		s.outbox = slices.Insert(s.outbox, s.fenceIdx, entry)
		s.fenceActive = false
		s.fenceIdx = 0
		return nil
	}
	s.fenceActive = false
	s.fenceIdx = 0
	if !s.core.barrierSatisfied() {
		return nil
	}
	delta := s.core.publishRemoteForPending(s.authEpoch)
	var eff []Effect
	for _, u := range delta.subUpdates {
		eff = append(eff, EffNotifySubscriber{SubscriberID: u.subID, Outcome: u.outcome, TS: u.ts})
	}
	if len(delta.subUpdates) > 0 || len(delta.snapshot) > 0 {
		eff = append(eff, EffNotifyWatchAll{Snapshot: delta.snapshot, TS: delta.ts})
	}
	return eff
}

func (s *Session) enqueueAuthenticate(tok protocol.AuthToken) {
	baseVer := s.core.identityVersion
	s.core.identityVersion++
	s.core.elevateIdentityBarrier(s.core.identityVersion)
	s.activeToken = tok.Clone()
	s.outbox = append(s.outbox, &OutboxEntry{
		Kind:      FrameAuthenticate,
		AuthEpoch: s.authEpoch,
		Message: protocol.AuthenticateMessage{
			BaseVersion: baseVer,
			Token:       tok.Clone(),
		},
	})
}

func (s *Session) replayAndEnterConnected(tok protocol.AuthToken, targetAuthRes AuthResolution) []Effect {
	var eff []Effect
	// Unconditionally clear outbox (N6).
	s.outbox = nil
	s.fenceActive = false
	s.fenceIdx = 0

	// Fail any incomplete stale-epoch requests at replay time using sticky EverAttempted (N2).
	for _, req := range s.core.sortedRequests() {
		if req.Status != StatusCompleted && req.AuthEpoch != s.authEpoch {
			kind := FailAuthChangedBeforeSend
			if req.EverAttempted {
				kind = FailAuthChanged
			}
			s.core.removeRequest(req)
			eff = append(eff, s.notifyIfActive(req.WaiterID, RequestOutcome{Kind: kind})...)
		}
	}

	// Reassign compact wire QueryIDs 0..N-1 sorted by createdSeq (N6 / M4).
	activeQueries := s.core.sortedActiveQueries()
	clear(s.core.queriesByWireID)
	mods := make([]protocol.QuerySetModification, len(activeQueries))
	for idx, q := range activeQueries {
		wireID := uint32(idx)
		q.wireQueryID = wireID
		s.core.queriesByWireID[wireID] = q
		mods[idx] = protocol.QuerySetModification{
			Type:    protocol.QueryModAdd,
			QueryID: wireID,
			UdfPath: q.udfPath,
			Args:    q.args,
		}
	}
	s.core.nextWireQueryID = uint32(len(activeQueries))

	// Emit Authenticate (only if non-None) then unconditional ModifyQuerySet{0->1}.
	s.core.identityVersion = 0
	s.activeToken = protocol.NoToken()
	if tok.Kind() != protocol.AuthKindNone {
		s.outbox = append(s.outbox, &OutboxEntry{
			Kind:      FrameAuthenticate,
			AuthEpoch: s.authEpoch,
			Message: protocol.AuthenticateMessage{
				BaseVersion: 0,
				Token:       tok.Clone(),
			},
		})
		s.core.identityVersion = 1
		s.activeToken = tok.Clone()
	}

	s.core.querySetVersion = 1
	s.outbox = append(s.outbox, &OutboxEntry{
		Kind: FrameModifyQuerySet,
		Message: protocol.ModifyQuerySetMessage{
			BaseVersion:   0,
			NewVersion:    1,
			Modifications: mods,
		},
	})

	s.core.syncBarrier = protocol.StateVersion{
		QuerySet: 1,
		Identity: s.core.identityVersion,
	}
	s.core.syncBarrierActive = true

	// On handshake failure, place authFence strictly after ModifyQuerySet{0->1} and
	// before replayed requests so public queries proceed while requests wait for auth recovery.
	if targetAuthRes == AuthRetrying {
		s.fenceActive = true
		s.fenceIdx = len(s.outbox)
	}

	// Replay ongoing same-epoch mutations and unsent actions sorted ascending by WaiterID.
	for _, req := range s.core.sortedRequests() {
		if req.AuthEpoch != s.authEpoch {
			// Completed older-epoch mutation stays silently awaiting Transition past syncBarrier; do not resend.
			continue
		}
		if req.Type == RequestAction && req.EverAttempted {
			continue
		}
		if !req.RequestIDAssigned {
			if !s.core.rotatingSession && s.core.nextRequestID < MaxRequestIDBeforeRotation {
				req.RequestID = s.core.nextRequestID
				req.RequestIDAssigned = true
				s.core.nextRequestID++
				s.core.reqByWireID[req.RequestID] = req
			} else {
				continue
			}
		}
		s.outbox = append(s.outbox, &OutboxEntry{
			Kind:      FrameRequest,
			WaiterID:  req.WaiterID,
			RequestID: req.RequestID,
			AuthEpoch: req.AuthEpoch,
			Message:   req.buildWireMessage(),
		})
	}

	s.phase = PhaseConnected
	s.authResolution = targetAuthRes
	authState := s.authStateForToken(tok)
	if targetAuthRes == AuthRetrying {
		authState = PublicAuthFailed
	}
	eff = append(eff, s.emitConnEvent(PublicConnected, authState)...)
	return eff
}

func completedOutcome(req *Request, fallbackTS protocol.Timestamp) RequestOutcome {
	ts := fallbackTS
	if req.TS != nil {
		ts = *req.TS
	}
	return RequestOutcome{
		Kind:   FailFunctionOrOK(*req.Outcome),
		Result: *req.Outcome,
		TS:     ts,
	}
}

// failStaleEpochPoint1 handles N2/H1 Point 1 (on auth change):
// removes stale-epoch requests behind authFence (even if EverAttempted on a prior connection,
// because frames behind authFence have never been sent on the active connection) or queued while
// not in PhaseConnected. Older-epoch StatusCompleted mutations remain in Core awaiting Transition
// while their stale-epoch outbox frames are dropped.
func (s *Session) failStaleEpochPoint1() []Effect {
	var eff []Effect
	switch s.phase {
	case PhaseConnected:
		if !s.fenceActive {
			return nil
		}
		kept := slices.Clone(s.outbox[:s.fenceIdx])
		for _, entry := range s.outbox[s.fenceIdx:] {
			if entry.Kind == FrameRequest {
				req, ok := s.core.requests[entry.WaiterID]
				if !ok {
					continue
				}
				if req.AuthEpoch != s.authEpoch {
					if req.Status == StatusCompleted {
						// Drop stale-epoch wire replay frame; Core keeps req awaiting Transition.
						continue
					}
					kind := FailAuthChangedBeforeSend
					if req.EverAttempted {
						kind = FailAuthChanged
					}
					s.core.removeRequest(req)
					eff = append(eff, s.notifyIfActive(req.WaiterID, RequestOutcome{Kind: kind})...)
					continue
				}
			}
			kept = append(kept, entry)
		}
		s.outbox = kept
		return eff

	case PhaseDraining:
		// Wait for !readActive && !writeActive so onDisconnect executes with writePump happens-before.
		return nil

	default:
		// PhaseDialing / PhaseBackoff / PhaseHandshaking: no live prior-epoch RPCs in flight on wire;
		// fail all incomplete stale-epoch requests immediately using sticky EverAttempted (N2/H7).
		for _, req := range s.core.sortedRequests() {
			if req.Status != StatusCompleted && req.AuthEpoch != s.authEpoch {
				kind := FailAuthChangedBeforeSend
				if req.EverAttempted {
					kind = FailAuthChanged
				}
				s.core.removeRequest(req)
				eff = append(eff, s.notifyIfActive(req.WaiterID, RequestOutcome{Kind: kind})...)
			}
		}
		return eff
	}
}

func (s *Session) failFencedRequestsWithError(kind RequestFailureKind) []Effect {
	if !s.fenceActive {
		return nil
	}
	var eff []Effect
	kept := slices.Clone(s.outbox[:s.fenceIdx])
	for _, entry := range s.outbox[s.fenceIdx:] {
		if entry.Kind == FrameRequest {
			if req, ok := s.core.requests[entry.WaiterID]; ok && req.Status != StatusCompleted && (!req.EverAttempted || kind == FailAuthFailed) {
				s.core.removeRequest(req)
				eff = append(eff, s.notifyIfActive(req.WaiterID, RequestOutcome{Kind: kind})...)
				continue
			}
		}
		kept = append(kept, entry)
	}
	s.outbox = kept
	return eff
}

func (s *Session) handleServerMessage(msg protocol.ServerMessage) []Effect {
	var eff []Effect
	switch m := msg.(type) {
	case protocol.PingMessage:
		return nil

	case protocol.TransitionChunkMessage:
		return s.enterDraining("UnexpectedTransitionChunk")

	case protocol.FatalErrorMessage:
		return s.enterDraining("FatalError: " + m.Error)

	case protocol.AuthErrorMessage:
		s.consecutiveAuthErrors++
		if s.pubAuthState != PublicAuthFailed {
			eff = append(eff, s.emitConnEvent(s.pubConnState, PublicAuthFailed)...)
		}
		if s.authSource == SourceStatic && s.consecutiveAuthErrors >= s.cfg.StaticAuthErrorLimit {
			for _, req := range s.core.sortedRequests() {
				if req.Status != StatusCompleted {
					kind := FailAuthFailed
					if req.OnlineOnly {
						if req.EverAttempted {
							kind = FailUnknown
						} else {
							kind = FailUnavailable
						}
					}
					s.removeFromOutbox(req.WaiterID)
					s.core.removeRequest(req)
					eff = append(eff, s.notifyIfActive(req.WaiterID, RequestOutcome{Kind: kind})...)
				}
			}
		}
		eff = append(eff, s.enterDraining("AuthError")...)
		return eff

	case protocol.TransitionMessage:
		if s.phase == PhaseHandshaking {
			return s.enterDraining("UnexpectedTransitionDuringHandshake")
		}
		delta, err := s.core.applyTransition(m, s.authEpoch)
		if err != nil {
			return s.enterDraining(err.Error())
		}
		for _, line := range delta.logLines {
			eff = append(eff, EffLog{Level: "debug", Message: line})
		}
		if delta.crossed {
			s.consecutiveAuthErrors = 0
			for _, u := range delta.subUpdates {
				eff = append(eff, EffNotifySubscriber{SubscriberID: u.subID, Outcome: u.outcome, TS: u.ts})
			}
			eff = append(eff, EffNotifyWatchAll{Snapshot: delta.snapshot, TS: delta.ts})
			for _, c := range delta.completed {
				s.removeFromOutbox(c.waiterID)
				eff = append(eff, s.notifyIfActive(c.waiterID, c.outcome)...)
			}
			if s.authResolution == AuthResolved && s.cfg.Backoff.Failures() > 0 {
				eff = append(eff, EffArmTimer{Kind: TimerBackoffReset, ConnID: s.connID, Delay: s.cfg.BackoffResetWindow})
			}
			eff = append(eff, s.maybeRotateSessionOnDrain()...)
		}
		return eff

	case protocol.MutationResponseMessage:
		if s.phase == PhaseHandshaking {
			return s.enterDraining("UnexpectedMutationResponseDuringHandshake")
		}
		for _, line := range m.LogLines {
			eff = append(eff, EffLog{Level: "debug", Message: line})
		}
		completed, err := s.core.handleMutationResponse(m)
		if err != nil {
			return s.enterDraining(err.Error())
		}
		for _, c := range completed {
			s.removeFromOutbox(c.waiterID)
			eff = append(eff, s.notifyIfActive(c.waiterID, c.outcome)...)
		}
		eff = append(eff, s.maybeRotateSessionOnDrain()...)
		return eff

	case protocol.ActionResponseMessage:
		if s.phase == PhaseHandshaking {
			return s.enterDraining("UnexpectedActionResponseDuringHandshake")
		}
		for _, line := range m.LogLines {
			eff = append(eff, EffLog{Level: "debug", Message: line})
		}
		completed, err := s.core.handleActionResponse(m)
		if err != nil {
			return s.enterDraining(err.Error())
		}
		for _, c := range completed {
			s.removeFromOutbox(c.waiterID)
			eff = append(eff, s.notifyIfActive(c.waiterID, c.outcome)...)
		}
		eff = append(eff, s.maybeRotateSessionOnDrain()...)
		return eff
	}
	return eff
}

func (s *Session) maybeRotateSessionOnDrain() []Effect {
	if !s.core.rotatingSession || s.phase != PhaseConnected {
		return nil
	}
	if s.core.hasAttemptedRequests() {
		return nil
	}
	return s.enterDraining("SessionRequestIdRotation")
}

func (s *Session) enterDraining(reason string) []Effect {
	if s.phase == PhaseDraining || s.phase == PhaseBackoff || s.phase == PhaseClosed {
		return nil
	}
	if reason != "" {
		s.lastCloseReason = reason
	}
	s.phase = PhaseDraining
	s.authResolution = AuthResolved
	s.inBandRefreshing = false
	s.inBandRetryPending = false
	var eff []Effect
	eff = append(eff,
		EffStopTimer{Kind: TimerAuthFetch},
		EffStopTimer{Kind: TimerAuthRetry},
		EffStopTimer{Kind: TimerInactivity},
		EffStopTimer{Kind: TimerBackoffReset},
		EffCancelConn{ConnID: s.connID},
	)
	eff = append(eff, s.emitConnEvent(PublicConnecting, s.pubAuthState)...)
	for _, req := range s.core.sortedRequests() {
		if !req.OnlineOnly {
			continue
		}
		if req.Status == StatusCompleted && req.Outcome != nil {
			s.removeFromOutbox(req.WaiterID)
			s.core.removeRequest(req)
			eff = append(eff, s.notifyIfActive(req.WaiterID, completedOutcome(req, s.core.remoteVersion.TS))...)
			continue
		}
		if req.EverAttempted {
			// Notify the caller with FailUnknown immediately while keeping req in Core so
			// reconnect replays it with the same SessionID and RequestID unless authEpoch changes.
			eff = append(eff, s.notifyIfActive(req.WaiterID, RequestOutcome{Kind: FailUnknown})...)
		} else {
			s.removeFromOutbox(req.WaiterID)
			s.core.removeRequest(req)
			eff = append(eff, s.notifyIfActive(req.WaiterID, RequestOutcome{Kind: FailUnavailable})...)
		}
	}
	eff = append(eff, s.maybeFinishDraining()...)
	return eff
}

func (s *Session) maybeFinishDraining() []Effect {
	if s.phase != PhaseDraining || s.readActive || s.writeActive {
		return nil
	}
	eff := s.onDisconnect()
	if s.immediateReconnect {
		s.immediateReconnect = false
		eff = append(eff, s.startImmediateDial()...)
		return eff
	}
	eff = append(eff, s.enterBackoff()...)
	return eff
}

// onDisconnect implements H7/N2 immediate cleanup once draining completes (before backoff).
func (s *Session) onDisconnect() []Effect {
	var eff []Effect
	s.outbox = nil
	s.fenceActive = false
	s.fenceIdx = 0

	for _, req := range s.core.sortedRequests() {
		if req.Type == RequestAction && req.EverAttempted {
			s.core.removeRequest(req)
			eff = append(eff, s.notifyIfActive(req.WaiterID, RequestOutcome{Kind: FailActionInFlight})...)
			continue
		}
		if req.Status != StatusCompleted && req.AuthEpoch != s.authEpoch {
			kind := FailAuthChangedBeforeSend
			if req.EverAttempted {
				kind = FailAuthChanged
			}
			s.core.removeRequest(req)
			eff = append(eff, s.notifyIfActive(req.WaiterID, RequestOutcome{Kind: kind})...)
		}
	}

	s.core.remoteVersion = protocol.StateVersion{}
	clear(s.core.remoteQuerySet)
	clear(s.core.queriesByWireID)
	s.core.identityVersion = 0
	s.core.querySetVersion = 0
	s.core.syncBarrier = protocol.StateVersion{}
	s.core.syncBarrierActive = false
	s.activeToken = protocol.NoToken()

	if s.core.rotatingSession && !s.core.hasAttemptedRequests() {
		// Atomically rotate sessionId and reassign unattempted requests when resetting nextRequestID.
		if s.cfg.NewSessionID != nil {
			s.sessionID = s.cfg.NewSessionID()
		}
		clear(s.core.reqByWireID)
		for _, req := range s.core.requests {
			if req.Status != StatusCompleted && !req.EverAttempted {
				req.RequestIDAssigned = false
				req.RequestID = 0
			}
		}
		s.core.nextRequestID = 0
		s.core.rotatingSession = false
	}

	return eff
}

func (s *Session) enterBackoff() []Effect {
	s.phase = PhaseBackoff
	delay := s.cfg.Backoff.Fail()
	return []Effect{EffArmTimer{Kind: TimerBackoff, ConnID: s.connID, Delay: delay}}
}

func (s *Session) enterClosed() []Effect {
	connID := s.connID
	s.phase = PhaseClosed
	s.immediateReconnect = false
	s.inBandRefreshing = false
	s.inBandRetryPending = false
	s.forceNextAuthRefresh = false
	var eff []Effect
	eff = append(eff,
		EffStopTimer{Kind: TimerDial},
		EffStopTimer{Kind: TimerAuthFetch},
		EffStopTimer{Kind: TimerAuthRetry},
		EffStopTimer{Kind: TimerInactivity},
		EffStopTimer{Kind: TimerBackoff},
		EffStopTimer{Kind: TimerBackoffReset},
		EffCancelConn{ConnID: connID},
	)
	for _, req := range s.core.sortedRequests() {
		var out RequestOutcome
		if req.OnlineOnly && req.Status == StatusCompleted && req.Outcome != nil {
			out = completedOutcome(req, s.core.remoteVersion.TS)
		} else if req.OnlineOnly && req.EverAttempted {
			out = RequestOutcome{Kind: FailUnknown}
		} else {
			out = RequestOutcome{Kind: FailClientClosed}
		}
		eff = append(eff, s.notifyIfActive(req.WaiterID, out)...)
		s.core.removeRequest(req)
	}
	eff = append(eff, EffClosed{})
	return eff
}

func (s *Session) notifyIfActive(waiterID uint64, outcome RequestOutcome) []Effect {
	if _, ok := s.activeWaiters[waiterID]; !ok {
		return nil
	}
	delete(s.activeWaiters, waiterID)
	return []Effect{EffNotifyRequest{WaiterID: waiterID, Outcome: outcome}}
}

func (s *Session) isAwaitingAuth() bool {
	return s.phase == PhaseHandshaking || (s.phase == PhaseConnected && (s.authResolution != AuthResolved || s.inBandRefreshing))
}

func (s *Session) onPumpExited(reason string) []Effect {
	switch s.phase {
	case PhaseHandshaking, PhaseConnected:
		return s.enterDraining(reason)
	case PhaseDraining:
		return s.maybeFinishDraining()
	default:
		return nil
	}
}
