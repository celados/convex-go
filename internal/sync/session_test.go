package sync_test

import (
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/celados/convex-go/internal/backoff"
	"github.com/celados/convex-go/internal/protocol"
	csync "github.com/celados/convex-go/internal/sync"
)

func mustPath(t *testing.T, s string) protocol.UdfPath {
	t.Helper()
	p, err := protocol.ParseUdfPath(s)
	if err != nil {
		t.Fatalf("ParseUdfPath(%q): %v", s, err)
	}
	return p
}

func mustUserTok(t *testing.T, jwt string) protocol.AuthToken {
	t.Helper()
	tok, err := protocol.UserToken(jwt)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func newTestSession(t *testing.T, source csync.AuthSourceKind, tok protocol.AuthToken) *csync.Session {
	t.Helper()
	seq := 0
	s := csync.NewSession(csync.Config{
		SessionID:            "sess-0",
		NewSessionID:         func() string { seq++; return fmt.Sprintf("sess-%d", seq) },
		AuthSource:           source,
		InitialToken:         tok,
		AuthRetryBudget:      3,
		StaticAuthErrorLimit: 3,
		DialTimeout:          15 * time.Second,
		AuthFetchTimeout:     15 * time.Second,
		InactivityTimeout:    30 * time.Second,
		BackoffResetWindow:   time.Second,
		Backoff:              backoff.New(100*time.Millisecond, 15*time.Second, func() float64 { return 0.5 }),
	})
	s.Step(csync.EvStart{})
	return s
}

func drainReady(s *csync.Session) []*csync.OutboxEntry {
	var out []*csync.OutboxEntry
	for {
		if _, ok := s.NextReady(); !ok {
			return out
		}
		out = append(out, s.PopReady())
	}
}

func mkTransition(startQS, startID uint32, startTS uint64, endQS, endID uint32, endTS uint64, mods ...protocol.StateModification) protocol.TransitionMessage {
	return protocol.TransitionMessage{
		StartVersion:  protocol.StateVersion{QuerySet: startQS, Identity: startID, TS: protocol.Timestamp(startTS)},
		EndVersion:    protocol.StateVersion{QuerySet: endQS, Identity: endID, TS: protocol.Timestamp(endTS)},
		Modifications: mods,
	}
}

func TestSubscriptionDedupAndCleanup(t *testing.T) {
	s := newTestSession(t, csync.SourceStatic, protocol.NoToken())
	s.Step(csync.EvDialConnected{ConnID: 1})
	ready := drainReady(s)
	if len(ready) != 1 {
		t.Fatalf("expected initial MQS{0->1}, got %d frames", len(ready))
	}
	s.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: mkTransition(0, 0, 0, 1, 0, 1),
	})

	p := mustPath(t, "items:list")
	args := protocol.Object(nil)
	e1 := s.Step(csync.EvSubscribe{UdfPath: p, Args: args})
	sub1 := e1[0].(csync.EffSubscribeCreated).SubscriberID
	ready = drainReady(s)
	if len(ready) != 1 {
		t.Fatalf("expected MQS Add, got %d", len(ready))
	}
	mqsAdd := ready[0].Message.(protocol.ModifyQuerySetMessage)
	qWireID := mqsAdd.Modifications[0].QueryID

	// Deliver initial query result
	s.Step(csync.EvServerMessage{
		ConnID: 1,
		Message: mkTransition(1, 0, 1, 2, 0, 2, protocol.StateModification{
			Kind:    protocol.StateModQueryUpdated,
			QueryID: qWireID,
			Value:   protocol.Int64(99),
		}),
	})

	// Second subscribe to same query deduplicates and returns cached result
	e2 := s.Step(csync.EvSubscribe{UdfPath: p, Args: args})
	created2 := e2[0].(csync.EffSubscribeCreated)
	if created2.Cached == nil || !created2.Cached.Value.Equal(protocol.Int64(99)) {
		t.Fatalf("expected cached Int64(99), got %+v", created2.Cached)
	}
	if len(drainReady(s)) != 0 {
		t.Fatal("duplicate subscribe must not emit MQS")
	}

	// Unsubscribe first keeps query alive; unsubscribe last sends Remove and clears cache
	s.Step(csync.EvUnsubscribe{SubID: sub1})
	if len(drainReady(s)) != 0 {
		t.Fatal("first unsubscribe must not emit Remove")
	}
	s.Step(csync.EvUnsubscribe{SubID: created2.SubscriberID})
	rem := drainReady(s)
	if len(rem) != 1 {
		t.Fatalf("last unsubscribe must emit MQS Remove, got %d", len(rem))
	}

	// Re-subscribing after last drop must NOT see stale cached value
	e3 := s.Step(csync.EvSubscribe{UdfPath: p, Args: args})
	if e3[0].(csync.EffSubscribeCreated).Cached != nil {
		t.Fatal("cache must be cleared when last subscriber dropped")
	}
}

func TestOrthogonalAuthFenceAndSyncBarrierN1N2N3(t *testing.T) {
	tokA := mustUserTok(t, "jwt-A")
	tokB := mustUserTok(t, "jwt-B")
	s := newTestSession(t, csync.SourceStatic, tokA)
	s.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(s) // Auth(A), MQS(0->1)

	// Bring server to {1, 1, 10}
	s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 1, 10)})

	// Subscribe to users:me as User A and populate cache
	mePath := mustPath(t, "users:me")
	effSub := s.Step(csync.EvSubscribe{UdfPath: mePath, Args: protocol.Object(nil)})
	subA := effSub[0].(csync.EffSubscribeCreated).SubscriberID
	_ = subA
	addMsg := drainReady(s)[0].Message.(protocol.ModifyQuerySetMessage)
	wireQID := addMsg.Modifications[0].QueryID
	userAVal, _ := protocol.NewString("user-A-secret")
	s.Step(csync.EvServerMessage{
		ConnID: 1,
		Message: mkTransition(1, 1, 10, 2, 1, 20, protocol.StateModification{
			Kind:    protocol.StateModQueryUpdated,
			QueryID: wireQID,
			Value:   userAVal,
		}),
	})

	// Queue MutationA1 BEFORE switching to fetcher, NOT yet popped!
	mutPath := mustPath(t, "tasks:create")
	effReq := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mutPath, Args: protocol.Object(nil)})
	wA1 := effReq[0].(csync.EffRequestCreated).WaiterID

	// Runtime SetAuthFetcher(fB): stays PhaseConnected (no StateConnecting!), emits Auth(None) behind MutA1, raises fence!
	effSwap := s.Step(csync.EvSetAuthFetcher{})
	if s.Phase() != csync.PhaseConnected || s.AuthResolution() != csync.AuthResolving {
		t.Fatalf("expected PhaseConnected + AuthResolving, got %v / %v", s.Phase(), s.AuthResolution())
	}
	for _, e := range effSwap {
		if ce, ok := e.(csync.EffEmitConnectionState); ok && ce.Event.State == csync.PublicConnecting {
			t.Fatal("runtime SetAuthFetcher must NOT emit fake StateConnecting (N1)")
		}
	}

	// Queue MutB2 behind fence while AuthResolving
	effReqB := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mutPath, Args: protocol.Object(nil)})
	wB2 := effReqB[0].(csync.EffRequestCreated).WaiterID

	// Only frames BEFORE fence are ready: MutA1, then Auth(None)! MutB2 is fenced!
	preFence := drainReady(s)
	if len(preFence) != 2 {
		t.Fatalf("expected 2 pre-fence frames [MutA1, Auth(None)], got %d", len(preFence))
	}
	if _, ok := preFence[0].Message.(protocol.MutationMessage); !ok {
		t.Fatalf("frame 0 must be MutA1, got %T", preFence[0].Message)
	}
	authNone, ok := preFence[1].Message.(protocol.AuthenticateMessage)
	if !ok || authNone.Token.Kind() != protocol.AuthKindNone || authNone.BaseVersion != 1 {
		t.Fatalf("frame 1 must be Auth(None) baseVersion=1, got %+v", preFence[1].Message)
	}
	if _, more := s.NextReady(); more {
		t.Fatal("post-fence MutB2 must remain held behind authFence")
	}

	// MutA1 response arrives while still AuthResolving -> must NOT teardown or stall (N1)!
	mutA1ReqID := preFence[0].RequestID
	s.Step(csync.EvServerMessage{
		ConnID: 1,
		Message: protocol.MutationResponseMessage{
			RequestID: mutA1ReqID,
			Success:   true,
			Value:     protocol.Null(),
		},
	})
	_ = wA1

	// Stale old-identity Transition arrives while syncBarrier.identity == 2 (from Auth(None)):
	// N3: MUST NOT leak User A's value to WatchAll or new Subscribe("users:me")!
	effStaleTr := s.Step(csync.EvServerMessage{
		ConnID: 1,
		Message: mkTransition(2, 1, 20, 2, 1, 25, protocol.StateModification{
			Kind:    protocol.StateModQueryUpdated,
			QueryID: wireQID,
			Value:   userAVal,
		}),
	})
	for _, e := range effStaleTr {
		if _, isSub := e.(csync.EffNotifySubscriber); isSub {
			t.Fatal("stale-identity Transition leaked subscriber update past syncBarrier (N3)")
		}
		if _, isWA := e.(csync.EffNotifyWatchAll); isWA {
			t.Fatal("stale-identity Transition leaked WatchAll snapshot past syncBarrier (N3)")
		}
	}

	// Switch to static C while MutB2 is still behind fence -> MutB2 physically deleted + ErrAuthChangedBeforeSend (N2)
	tokC := mustUserTok(t, "jwt-C")
	effSetC := s.Step(csync.EvSetAuthStatic{Token: tokC})
	var gotB2BeforeSend bool
	for _, e := range effSetC {
		if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == wB2 && n.Outcome.Kind == csync.FailAuthChangedBeforeSend {
			gotB2BeforeSend = true
		}
	}
	if !gotB2BeforeSend {
		t.Fatal("expected MutB2 behind fence to fail with ErrAuthChangedBeforeSend (N2)")
	}
	postC := drainReady(s)
	if len(postC) != 1 {
		t.Fatalf("expected only Auth(C) after deleting MutB2 (MutB2 must never hit wire), got %d frames", len(postC))
	}
	authC := postC[0].Message.(protocol.AuthenticateMessage)
	if !authC.Token.Equal(tokC) || authC.BaseVersion != 2 {
		t.Fatalf("expected Auth(C) baseVersion=2, got %+v", authC)
	}
	_ = tokB
}

func TestHandshakeFailureAuthRetryingAndN4Fence(t *testing.T) {
	s := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	s.Step(csync.EvDialConnected{ConnID: 1})
	if s.Phase() != csync.PhaseHandshaking {
		t.Fatalf("expected PhaseHandshaking, got %v", s.Phase())
	}

	// Fetch fails -> enters PhaseConnected + AuthRetrying with authFence AFTER MQS{0->1}!
	eff := s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: 1, Success: false, ErrType: "timeout"})
	if s.Phase() != csync.PhaseConnected || s.AuthResolution() != csync.AuthRetrying {
		t.Fatalf("expected Connected+AuthRetrying, got %v / %v", s.Phase(), s.AuthResolution())
	}
	var armedRetry bool
	for _, e := range eff {
		if tm, ok := e.(csync.EffArmTimer); ok && tm.Kind == csync.TimerAuthRetry {
			armedRetry = true
		}
	}
	if !armedRetry {
		t.Fatal("expected TimerAuthRetry armed")
	}

	// MQS{0->1} flushes immediately so public queries work
	initial := drainReady(s)
	if len(initial) != 1 {
		t.Fatalf("expected MQS{0->1} before fence, got %d", len(initial))
	}

	// New Mutation during AuthRetrying MUST be held behind fence (never sent anonymously!)
	effReq := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:do"), Args: protocol.Object(nil)})
	wID := effReq[0].(csync.EffRequestCreated).WaiterID
	if len(drainReady(s)) != 0 {
		t.Fatal("Mutation during AuthRetrying must be blocked behind authFence (N4)")
	}

	// Public Subscribe during AuthRetrying bypasses Mutation fence so public queries work
	s.Step(csync.EvSubscribe{UdfPath: mustPath(t, "pub:get"), Args: protocol.Object(nil)})
	pubFrames := drainReady(s)
	if len(pubFrames) != 1 {
		t.Fatalf("public ModifyQuerySet should bypass AuthRetrying fence, got %d", len(pubFrames))
	}

	// Retry 2 & 3 exhaust AuthRetryBudget=3 -> fails fenced Mutation with ErrAuthFailed while keeping fence
	s.Step(csync.EvAuthRetryFired{ConnID: 1, AuthGen: 1})
	s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: 2, Success: false, ErrType: "err2"})
	s.Step(csync.EvAuthRetryFired{ConnID: 1, AuthGen: 2})
	eff3 := s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: 3, Success: false, ErrType: "err3"})

	var failedAuth bool
	for _, e := range eff3 {
		if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == wID && n.Outcome.Kind == csync.FailAuthFailed {
			failedAuth = true
		}
	}
	if !failedAuth {
		t.Fatal("expected fenced request to fail with ErrAuthFailed once retry budget exhausted")
	}
}

func TestDialTimeoutLateConnectedAndStickyEverAttempted(t *testing.T) {
	tokA := mustUserTok(t, "jwt-A")
	s := newTestSession(t, csync.SourceStatic, tokA)

	// DialTimeout on connID 1 -> PhaseBackoff; late EvDialConnected(1) must emit EffCloseStaleConn (N5)
	s.Step(csync.EvDialTimeout{ConnID: 1})
	if s.Phase() != csync.PhaseBackoff {
		t.Fatalf("expected PhaseBackoff, got %v", s.Phase())
	}
	staleEff := s.Step(csync.EvDialConnected{ConnID: 1})
	if len(staleEff) != 1 {
		t.Fatalf("expected EffCloseStaleConn, got %+v", staleEff)
	}
	if _, ok := staleEff[0].(csync.EffCloseStaleConn); !ok {
		t.Fatalf("expected EffCloseStaleConn, got %T", staleEff[0])
	}

	// EvBackoffFired spawns connID 2
	effDial := s.Step(csync.EvBackoffFired{})
	if s.ConnID() != 2 || s.Phase() != csync.PhaseDialing {
		t.Fatalf("expected connID=2 Dialing, got %d / %v", s.ConnID(), s.Phase())
	}
	_ = effDial
	s.Step(csync.EvDialConnected{ConnID: 2})
	drainReady(s)

	// Send Mutation & Action over unbuffered writeCh -> sticky EverAttempted = true
	wMut := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:a"), Args: protocol.Object(nil)})[0].(csync.EffRequestCreated).WaiterID
	wAct := s.Step(csync.EvRequest{Type: csync.RequestAction, UdfPath: mustPath(t, "a:b"), Args: protocol.Object(nil)})[0].(csync.EffRequestCreated).WaiterID
	sentFrames := drainReady(s)
	if len(sentFrames) != 2 {
		t.Fatalf("expected 2 frames popped, got %d", len(sentFrames))
	}

	// Disconnect -> Draining -> Read & Write exit -> OnDisconnect immediately fails Action! (H7)
	s.Step(csync.EvReadExited{ConnID: 2, Reason: "eof"})
	drainEff := s.Step(csync.EvWriteExited{ConnID: 2, Reason: "eof"})
	var actFailedImmediate bool
	for _, e := range drainEff {
		if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == wAct && n.Outcome.Kind == csync.FailActionInFlight {
			actFailedImmediate = true
		}
	}
	if !actFailedImmediate {
		t.Fatal("sent Action must fail immediately in OnDisconnect without waiting for next dial (H7)")
	}

	// Switch auth while in PhaseBackoff -> Mutation had sticky EverAttempted=true -> MUST return FailAuthChanged (NOT BeforeSend!) (N2)
	effSwap := s.Step(csync.EvSetAuthStatic{Token: mustUserTok(t, "jwt-B")})
	var mutFailKind csync.RequestFailureKind
	for _, e := range effSwap {
		if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == wMut {
			mutFailKind = n.Outcome.Kind
		}
	}
	if mutFailKind != csync.FailAuthChanged {
		t.Fatalf("previously attempted Mutation must fail with ErrAuthChanged (not BeforeSend), got %v", mutFailKind)
	}
}

func TestReplayBarrierBlocksMutationUntilQuerySetReaches1H4(t *testing.T) {
	s := newTestSession(t, csync.SourceStatic, mustUserTok(t, "jwt-A"))
	s.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(s)
	s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 1, 5)})

	wID := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:x"), Args: protocol.Object(nil)})[0].(csync.EffRequestCreated).WaiterID
	mutReqID := drainReady(s)[0].Message.(protocol.MutationMessage).RequestID

	// Disconnect and reconnect
	s.Step(csync.EvReadExited{ConnID: 1, Reason: "drop"})
	s.Step(csync.EvWriteExited{ConnID: 1, Reason: "drop"})
	s.Step(csync.EvBackoffFired{})
	s.Step(csync.EvDialConnected{ConnID: 2})
	replayFrames := drainReady(s) // Auth(0->1), MQS(0->1), Mut(mutReqID)
	if len(replayFrames) != 3 {
		t.Fatalf("expected 3 replay frames, got %d", len(replayFrames))
	}

	// MutationResponse commits at ts=10
	commitTS := protocol.Timestamp(10)
	effMR := s.Step(csync.EvServerMessage{
		ConnID: 2,
		Message: protocol.MutationResponseMessage{
			RequestID: mutReqID,
			Success:   true,
			Value:     protocol.Int64(1),
			TS:        &commitTS,
		},
	})
	for _, e := range effMR {
		if _, ok := e.(csync.EffNotifyRequest); ok {
			t.Fatal("mutation must not complete before syncBarrier clears")
		}
	}

	// Identity-only Transition {qs:0, id:0 -> qs:0, id:1, ts:12} does NOT satisfy QuerySet>=1 (H4!)
	effIdOnly := s.Step(csync.EvServerMessage{
		ConnID:  2,
		Message: mkTransition(0, 0, 0, 0, 1, 12),
	})
	for _, e := range effIdOnly {
		if _, ok := e.(csync.EffNotifyRequest); ok {
			t.Fatal("identity-only transition must NOT complete mutation before replayed query set takes effect (H4)")
		}
	}

	// Transition reaching {qs:1, id:1, ts:15} clears syncBarrier and completes Mutation!
	effFull := s.Step(csync.EvServerMessage{
		ConnID:  2,
		Message: mkTransition(0, 1, 12, 1, 1, 15),
	})
	var completed bool
	for _, e := range effFull {
		if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == wID && n.Outcome.Kind == csync.FailNone {
			completed = true
		}
	}
	if !completed {
		t.Fatal("expected Mutation to complete once syncBarrier reaches {qs:1, id:1}")
	}
}

func TestStaticAuthErrorStormLimitH6(t *testing.T) {
	// Exercise static auth error limit = 3 failing pending requests cleanly without resetting backoff (H6).
	s := newTestSession(t, csync.SourceStatic, protocol.NoToken())
	s.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(s)
	s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 0, 1)})

	// Static auth error limit = 3 fails pending requests cleanly without resetting backoff (H6)
	tokBad := mustUserTok(t, "bad-jwt")
	s.Step(csync.EvSetAuthStatic{Token: tokBad})
	drainReady(s)
	wPending := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:p"), Args: protocol.Object(nil)})[0].(csync.EffRequestCreated).WaiterID
	drainReady(s)

	for attempt := 1; attempt <= 3; attempt++ {
		if attempt > 1 {
			s.Step(csync.EvBackoffFired{})
			s.Step(csync.EvDialConnected{ConnID: uint64(attempt)})
			drainReady(s)
		}
		effErr := s.Step(csync.EvServerMessage{
			ConnID:  uint64(attempt),
			Message: protocol.AuthErrorMessage{Error: "expired"},
		})
		if attempt == 3 {
			var gotAuthFail bool
			for _, e := range effErr {
				if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == wPending && n.Outcome.Kind == csync.FailAuthFailed {
					gotAuthFail = true
				}
			}
			if !gotAuthFail {
				t.Fatal("expected pending request to fail with ErrAuthFailed on 3rd static AuthError")
			}
		}
		s.Step(csync.EvReadExited{ConnID: uint64(attempt), Reason: "auth"})
		s.Step(csync.EvWriteExited{ConnID: uint64(attempt), Reason: "auth"})
	}
}

func TestRequestIDRotationAtThresholdN7(t *testing.T) {
	// Subcase A (R3): Idle connection triggers immediate SessionRequestIdRotation when reaching threshold.
	var sessSeq atomic.Int32
	s := csync.NewSession(csync.Config{
		SessionID:            "sess-1",
		NewSessionID:         func() string { return fmt.Sprintf("sess-%d", sessSeq.Add(1)+1) },
		AuthSource:           csync.SourceStatic,
		InitialToken:         protocol.NoToken(),
		InitialNextRequestID: csync.MaxRequestIDBeforeRotation - 1,
		Backoff:              backoff.New(50*time.Millisecond, 500*time.Millisecond, func() float64 { return 0.5 }),
	})
	_ = math.MaxUint32
	s.Step(csync.EvStart{})
	s.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(s) // MQS 0->1
	s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 0, 1)})

	// Consume the last pre-threshold ID (Max-1) and complete it immediately with ActionResponse.
	eff1 := s.Step(csync.EvRequest{Type: csync.RequestAction, UdfPath: mustPath(t, "a:last"), Args: protocol.Object(nil)})
	_ = eff1
	frames1 := drainReady(s)
	lastID := frames1[0].Message.(protocol.ActionMessage).RequestID
	if lastID != csync.MaxRequestIDBeforeRotation-1 {
		t.Fatalf("expected requestID=%d, got %d", csync.MaxRequestIDBeforeRotation-1, lastID)
	}
	s.Step(csync.EvServerMessage{ConnID: 1, Message: protocol.ActionResponseMessage{RequestID: lastID, Success: true, Value: protocol.Null()}})

	// Now connection is idle; next EvRequest enters rotatingSession and MUST immediately drain/rotate (R3)!
	s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:after"), Args: protocol.Object(nil)})
	if s.Phase() != csync.PhaseDraining {
		t.Fatalf("expected idle connection to enter PhaseDraining for N7 rotation, got %v", s.Phase())
	}
	s.Step(csync.EvReadExited{ConnID: 1, Reason: "SessionRequestIdRotation"})
	s.Step(csync.EvWriteExited{ConnID: 1, Reason: "SessionRequestIdRotation"})
	if s.SessionID() != "sess-2" {
		t.Fatalf("expected rotated sessionId sess-2 on disconnect, got %s", s.SessionID())
	}
	s.Step(csync.EvBackoffFired{})
	s.Step(csync.EvDialConnected{ConnID: 2})
	rotFrames := drainReady(s)
	if len(rotFrames) != 2 {
		t.Fatalf("expected MQS + rotated Mutation, got %d", len(rotFrames))
	}
	rotMut, ok := rotFrames[1].Message.(protocol.MutationMessage)
	if !ok || rotMut.RequestID != 0 {
		t.Fatalf("expected rotated Mutation with RequestID=0, got %#v", rotFrames[1].Message)
	}

	// Subcase B (R4): StatusCompleted Mutation awaiting Transition blocks rotation and NEVER replays under new sessionId!
	var sessSeqB atomic.Int32
	sB := csync.NewSession(csync.Config{
		SessionID:            "sessB-1",
		NewSessionID:         func() string { return fmt.Sprintf("sessB-%d", sessSeqB.Add(1)+1) },
		AuthSource:           csync.SourceStatic,
		InitialToken:         protocol.NoToken(),
		InitialNextRequestID: csync.MaxRequestIDBeforeRotation - 1,
		Backoff:              backoff.New(50*time.Millisecond, 500*time.Millisecond, func() float64 { return 0.5 }),
	})
	sB.Step(csync.EvStart{})
	sB.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(sB)
	sB.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 0, 1)})

	wMutA := sB.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:committed"), Args: protocol.Object(nil)})[0].(csync.EffRequestCreated).WaiterID
	mutAReqID := drainReady(sB)[0].Message.(protocol.MutationMessage).RequestID
	// MutationResponse arrives with TS=50 ahead of Transition (StatusCompleted, awaiting Transition).
	tsA := protocol.Timestamp(50)
	sB.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: protocol.MutationResponseMessage{RequestID: mutAReqID, Success: true, Value: protocol.Int64(77), TS: &tsA},
	})

	// Second request hits rotation threshold while mutA is Completed-awaiting-Transition.
	sB.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:queued"), Args: protocol.Object(nil)})
	if sB.Phase() != csync.PhaseConnected || sB.SessionID() != "sessB-1" {
		t.Fatalf("R4 violation: rotated early while StatusCompleted mutation awaits Transition (phase=%v, sess=%s)", sB.Phase(), sB.SessionID())
	}

	// Simulate unrelated disconnect before Transition arrives -> must NOT rotate or clear mutA!
	sB.Step(csync.EvReadExited{ConnID: 1, Reason: "drop"})
	sB.Step(csync.EvWriteExited{ConnID: 1, Reason: "drop"})
	if sB.SessionID() != "sessB-1" {
		t.Fatalf("R4 violation: sessionId rotated on disconnect while StatusCompleted mutation awaited Transition")
	}
	sB.Step(csync.EvBackoffFired{})
	sB.Step(csync.EvDialConnected{ConnID: 2})
	replay1 := drainReady(sB) // MQS + mutA(same ID!)
	var replayedMutA bool
	for _, fr := range replay1 {
		if mm, isMut := fr.Message.(protocol.MutationMessage); isMut && mm.RequestID == mutAReqID {
			replayedMutA = true
		}
	}
	if !replayedMutA {
		t.Fatalf("expected mutA to replay under SAME session sessB-1 and same RequestID=%d", mutAReqID)
	}

	// Now Transition arrives clearing mutA at TS=50 -> mutA completes AND triggers session rotation immediately!
	sB.Step(csync.EvServerMessage{
		ConnID:  2,
		Message: protocol.MutationResponseMessage{RequestID: mutAReqID, Success: true, Value: protocol.Int64(77), TS: &tsA},
	})
	effTr := sB.Step(csync.EvServerMessage{ConnID: 2, Message: mkTransition(0, 0, 0, 1, 0, 50)})
	var mutACompleted bool
	for _, e := range effTr {
		if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == wMutA && n.Outcome.Kind == csync.FailNone {
			mutACompleted = true
		}
	}
	if !mutACompleted {
		t.Fatal("expected mutA completion at TS=50")
	}
	if sB.Phase() != csync.PhaseDraining {
		t.Fatalf("expected draining for rotation after mutA finished, got phase=%v", sB.Phase())
	}

	// Reconnect on sessB-2 -> ONLY m:queued(RequestID=0) runs; mutA MUST NOT execute again!
	sB.Step(csync.EvReadExited{ConnID: 2, Reason: "SessionRequestIdRotation"})
	sB.Step(csync.EvWriteExited{ConnID: 2, Reason: "SessionRequestIdRotation"})
	if sB.SessionID() != "sessB-2" {
		t.Fatalf("expected rotated sessionId sessB-2 on disconnect, got %s", sB.SessionID())
	}
	sB.Step(csync.EvBackoffFired{})
	sB.Step(csync.EvDialConnected{ConnID: 3})
	replay2 := drainReady(sB)
	if len(replay2) != 2 {
		t.Fatalf("expected MQS + only queued mutB, got %d frames", len(replay2))
	}
	if mm, ok := replay2[1].Message.(protocol.MutationMessage); !ok || mm.UdfPath.Canonical() != "m.js:queued" || mm.RequestID != 0 {
		t.Fatalf("unexpected rotated replay frame: %#v", replay2[1].Message)
	}

	// Subcase C (B2): rotatingSession=true with only an in-flight Action -> disconnect clears Action,
	// so onDisconnect MUST atomically rotate sessionId AND reset nextRequestID=0!
	var sessSeqC atomic.Int32
	sC := csync.NewSession(csync.Config{
		SessionID:            "sessC-1",
		NewSessionID:         func() string { return fmt.Sprintf("sessC-%d", sessSeqC.Add(1)+1) },
		AuthSource:           csync.SourceStatic,
		InitialToken:         protocol.NoToken(),
		InitialNextRequestID: csync.MaxRequestIDBeforeRotation - 1,
		Backoff:              backoff.New(50*time.Millisecond, 500*time.Millisecond, func() float64 { return 0.5 }),
	})
	sC.Step(csync.EvStart{})
	sC.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(sC)
	sC.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 0, 1)})

	sC.Step(csync.EvRequest{Type: csync.RequestAction, UdfPath: mustPath(t, "a:inFlight"), Args: protocol.Object(nil)})
	drainReady(sC) // EverAttempted=true, RequestID = Max-1
	sC.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:afterAction"), Args: protocol.Object(nil)})
	// Unrelated disconnect fails a:inFlight (FailActionInFlight), leaving 0 attempted requests -> must rotate sessionId!
	sC.Step(csync.EvReadExited{ConnID: 1, Reason: "drop"})
	sC.Step(csync.EvWriteExited{ConnID: 1, Reason: "drop"})
	if sC.SessionID() != "sessC-2" {
		t.Fatalf("B2 violation: onDisconnect reset nextRequestID without rotating sessionId (got %s, want sessC-2)", sC.SessionID())
	}
	effDial := sC.Step(csync.EvBackoffFired{})
	var dialSess string
	for _, e := range effDial {
		if d, ok := e.(csync.EffStartDial); ok {
			dialSess = d.SessionID
		}
	}
	if dialSess != "sessC-2" {
		t.Fatalf("expected EffStartDial sessionId sessC-2, got %s", dialSess)
	}
	sC.Step(csync.EvDialConnected{ConnID: 2})
	replayC := drainReady(sC)
	if len(replayC) != 2 {
		t.Fatalf("expected MQS + m:afterAction on new session, got %d frames", len(replayC))
	}
	if mm, ok := replayC[1].Message.(protocol.MutationMessage); !ok || mm.RequestID != 0 {
		t.Fatalf("expected RequestID=0 under new sessionId, got %#v", replayC[1].Message)
	}
}

func TestDedupedSubscriberInitialDeliveryR1(t *testing.T) {
	// Part A: deduped Subscribe during PhaseBackoff receives unchanged Transition value V.
	s := newTestSession(t, csync.SourceStatic, protocol.NoToken())
	s.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(s)
	sub1 := s.Step(csync.EvSubscribe{UdfPath: mustPath(t, "q:x"), Args: protocol.Object(nil)})[0].(csync.EffSubscribeCreated).SubscriberID
	drainReady(s)
	v7 := protocol.Int64(7)
	s.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: mkTransition(0, 0, 0, 2, 0, 10, protocol.StateModification{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: v7}),
	})

	// Drop connection and join deduped sub2 while disconnected.
	s.Step(csync.EvReadExited{ConnID: 1, Reason: "drop"})
	s.Step(csync.EvWriteExited{ConnID: 1, Reason: "drop"})
	effSub2 := s.Step(csync.EvSubscribe{UdfPath: mustPath(t, "q:x"), Args: protocol.Object(nil)})
	sc2 := effSub2[0].(csync.EffSubscribeCreated)
	if sc2.Cached != nil {
		t.Fatalf("expected nil cache while disconnected, got %+v", sc2.Cached)
	}
	sub2 := sc2.SubscriberID

	s.Step(csync.EvBackoffFired{})
	s.Step(csync.EvDialConnected{ConnID: 2})
	drainReady(s)
	effTr := s.Step(csync.EvServerMessage{
		ConnID:  2,
		Message: mkTransition(0, 0, 0, 1, 0, 20, protocol.StateModification{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: v7}),
	})
	var gotSub2, gotSub1Dup bool
	for _, e := range effTr {
		if n, ok := e.(csync.EffNotifySubscriber); ok {
			if n.SubscriberID == sub2 && n.Outcome.Value.Equal(v7) {
				gotSub2 = true
			}
			if n.SubscriberID == sub1 {
				gotSub1Dup = true
			}
		}
	}
	if !gotSub2 {
		t.Fatal("R1: deduped sub2 never received initial value after unchanged Transition")
	}
	if gotSub1Dup {
		t.Fatal("sub1 received redundant notification on unchanged value")
	}

	// Part B: resolveAuthFence(None) under NoToken flushes pendingInitial without wire Authenticate.
	s.Step(csync.EvSetAuthFetcher{}) // AuthResolving while already activeToken=NoToken -> barrier stays satisfied
	effSub3 := s.Step(csync.EvSubscribe{UdfPath: mustPath(t, "q:x"), Args: protocol.Object(nil)})
	sub3 := effSub3[0].(csync.EffSubscribeCreated).SubscriberID
	effClear := s.Step(csync.EvSetAuthStatic{Token: protocol.NoToken()})
	var gotSub3OnResolve bool
	for _, e := range effClear {
		if n, ok := e.(csync.EffNotifySubscriber); ok && n.SubscriberID == sub3 && n.Outcome.Value.Equal(v7) {
			gotSub3OnResolve = true
		}
	}
	if !gotSub3OnResolve {
		t.Fatal("R1: resolveAuthFence(NoToken) failed to deliver pendingInitial to sub3")
	}

	// Part C: AuthRetrying allows cache hits for deduped public queries.
	s2 := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	s2.Step(csync.EvDialConnected{ConnID: 1})
	s2.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: 1, Success: false, ErrType: "err"})
	drainReady(s2)
	s2.Step(csync.EvSubscribe{UdfPath: mustPath(t, "pub:list"), Args: protocol.Object(nil)})
	drainReady(s2)
	v11 := protocol.Int64(11)
	s2.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: mkTransition(0, 0, 0, 2, 0, 5, protocol.StateModification{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: v11}),
	})
	effDedupRetry := s2.Step(csync.EvSubscribe{UdfPath: mustPath(t, "pub:list"), Args: protocol.Object(nil)})
	if sc := effDedupRetry[0].(csync.EffSubscribeCreated); sc.Cached == nil || !sc.Cached.Value.Equal(v11) {
		t.Fatalf("R1: expected cached value 11 in AuthRetrying, got %+v", sc.Cached)
	}

	// Part D (B1): runtime SetAuthFetcher sends Authenticate(None), Transition populates anonymous latestResults,
	// then fetch fails -> enters AuthRetrying; deduped Subscribe MUST still hit anonymous cache!
	s3 := newTestSession(t, csync.SourceStatic, mustUserTok(t, "jwt-A"))
	s3.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(s3)
	s3.Step(csync.EvSubscribe{UdfPath: mustPath(t, "q:pub"), Args: protocol.Object(nil)})
	drainReady(s3)
	s3.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: mkTransition(0, 0, 0, 2, 1, 5, protocol.StateModification{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(1)}),
	})

	effSwap := s3.Step(csync.EvSetAuthFetcher{})
	var gen uint64
	for _, e := range effSwap {
		if f, ok := e.(csync.EffStartAuthFetch); ok {
			gen = f.AuthGen
		}
	}
	drainReady(s3) // Authenticate(None) baseVersion=1 -> identityVersion=2
	v2 := protocol.Int64(2)
	s3.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: mkTransition(2, 1, 5, 2, 2, 10, protocol.StateModification{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: v2}),
	})
	// Fetch fails -> runtime AuthResolving -> AuthRetrying must preserve post-barrier anonymous latestResults!
	s3.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: gen, Success: false, ErrType: "err"})
	effDedupB1 := s3.Step(csync.EvSubscribe{UdfPath: mustPath(t, "q:pub"), Args: protocol.Object(nil)})
	if sc := effDedupB1[0].(csync.EffSubscribeCreated); sc.Cached == nil || !sc.Cached.Value.Equal(v2) {
		t.Fatalf("B1: runtime AuthRetrying wiped post-barrier anonymous cache, got %+v", sc.Cached)
	}
}

func TestAuthRetryIndependentBackoffR5(t *testing.T) {
	b := backoff.New(50*time.Millisecond, 500*time.Millisecond, func() float64 { return 0.5 })
	s := csync.NewSession(csync.Config{
		SessionID:          "sess-r5",
		NewSessionID:       func() string { return "sess-r5-next" },
		AuthSource:         csync.SourceStatic,
		InitialToken:       protocol.NoToken(),
		AuthRetryBudget:    10,
		DialTimeout:        5 * time.Second,
		AuthFetchTimeout:   5 * time.Second,
		InactivityTimeout:  30 * time.Second,
		BackoffResetWindow: 100 * time.Millisecond,
		Backoff:            b,
	})
	s.Step(csync.EvStart{})
	s.Step(csync.EvDialFailed{ConnID: 1, Reason: "down"})
	effBackoff := s.Step(csync.EvBackoffFired{})
	_ = effBackoff
	s.Step(csync.EvDialConnected{ConnID: 2})
	drainReady(s)

	// Switch to failing fetcher -> AuthResolving -> AuthRetrying; Transition MUST NOT arm/trigger BackoffReset!
	s.Step(csync.EvSetAuthFetcher{})
	var delays []time.Duration
	for i := uint64(1); i <= 4; i++ {
		effFail := s.Step(csync.EvAuthFetched{ConnID: 2, AuthGen: i, Success: false, ErrType: "outage"})
		for _, e := range effFail {
			if tm, ok := e.(csync.EffArmTimer); ok && tm.Kind == csync.TimerAuthRetry {
				delays = append(delays, tm.Delay)
			}
		}
		// Simulate Transition arriving during AuthRetrying and firing BackoffResetFired -> MUST NOT reset anything.
		if i == 1 {
			effTr := s.Step(csync.EvServerMessage{ConnID: 2, Message: mkTransition(0, 0, 0, 1, 1, 10)})
			for _, e := range effTr {
				if tm, ok := e.(csync.EffArmTimer); ok && tm.Kind == csync.TimerBackoffReset {
					t.Fatal("R5: BackoffReset timer must NOT be armed while in AuthRetrying")
				}
			}
			s.Step(csync.EvBackoffResetFired{ConnID: 2})
		}
		s.Step(csync.EvAuthRetryFired{ConnID: 2, AuthGen: i})
	}
	want := []time.Duration{25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond}
	for i := range want {
		if delays[i] != want[i] {
			t.Fatalf("R5 authBackoff delay[%d]=%v, want %v (full=%v)", i, delays[i], want[i], delays)
		}
	}

	// Verify transport Backoff did NOT inflate to 400ms! Next dial failure delay should be 50ms (2nd transport failure).
	s.Step(csync.EvReadExited{ConnID: 2, Reason: "drop"})
	effDrain := s.Step(csync.EvWriteExited{ConnID: 2, Reason: "drop"})
	var dialDelay time.Duration
	for _, e := range effDrain {
		if tm, ok := e.(csync.EffArmTimer); ok && tm.Kind == csync.TimerBackoff {
			dialDelay = tm.Delay
		}
	}
	if dialDelay != 50*time.Millisecond {
		t.Fatalf("R5: transport backoff polluted by auth failures: got %v, want 50ms", dialDelay)
	}
}

func TestHandshakeFailurePreservesInFlightMutationBehindFenceR6(t *testing.T) {
	tokA := mustUserTok(t, "jwt-A")
	s := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	s.Step(csync.EvDialConnected{ConnID: 1})
	s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: 1, Success: true, Token: tokA})
	drainReady(s)

	wID := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:inFlight"), Args: protocol.Object(nil)})[0].(csync.EffRequestCreated).WaiterID
	mutReqID := drainReady(s)[0].Message.(protocol.MutationMessage).RequestID // EverAttempted=true

	// Disconnect conn1, reconnect conn2, fail handshake fetch -> MQS{0->1} flushes BEFORE fence, mutA waits behind fence!
	s.Step(csync.EvReadExited{ConnID: 1, Reason: "drop"})
	s.Step(csync.EvWriteExited{ConnID: 1, Reason: "drop"})
	s.Step(csync.EvBackoffFired{})
	s.Step(csync.EvDialConnected{ConnID: 2})
	effFail := s.Step(csync.EvAuthFetched{ConnID: 2, AuthGen: 2, Success: false, ErrType: "temp"})
	for _, e := range effFail {
		if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == wID {
			t.Fatalf("R6: handshake fetch failure prematurely aborted in-flight Mutation with %v", n.Outcome.Kind)
		}
	}
	preFence := drainReady(s)
	if len(preFence) != 1 || preFence[0].Kind != csync.FrameModifyQuerySet {
		t.Fatalf("R6: expected only MQS{0->1} before fence, got %+v", preFence)
	}
	if _, fenced := s.NextReady(); fenced {
		t.Fatal("R6: replayed Mutation leaked anonymously past handshake AuthRetrying fence")
	}

	// Auth retry succeeds with tokA -> Authenticate(tokA) + mutA (SAME RequestID) execute cleanly!
	s.Step(csync.EvAuthRetryFired{ConnID: 2, AuthGen: 2})
	s.Step(csync.EvAuthFetched{ConnID: 2, AuthGen: 3, Success: true, Token: tokA})
	recovered := drainReady(s)
	if len(recovered) != 2 {
		t.Fatalf("expected Authenticate + replayed Mutation after recovery, got %d", len(recovered))
	}
	if rm, ok := recovered[1].Message.(protocol.MutationMessage); !ok || rm.RequestID != mutReqID {
		t.Fatalf("expected same RequestID=%d after recovery, got %#v", mutReqID, recovered[1].Message)
	}
}

func TestModifyQuerySetOrderAcrossAuthResolvingToAuthRetrying(t *testing.T) {
	s := newTestSession(t, csync.SourceStatic, mustUserTok(t, "jwt-initial"))
	s.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(s) // Auth(jwt-initial), MQS(0->1)
	s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 1, 5)})

	// Runtime swap to SourceFetcher enters AuthResolving with active authFence.
	effFetcher := s.Step(csync.EvSetAuthFetcher{})
	var authGen uint64
	for _, e := range effFetcher {
		if f, ok := e.(csync.EffStartAuthFetch); ok {
			authGen = f.AuthGen
		}
	}

	// Queue Mutation and Subscribe("a:one") while AuthResolving (MQS 1->2 sits behind fence).
	s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "m:fenced"), Args: protocol.Object(nil)})
	s.Step(csync.EvSubscribe{UdfPath: mustPath(t, "a:one"), Args: protocol.Object(nil)})

	// AuthFetcher failure transitions AuthResolving -> AuthRetrying and must hoist MQS(1->2) ahead of fence.
	s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: authGen, Success: false, ErrType: "err"})

	// Subsequent Subscribe("b:two") while AuthRetrying inserts MQS(2->3) at fenceIdx AFTER MQS(1->2).
	s.Step(csync.EvSubscribe{UdfPath: mustPath(t, "b:two"), Args: protocol.Object(nil)})

	readyBeforeRecovery := drainReady(s)
	if len(readyBeforeRecovery) != 3 {
		t.Fatalf("expected 3 ready frames before recovery (Auth(None), MQS 1->2, MQS 2->3), got %d", len(readyBeforeRecovery))
	}
	if _, ok := readyBeforeRecovery[0].Message.(protocol.AuthenticateMessage); !ok {
		t.Fatalf("frame[0]=%T, want AuthenticateMessage", readyBeforeRecovery[0].Message)
	}
	mqs1, ok1 := readyBeforeRecovery[1].Message.(protocol.ModifyQuerySetMessage)
	mqs2, ok2 := readyBeforeRecovery[2].Message.(protocol.ModifyQuerySetMessage)
	if !ok1 || !ok2 {
		t.Fatalf("expected two ModifyQuerySetMessages, got %T and %T", readyBeforeRecovery[1].Message, readyBeforeRecovery[2].Message)
	}
	if mqs1.BaseVersion != 1 || mqs1.NewVersion != 2 || mqs2.BaseVersion != 2 || mqs2.NewVersion != 3 {
		t.Fatalf("non-contiguous MQS versions: (%d->%d), (%d->%d)", mqs1.BaseVersion, mqs1.NewVersion, mqs2.BaseVersion, mqs2.NewVersion)
	}
	if _, fenced := s.NextReady(); fenced {
		t.Fatal("fenced Mutation leaked ahead of auth recovery")
	}

	// Recover fetcher -> Authenticate(tok) followed cleanly by fenced Mutation.
	effRetry := s.Step(csync.EvAuthRetryFired{ConnID: 1, AuthGen: authGen})
	var retryGen uint64
	for _, e := range effRetry {
		if f, ok := e.(csync.EffStartAuthFetch); ok {
			retryGen = f.AuthGen
		}
	}
	s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: retryGen, Success: true, Token: mustUserTok(t, "jwt-recovered")})
	afterRecovery := drainReady(s)
	if len(afterRecovery) != 2 {
		t.Fatalf("expected 2 frames after recovery (Auth + fenced Mutation), got %d", len(afterRecovery))
	}
	if _, ok := afterRecovery[0].Message.(protocol.AuthenticateMessage); !ok {
		t.Fatalf("recovery[0]=%T, want AuthenticateMessage", afterRecovery[0].Message)
	}
	if _, ok := afterRecovery[1].Message.(protocol.MutationMessage); !ok {
		t.Fatalf("recovery[1]=%T, want MutationMessage", afterRecovery[1].Message)
	}
}

func TestEvReconnectAllPhases(t *testing.T) {
	// PhaseDialing: cancels stale dial, bumps connID, resets backoff, dials immediately.
	s := newTestSession(t, csync.SourceStatic, protocol.NoToken())
	effDialing := s.Step(csync.EvReconnect{Reason: "BoxUp"})
	if s.Phase() != csync.PhaseDialing || s.ConnID() != 2 {
		t.Fatalf("PhaseDialing reconnect: phase=%v connID=%d, want Dialing connID=2", s.Phase(), s.ConnID())
	}
	var gotCancelOld, gotNewDial bool
	for _, e := range effDialing {
		if x, ok := e.(csync.EffCancelConn); ok && x.ConnID == 1 {
			gotCancelOld = true
		}
		if x, ok := e.(csync.EffStartDial); ok && x.ConnID == 2 && x.LastCloseReason == "BoxUp" {
			gotNewDial = true
		}
	}
	if !gotCancelOld || !gotNewDial {
		t.Fatalf("PhaseDialing reconnect effects missing cancel/dial: %+v", effDialing)
	}

	// PhaseConnected -> PhaseDraining -> immediate dial skipping PhaseBackoff, failing sent Actions and preserving close reason.
	s.Step(csync.EvDialConnected{ConnID: 2})
	drainReady(s)
	actW := s.Step(csync.EvRequest{Type: csync.RequestAction, UdfPath: mustPath(t, "act:run"), Args: protocol.Object(nil)})[0].(csync.EffRequestCreated).WaiterID
	drainReady(s) // EverAttempted = true
	effConn := s.Step(csync.EvReconnect{Reason: "NetworkChanged"})
	if s.Phase() != csync.PhaseDraining {
		t.Fatalf("PhaseConnected reconnect: phase=%v, want Draining", s.Phase())
	}
	var canceledConn2 bool
	for _, e := range effConn {
		if cc, ok := e.(csync.EffCancelConn); ok && cc.ConnID == 2 {
			canceledConn2 = true
		}
	}
	if !canceledConn2 {
		t.Fatalf("expected EffCancelConn{ConnID: 2}, got %+v", effConn)
	}
	// Calling Reconnect again during PhaseDraining remains coalesced and preserves existing lastCloseReason.
	if effDuringDrain := s.Step(csync.EvReconnect{Reason: "BoxUp2"}); len(effDuringDrain) != 0 {
		t.Fatalf("expected nil effects during Draining Reconnect, got %+v", effDuringDrain)
	}
	s.Step(csync.EvReadExited{ConnID: 2, Reason: "canceled"})
	effFinish := s.Step(csync.EvWriteExited{ConnID: 2, Reason: "canceled"})
	if s.Phase() != csync.PhaseDialing || s.ConnID() != 3 {
		t.Fatalf("expected immediate PhaseDialing connID=3 after drain, got phase=%v connID=%d", s.Phase(), s.ConnID())
	}
	var foundImmediateDial, failedAction bool
	for _, e := range effFinish {
		if x, ok := e.(csync.EffStartDial); ok && x.ConnID == 3 && x.LastCloseReason == "NetworkChanged" {
			foundImmediateDial = true
		}
		if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == actW && n.Outcome.Kind == csync.FailActionInFlight {
			failedAction = true
		}
		if tm, ok := e.(csync.EffArmTimer); ok && tm.Kind == csync.TimerBackoff {
			t.Fatal("immediate reconnect must skip TimerBackoff")
		}
	}
	if !foundImmediateDial || !failedAction {
		t.Fatalf("missing EffStartDial or FailActionInFlight after immediate drain: %+v", effFinish)
	}

	// Reconnect during an AuthError drain preserves "AuthError" LastCloseReason and skips TimerBackoff.
	s.Step(csync.EvDialConnected{ConnID: 3})
	drainReady(s)
	s.Step(csync.EvServerMessage{ConnID: 3, Message: protocol.AuthErrorMessage{Error: "expired"}})
	if s.Phase() != csync.PhaseDraining {
		t.Fatalf("expected PhaseDraining on AuthError, got %v", s.Phase())
	}
	s.Step(csync.EvReconnect{Reason: "BoxUp"})
	s.Step(csync.EvReadExited{ConnID: 3, Reason: "canceled"})
	effAuthFinish := s.Step(csync.EvWriteExited{ConnID: 3, Reason: "canceled"})
	var gotAuthReason bool
	for _, e := range effAuthFinish {
		if x, ok := e.(csync.EffStartDial); ok && x.ConnID == 4 && x.LastCloseReason == "AuthError" {
			gotAuthReason = true
		}
		if tm, ok := e.(csync.EffArmTimer); ok && tm.Kind == csync.TimerBackoff {
			t.Fatal("Reconnect during AuthError drain must skip TimerBackoff")
		}
	}
	if !gotAuthReason {
		t.Fatalf("expected preserved LastCloseReason=AuthError on dial 4, got %+v", effAuthFinish)
	}

	// PhaseHandshaking -> PhaseDraining -> immediate dial.
	s2 := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	s2.Step(csync.EvDialConnected{ConnID: 1})
	if s2.Phase() != csync.PhaseHandshaking {
		t.Fatalf("expected PhaseHandshaking, got %v", s2.Phase())
	}
	s2.Step(csync.EvReconnect{Reason: "NetworkChanged"})
	s2.Step(csync.EvReadExited{ConnID: 1, Reason: "canceled"})
	s2.Step(csync.EvWriteExited{ConnID: 1, Reason: "canceled"})
	if s2.Phase() != csync.PhaseDialing || s2.ConnID() != 2 {
		t.Fatalf("Handshaking reconnect: phase=%v connID=%d, want Dialing connID=2", s2.Phase(), s2.ConnID())
	}

	// PhaseBackoff -> stops TimerBackoff and dials immediately.
	s3 := newTestSession(t, csync.SourceStatic, protocol.NoToken())
	s3.Step(csync.EvDialFailed{ConnID: 1, Reason: "net down"})
	if s3.Phase() != csync.PhaseBackoff {
		t.Fatalf("expected PhaseBackoff, got %v", s3.Phase())
	}
	effBackoff := s3.Step(csync.EvReconnect{Reason: "NetworkUp"})
	if s3.Phase() != csync.PhaseDialing || s3.ConnID() != 2 {
		t.Fatalf("PhaseBackoff reconnect: phase=%v connID=%d, want Dialing connID=2", s3.Phase(), s3.ConnID())
	}
	var stoppedBackoff bool
	for _, e := range effBackoff {
		if st, ok := e.(csync.EffStopTimer); ok && st.Kind == csync.TimerBackoff {
			stoppedBackoff = true
		}
	}
	if !stoppedBackoff {
		t.Fatal("PhaseBackoff reconnect must stop TimerBackoff")
	}

	// PhaseClosed -> no-op.
	s3.Step(csync.EvClose{})
	if effClosed := s3.Step(csync.EvReconnect{Reason: "x"}); effClosed != nil {
		t.Fatalf("PhaseClosed reconnect must return nil, got %+v", effClosed)
	}
}

func TestEvRefreshAuthLifecycleAndSameEpochGuarantee(t *testing.T) {
	tok1 := mustUserTok(t, "jwt-1")
	tok2 := mustUserTok(t, "jwt-2")
	tok3 := mustUserTok(t, "jwt-3")

	// SourceStatic ignores RefreshAuth.
	sStatic := newTestSession(t, csync.SourceStatic, tok1)
	if eff := sStatic.Step(csync.EvRefreshAuth{}); eff != nil {
		t.Fatalf("SourceStatic RefreshAuth must be nil, got %+v", eff)
	}

	// PhaseDialing records forceNextAuthRefresh so first EvDialConnected passes ForceRefresh=true.
	s := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	if eff := s.Step(csync.EvRefreshAuth{}); eff != nil {
		t.Fatalf("PhaseDialing RefreshAuth expects nil pending fetch, got %+v", eff)
	}
	effDialConn := s.Step(csync.EvDialConnected{ConnID: 1})
	var initFetch csync.EffStartAuthFetch
	var hasFetch bool
	for _, e := range effDialConn {
		if f, ok := e.(csync.EffStartAuthFetch); ok {
			initFetch = f
			hasFetch = true
		}
	}
	if !hasFetch || !initFetch.ForceRefresh {
		t.Fatalf("expected initial handshake ForceRefresh=true after Dialing RefreshAuth, got %+v", effDialConn)
	}
	s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: initFetch.AuthGen, Success: true, Token: tok1})
	drainReady(s)
	s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 1, 5)})

	// Subscribe + populate cache + send in-flight mutation at authEpoch=1.
	epochBefore := s.AuthEpoch()
	qPath := mustPath(t, "seat:watch")
	s.Step(csync.EvSubscribe{UdfPath: qPath, Args: protocol.Object(nil)})
	drainReady(s)
	val1 := protocol.Int64(42)
	s.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: mkTransition(1, 1, 5, 2, 1, 10, protocol.StateModification{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: val1}),
	})
	wID := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "dev:rename"), Args: protocol.Object(nil)})[0].(csync.EffRequestCreated).WaiterID
	drainReady(s) // sends Mutation, EverAttempted=true

	// PhaseConnected + AuthResolved: RefreshAuth runs in-band without advancing authEpoch, clearing cache, or aborting in-flight.
	effRefresh := s.Step(csync.EvRefreshAuth{})
	var refreshGen uint64
	var gotRefreshFetch bool
	for _, e := range effRefresh {
		if f, ok := e.(csync.EffStartAuthFetch); ok && f.ForceRefresh {
			refreshGen = f.AuthGen
			gotRefreshFetch = true
		}
	}
	if !gotRefreshFetch {
		t.Fatalf("expected EffStartAuthFetch{ForceRefresh: true}, got %+v", effRefresh)
	}
	if s.AuthEpoch() != epochBefore {
		t.Fatalf("authEpoch changed during in-band refresh: %d -> %d", epochBefore, s.AuthEpoch())
	}

	effRefDone := s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: refreshGen, Success: true, Token: tok2})
	for _, e := range effRefDone {
		if n, ok := e.(csync.EffNotifyRequest); ok {
			t.Fatalf("in-band refresh must NOT abort active request %d: %+v", wID, n)
		}
	}
	frames := drainReady(s)
	if len(frames) != 1 || frames[0].Kind != csync.FrameAuthenticate {
		t.Fatalf("expected 1 Authenticate frame, got %+v", frames)
	}
	authMsg := frames[0].Message.(protocol.AuthenticateMessage)
	if authMsg.BaseVersion != 1 {
		t.Fatalf("Authenticate.BaseVersion=%d, want 1", authMsg.BaseVersion)
	}
	// Query cache MUST wait behind the elevated identity barrier without emitting ModifyQuerySet,
	// then serve preserved value to pending & subsequent subscribers once Transition{Identity:2} arrives.
	scDup := s.Step(csync.EvSubscribe{UdfPath: qPath, Args: protocol.Object(nil)})[0].(csync.EffSubscribeCreated)
	if scDup.Cached != nil {
		t.Fatalf("expected nil cache while behind identity barrier, got %+v", scDup)
	}
	if rem := drainReady(s); len(rem) != 0 {
		t.Fatalf("expected no ModifyQuerySet for deduped subscriber, got %+v", rem)
	}

	// Advance identity barrier to 2 and verify scDup receives preserved value without re-notifying original subscriber.
	effBarrier := s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(2, 1, 10, 2, 2, 12)})
	var barrierSubNotifs []csync.EffNotifySubscriber
	for _, e := range effBarrier {
		if n, ok := e.(csync.EffNotifySubscriber); ok {
			barrierSubNotifs = append(barrierSubNotifs, n)
		}
	}
	if len(barrierSubNotifs) != 1 || barrierSubNotifs[0].SubscriberID != scDup.SubscriberID || !barrierSubNotifs[0].Outcome.Value.Equal(val1) || barrierSubNotifs[0].TS != 12 {
		t.Fatalf("expected single EffNotifySubscriber for scDup(%d) with val=42 ts=12, got %+v", scDup.SubscriberID, barrierSubNotifs)
	}
	scAfter := s.Step(csync.EvSubscribe{UdfPath: qPath, Args: protocol.Object(nil)})[0].(csync.EffSubscribeCreated)
	if scAfter.Cached == nil || !scAfter.Cached.Value.Equal(val1) || scAfter.CachedTS != 12 {
		t.Fatalf("expected preserved cache(val=42, ts=12), got %+v", scAfter)
	}

	// Satisfy in-flight mutation across the same-epoch refresh.
	tsMut := protocol.Timestamp(15)
	effMut := s.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: protocol.MutationResponseMessage{RequestID: 0, Success: true, Value: protocol.Int64(7), TS: &tsMut},
	})
	if len(effMut) == 0 {
		t.Fatalf("expected inactivity timer refresh on MutationResponseMessage, got empty effects")
	}
	for _, e := range effMut {
		if _, ok := e.(csync.EffNotifyRequest); ok {
			t.Fatalf("expected mutation to wait for Transition TS>=15 without immediate EffNotifyRequest, got %+v", effMut)
		}
	}
	effMutTr := s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(2, 2, 12, 2, 2, 15)})
	var mutCompleted bool
	for _, e := range effMutTr {
		if n, ok := e.(csync.EffNotifyRequest); ok && n.WaiterID == wID && n.Outcome.Kind == csync.FailNone && n.Outcome.TS == 15 {
			mutCompleted = true
		}
	}
	if !mutCompleted {
		t.Fatalf("in-flight mutation did not complete with TS=15 across in-band refresh: %+v", effMutTr)
	}

	findForceFetchGen := func(eff []csync.Effect) (uint64, bool) {
		for _, e := range eff {
			if f, ok := e.(csync.EffStartAuthFetch); ok && f.ForceRefresh {
				return f.AuthGen, true
			}
		}
		return 0, false
	}

	// B1 regression: failed in-band RefreshAuth stays AuthResolved (keeps active token & invariant),
	// schedules TimerAuthRetry for silent in-band recovery, and preserves cache/epoch on recovery.
	effRefFail := s.Step(csync.EvRefreshAuth{})
	genFail, okFail := findForceFetchGen(effRefFail)
	if !okFail {
		t.Fatalf("expected ForceRefresh fetch in %+v", effRefFail)
	}
	effFailOut := s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: genFail, Success: false, ErrType: "temp"})
	if s.AuthResolution() != csync.AuthResolved {
		t.Fatalf("in-band refresh failure must stay AuthResolved, got %v", s.AuthResolution())
	}
	if s.ConnectionState().AuthState != csync.PublicAuthAuthenticated {
		t.Fatalf("in-band refresh failure must keep PublicAuthAuthenticated, got %v", s.ConnectionState().AuthState)
	}
	var armedRetry bool
	for _, e := range effFailOut {
		if tm, ok := e.(csync.EffArmTimer); ok && tm.Kind == csync.TimerAuthRetry && tm.Gen == genFail {
			armedRetry = true
		}
	}
	if !armedRetry {
		t.Fatalf("expected TimerAuthRetry armed for gen=%d, got %+v", genFail, effFailOut)
	}

	effRetryFire := s.Step(csync.EvAuthRetryFired{ConnID: 1, AuthGen: genFail})
	genRetry, okRetry := findForceFetchGen(effRetryFire)
	if !okRetry {
		t.Fatalf("expected ForceRefresh on EvAuthRetryFired, got %+v", effRetryFire)
	}
	s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: genRetry, Success: true, Token: tok3})
	drainReady(s)
	s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(2, 2, 15, 2, 3, 20)})
	if s.AuthEpoch() != epochBefore {
		t.Fatalf("epoch changed across in-band retry recovery: %d -> %d", epochBefore, s.AuthEpoch())
	}
	scRetryCache := s.Step(csync.EvSubscribe{UdfPath: qPath, Args: protocol.Object(nil)})[0].(csync.EffSubscribeCreated)
	if scRetryCache.Cached == nil || !scRetryCache.Cached.Value.Equal(val1) || scRetryCache.CachedTS != 20 {
		t.Fatalf("expected preserved cache(42, ts=20) after in-band retry recovery, got %+v", scRetryCache)
	}

	// B1 race regression: EvSetAuthFetcher after failed in-band refresh MUST raise authFence so new-epoch requests never leak ahead of Authenticate.
	effRef3 := s.Step(csync.EvRefreshAuth{})
	genFail2, _ := findForceFetchGen(effRef3)
	s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: genFail2, Success: false, ErrType: "idp_down"})
	s.Step(csync.EvSetAuthFetcher{})
	if s.AuthResolution() != csync.AuthResolving || !s.FenceActive() {
		t.Fatalf("expected AuthResolving with FenceActive=true, got res=%v fence=%v", s.AuthResolution(), s.FenceActive())
	}
	reqBlocked := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "dev:fenced"), Args: protocol.Object(nil)})[0].(csync.EffRequestCreated).WaiterID
	_ = reqBlocked
	nextF, hasNext := s.NextReady()
	if !hasNext || nextF.Kind != csync.FrameAuthenticate || nextF.Message.(protocol.AuthenticateMessage).Token.Kind() != protocol.AuthKindNone {
		t.Fatalf("expected Authenticate(None) before fence, got %+v hasNext=%v", nextF, hasNext)
	}
	s.PopReady()
	if leaked, hasLeak := s.NextReady(); hasLeak {
		t.Fatalf("new-epoch request leaked ahead of authFence: %+v", leaked)
	}

	// H1 regression: identity kind change (User -> NoToken) and Admin actingAs change MUST bump authEpoch and clear cache.
	sH1 := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	sH1.Step(csync.EvDialConnected{ConnID: 1})
	// RefreshAuth during PhaseHandshaking bumps authGen and issues ForceRefresh.
	effHSRef := sH1.Step(csync.EvRefreshAuth{})
	genHS, okHS := findForceFetchGen(effHSRef)
	if !okHS {
		t.Fatalf("expected PhaseHandshaking RefreshAuth ForceRefresh, got %+v", effHSRef)
	}
	sH1.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: genHS, Success: true, Token: tok1})
	drainReady(sH1)
	sH1.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 1, 1)})
	sH1.Step(csync.EvSubscribe{UdfPath: qPath, Args: protocol.Object(nil)})
	drainReady(sH1)
	sH1.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: mkTransition(1, 1, 1, 2, 1, 2, protocol.StateModification{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: val1}),
	})

	// Return NoToken from RefreshAuth -> bumps authEpoch to 2, clears cache, emits Authenticate(None).
	effNoneRef := sH1.Step(csync.EvRefreshAuth{})
	genNone, _ := findForceFetchGen(effNoneRef)
	sH1.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: genNone, Success: true, Token: protocol.NoToken()})
	if sH1.AuthEpoch() != 2 {
		t.Fatalf("expected authEpoch=2 on User->NoToken RefreshAuth, got %d", sH1.AuthEpoch())
	}
	if sH1.ConnectionState().AuthState != csync.PublicAuthNone {
		t.Fatalf("expected PublicAuthNone, got %v", sH1.ConnectionState().AuthState)
	}
	framesNone := drainReady(sH1)
	if len(framesNone) != 1 || framesNone[0].Kind != csync.FrameAuthenticate || framesNone[0].Message.(protocol.AuthenticateMessage).Token.Kind() != protocol.AuthKindNone {
		t.Fatalf("expected Authenticate(None), got %+v", framesNone)
	}
	scCleared := sH1.Step(csync.EvSubscribe{UdfPath: qPath, Args: protocol.Object(nil)})[0].(csync.EffSubscribeCreated)
	if scCleared.Cached != nil {
		t.Fatalf("expected cleared cache immediately after identity change to NoToken, got %+v", scCleared)
	}
	sH1.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: mkTransition(2, 1, 2, 2, 2, 3, protocol.StateModification{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(0)}),
	})
	scAnon := sH1.Step(csync.EvSubscribe{UdfPath: qPath, Args: protocol.Object(nil)})[0].(csync.EffSubscribeCreated)
	if scAnon.Cached == nil || !scAnon.Cached.Value.Equal(protocol.Int64(0)) || scAnon.CachedTS != 3 {
		t.Fatalf("expected epoch-2 anonymous cache(0, ts=3), got %+v", scAnon)
	}

	// Admin actingAs change via RefreshAuth also bumps authEpoch and clears cache.
	idA, err := protocol.NewUserIdentity(protocol.UserIdentityInput{Issuer: "https://issuer", Subject: "user-a"})
	if err != nil {
		t.Fatal(err)
	}
	idB, err := protocol.NewUserIdentity(protocol.UserIdentityInput{Issuer: "https://issuer", Subject: "user-b"})
	if err != nil {
		t.Fatal(err)
	}
	adminA, err := protocol.AdminToken("deploy-key", idA)
	if err != nil {
		t.Fatal(err)
	}
	adminB, err := protocol.AdminToken("deploy-key", idB)
	if err != nil {
		t.Fatal(err)
	}
	effAdm1 := sH1.Step(csync.EvRefreshAuth{})
	genAdm1, _ := findForceFetchGen(effAdm1)
	sH1.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: genAdm1, Success: true, Token: adminA})
	if sH1.AuthEpoch() != 3 {
		t.Fatalf("expected authEpoch=3 on NoToken->AdminA, got %d", sH1.AuthEpoch())
	}
	drainReady(sH1)
	sH1.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(2, 2, 3, 2, 3, 4)})
	effAdm2 := sH1.Step(csync.EvRefreshAuth{})
	genAdm2, _ := findForceFetchGen(effAdm2)
	sH1.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: genAdm2, Success: true, Token: adminB})
	if sH1.AuthEpoch() != 4 {
		t.Fatalf("expected authEpoch=4 on Admin(user-a)->Admin(user-b), got %d", sH1.AuthEpoch())
	}
	framesAdmB := drainReady(sH1)
	if len(framesAdmB) != 1 || framesAdmB[0].Kind != csync.FrameAuthenticate {
		t.Fatalf("expected Authenticate(adminB), got %+v", framesAdmB)
	}
}

func TestLogicalTimestampPropagationInSync(t *testing.T) {
	s := newTestSession(t, csync.SourceStatic, protocol.NoToken())
	s.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(s)
	s.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 1, 100)})

	qPath := mustPath(t, "items:list")
	s.Step(csync.EvSubscribe{UdfPath: qPath, Args: protocol.Object(nil)})
	drainReady(s)

	effTr := s.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: mkTransition(1, 1, 100, 2, 1, 250, protocol.StateModification{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(9)}),
	})
	var gotSubTS, gotWatchAllTS bool
	for _, e := range effTr {
		if x, ok := e.(csync.EffNotifySubscriber); ok && x.TS == 250 {
			gotSubTS = true
		}
		if x, ok := e.(csync.EffNotifyWatchAll); ok && x.TS == 250 {
			gotWatchAllTS = true
		}
	}
	if !gotSubTS || !gotWatchAllTS {
		t.Fatalf("expected TS=250 on NotifySubscriber and NotifyWatchAll, got %+v", effTr)
	}

	snap, snapTS, ok := s.Snapshot()
	if !ok || len(snap) != 1 || snapTS != 250 {
		t.Fatalf("Snapshot()=(len=%d, ts=%d, ok=%v), want (1, 250, true)", len(snap), snapTS, ok)
	}
	scCached := s.Step(csync.EvSubscribe{UdfPath: qPath, Args: protocol.Object(nil)})[0].(csync.EffSubscribeCreated)
	if scCached.CachedTS != 250 {
		t.Fatalf("CachedTS=%d, want 250", scCached.CachedTS)
	}
}

func assertRejectedUnavailable(t *testing.T, s *csync.Session, stepName string) {
	t.Helper()
	if s.CanAdmitOnlineRequest() {
		t.Fatalf("%s: expected CanAdmitOnlineRequest() == false", stepName)
	}
	eff := s.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mustPath(t, "devices:rename"),
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})
	if len(eff) != 1 {
		t.Fatalf("%s: expected 1 effect, got %#v", stepName, eff)
	}
	rej, ok := eff[0].(csync.EffRequestRejected)
	if !ok || rej.Kind != csync.FailUnavailable {
		t.Fatalf("%s: expected EffRequestRejected{FailUnavailable}, got %#v", stepName, eff[0])
	}
}

func TestEvRequestOnlineAdmissionMatrix(t *testing.T) {
	tok := mustUserTok(t, "jwt-user")
	mutPath := mustPath(t, "devices:rename")

	// 1. PhaseDialing
	s := newTestSession(t, csync.SourceStatic, tok)
	assertRejectedUnavailable(t, s, "PhaseDialing")

	// 2. PhaseHandshaking (dynamic fetcher before token arrives)
	sDyn := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	sDyn.Step(csync.EvDialConnected{ConnID: 1})
	if sDyn.Phase() != csync.PhaseHandshaking {
		t.Fatalf("expected PhaseHandshaking, got %v", sDyn.Phase())
	}
	assertRejectedUnavailable(t, sDyn, "PhaseHandshaking")

	// Resolve handshake -> Connected + AuthResolved + Authenticated -> admitted!
	effHS := sDyn.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: 1, Success: true, Token: tok})
	_ = effHS
	if !sDyn.CanAdmitOnlineRequest() {
		t.Fatalf("expected CanAdmitOnlineRequest() == true after handshake auth")
	}
	drainReady(sDyn)

	// In-band RefreshAuth keeps AuthResolved + PublicAuthAuthenticated -> still admitted!
	sDyn.Step(csync.EvRefreshAuth{})
	if !sDyn.CanAdmitOnlineRequest() {
		t.Fatalf("expected CanAdmitOnlineRequest() == true during in-band RefreshAuth")
	}
	effOK := sDyn.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mutPath,
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})
	if len(effOK) != 1 {
		t.Fatalf("expected EffRequestCreated, got %#v", effOK)
	}
	if _, ok := effOK[0].(csync.EffRequestCreated); !ok {
		t.Fatalf("expected EffRequestCreated, got %#v", effOK[0])
	}
	drainReady(sDyn)

	// 3. Connected + PublicAuthNone -> rejected.
	sAnon := newTestSession(t, csync.SourceStatic, protocol.NoToken())
	sAnon.Step(csync.EvDialConnected{ConnID: 1})
	assertRejectedUnavailable(t, sAnon, "Connected+PublicAuthNone")

	// 4. Connected + AuthResolving (SetAuthFetcher while fenceActive, pubAuthState still stale or none) -> rejected!
	sDyn.Step(csync.EvSetAuthFetcher{})
	if sDyn.Phase() != csync.PhaseConnected || sDyn.AuthResolution() != csync.AuthResolving {
		t.Fatalf("expected PhaseConnected+AuthResolving, got %v/%v", sDyn.Phase(), sDyn.AuthResolution())
	}
	assertRejectedUnavailable(t, sDyn, "Connected+AuthResolving")

	// 5. Connected + AuthRetrying (PublicAuthFailed) -> rejected.
	sFail := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	sFail.Step(csync.EvDialConnected{ConnID: 1})
	sFail.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: 1, Success: false, ErrType: "err"})
	if sFail.Phase() != csync.PhaseConnected || sFail.AuthResolution() != csync.AuthRetrying {
		t.Fatalf("expected PhaseConnected+AuthRetrying, got %v/%v", sFail.Phase(), sFail.AuthResolution())
	}
	assertRejectedUnavailable(t, sFail, "Connected+AuthRetrying")

	// 6. PhaseDraining -> rejected.
	sDrain := newTestSession(t, csync.SourceStatic, tok)
	sDrain.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(sDrain)
	sDrain.Step(csync.EvReadExited{ConnID: 1, Reason: "eof"})
	if sDrain.Phase() != csync.PhaseDraining {
		t.Fatalf("expected PhaseDraining, got %v", sDrain.Phase())
	}
	assertRejectedUnavailable(t, sDrain, "PhaseDraining")

	// 7. PhaseBackoff -> rejected.
	sDrain.Step(csync.EvWriteExited{ConnID: 1, Reason: "eof"})
	if sDrain.Phase() != csync.PhaseBackoff {
		t.Fatalf("expected PhaseBackoff, got %v", sDrain.Phase())
	}
	assertRejectedUnavailable(t, sDrain, "PhaseBackoff")

	// 8. RequestMutation check for OnlineOnly == false disallowed only when OnlineOnly with non-mutation.
	sValid := newTestSession(t, csync.SourceStatic, tok)
	sValid.Step(csync.EvDialConnected{ConnID: 1})
	effAct := sValid.Step(csync.EvRequest{
		Type:       csync.RequestAction,
		UdfPath:    mustPath(t, "act:do"),
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})
	if len(effAct) != 1 || effAct[0] != (csync.EffRequestRejected{Kind: csync.FailUnavailable}) {
		t.Fatalf("expected OnlineOnly Action rejected with FailUnavailable, got %#v", effAct)
	}

	// 9. Rotation threshold reached -> rejected rather than queued unnumbered.
	sRot := csync.NewSession(csync.Config{
		SessionID:            "sess-rot",
		AuthSource:           csync.SourceStatic,
		InitialToken:         tok,
		InitialNextRequestID: csync.MaxRequestIDBeforeRotation,
		DialTimeout:          15 * time.Second,
		AuthFetchTimeout:     15 * time.Second,
		InactivityTimeout:    30 * time.Second,
		BackoffResetWindow:   time.Second,
		Backoff:              backoff.New(100*time.Millisecond, 15*time.Second, func() float64 { return 0.5 }),
	})
	sRot.Step(csync.EvStart{})
	sRot.Step(csync.EvDialConnected{ConnID: 1})
	assertRejectedUnavailable(t, sRot, "NearRotationThreshold")
}

func TestEvRequestOnlineDisconnectBeforeAndAfterSend(t *testing.T) {
	tok := mustUserTok(t, "jwt-user")
	mutPath := mustPath(t, "devices:rename")

	// Case A: Admitted + !EverAttempted + EvReadExited -> FailUnavailable, removed from outbox & core, NOT replayed.
	sA := newTestSession(t, csync.SourceStatic, tok)
	sA.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(sA) // consume Authenticate + MQS
	wUnsent := sA.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mutPath,
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})[0].(csync.EffRequestCreated).WaiterID
	// Disconnect BEFORE PopReady marks EverAttempted!
	effDrainA := sA.Step(csync.EvReadExited{ConnID: 1, Reason: "eof"})
	var gotNotifA *csync.RequestOutcome
	for _, e := range effDrainA {
		if x, ok := e.(csync.EffNotifyRequest); ok && x.WaiterID == wUnsent {
			out := x.Outcome
			gotNotifA = &out
		}
	}
	if gotNotifA == nil || gotNotifA.Kind != csync.FailUnavailable {
		t.Fatalf("Case A: expected FailUnavailable before PopReady, got %#v (eff=%#v)", gotNotifA, effDrainA)
	}
	sA.Step(csync.EvWriteExited{ConnID: 1, Reason: "eof"})
	sA.Step(csync.EvBackoffFired{})
	sA.Step(csync.EvDialConnected{ConnID: 2})
	for _, fr := range drainReady(sA) {
		if fr.Kind == csync.FrameRequest {
			t.Fatalf("Case A: unsent online request unexpectedly replayed after FailUnavailable: %#v", fr)
		}
	}

	// Case B: Admitted + PopReady (EverAttempted) + EvReadExited -> FailUnknown immediately,
	// stays in Core and replays with SAME SessionID & RequestID on reconnect; completes cleanly.
	sB := newTestSession(t, csync.SourceStatic, tok)
	sessID := sB.SessionID()
	sB.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(sB)
	wSent := sB.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mutPath,
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})[0].(csync.EffRequestCreated).WaiterID
	framesB := drainReady(sB)
	if len(framesB) != 1 || framesB[0].Kind != csync.FrameRequest {
		t.Fatalf("Case B: expected FrameRequest, got %#v", framesB)
	}
	origReqID := framesB[0].RequestID

	effDrainB := sB.Step(csync.EvReadExited{ConnID: 1, Reason: "eof"})
	var gotNotifB *csync.RequestOutcome
	for _, e := range effDrainB {
		if x, ok := e.(csync.EffNotifyRequest); ok && x.WaiterID == wSent {
			out := x.Outcome
			gotNotifB = &out
		}
	}
	if gotNotifB == nil || gotNotifB.Kind != csync.FailUnknown {
		t.Fatalf("Case B: expected FailUnknown after PopReady, got %#v", gotNotifB)
	}

	// Second disconnect notification during draining must not double-notify.
	effWriteB := sB.Step(csync.EvWriteExited{ConnID: 1, Reason: "eof"})
	for _, e := range effWriteB {
		if _, ok := e.(csync.EffNotifyRequest); ok {
			t.Fatalf("Case B: unexpected duplicate EffNotifyRequest on write exit: %#v", e)
		}
	}
	if sB.SessionID() != sessID {
		t.Fatalf("Case B: sessionID rotated (%q != %q) while replaying attempted mutation", sB.SessionID(), sessID)
	}

	sB.Step(csync.EvBackoffFired{})
	sB.Step(csync.EvDialConnected{ConnID: 2})
	replayed := drainReady(sB)
	var replayReq *csync.OutboxEntry
	for _, fr := range replayed {
		if fr.Kind == csync.FrameRequest && fr.WaiterID == wSent {
			replayReq = fr
		}
	}
	if replayReq == nil || replayReq.RequestID != origReqID {
		t.Fatalf("Case B: expected replay with same RequestID=%d, got %#v", origReqID, replayed)
	}
	// When server answers replay + Transition, Core cleans up silently without double-notifying waiter.
	tsCommit := protocol.Timestamp(10)
	effMR := sB.Step(csync.EvServerMessage{
		ConnID: 2,
		Message: protocol.MutationResponseMessage{
			RequestID: origReqID,
			Success:   true,
			Value:     protocol.Bool(true),
			TS:        &tsCommit,
		},
	})
	effTR := sB.Step(csync.EvServerMessage{ConnID: 2, Message: mkTransition(0, 0, 0, 1, 1, 10)})
	for _, e := range append(effMR, effTR...) {
		if _, ok := e.(csync.EffNotifyRequest); ok {
			t.Fatalf("Case B: unexpected waiter notification after already-returned FailUnknown: %#v", e)
		}
	}

	// Case C (M1): PopReady + MutationResponse(StatusCompleted) + EvReadExited BEFORE Transition
	// delivers the already-committed Value and TS immediately and removes the request (no replay).
	sC := newTestSession(t, csync.SourceStatic, tok)
	sC.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(sC)
	sC.Step(csync.EvServerMessage{ConnID: 1, Message: mkTransition(0, 0, 0, 1, 1, 2)})
	wComp := sC.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mutPath,
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})[0].(csync.EffRequestCreated).WaiterID
	compReqID := drainReady(sC)[0].RequestID
	tsFuture := protocol.Timestamp(50)
	effMRComp := sC.Step(csync.EvServerMessage{
		ConnID: 1,
		Message: protocol.MutationResponseMessage{
			RequestID: compReqID,
			Success:   true,
			Value:     protocol.Int64(1),
			TS:        &tsFuture,
		},
	})
	for _, e := range effMRComp {
		if _, ok := e.(csync.EffNotifyRequest); ok {
			t.Fatalf("Case C: expected no early completion before TS=50 Transition, got %#v", effMRComp)
		}
	}
	effDrainC := sC.Step(csync.EvReadExited{ConnID: 1, Reason: "eof"})
	var gotNotifC *csync.RequestOutcome
	for _, e := range effDrainC {
		if x, ok := e.(csync.EffNotifyRequest); ok && x.WaiterID == wComp {
			out := x.Outcome
			gotNotifC = &out
		}
	}
	if gotNotifC == nil || gotNotifC.Kind != csync.FailNone || gotNotifC.TS != 50 || !gotNotifC.Result.Value.Equal(protocol.Int64(1)) {
		t.Fatalf("Case C: expected FailNone(1, ts=50) for completed online mutation on drain, got %#v", gotNotifC)
	}
	sC.Step(csync.EvWriteExited{ConnID: 1, Reason: "eof"})
	sC.Step(csync.EvBackoffFired{})
	sC.Step(csync.EvDialConnected{ConnID: 2})
	for _, fr := range drainReady(sC) {
		if fr.Kind == csync.FrameRequest {
			t.Fatalf("Case C: already-completed online request unexpectedly replayed: %#v", fr)
		}
	}
	effTRC := sC.Step(csync.EvServerMessage{ConnID: 2, Message: mkTransition(0, 0, 0, 1, 1, 50)})
	for _, e := range effTRC {
		if _, ok := e.(csync.EffNotifyRequest); ok {
			t.Fatalf("Case C: unexpected notification on reconnect Transition: %#v", e)
		}
	}

	// Case D: EvClose returns FailUnknown for EverAttempted online write, FailNone for StatusCompleted
	// online write, and FailClientClosed for !EverAttempted.
	sD := newTestSession(t, csync.SourceStatic, tok)
	sD.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(sD)
	wSentClose := sD.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mutPath,
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})[0].(csync.EffRequestCreated).WaiterID
	drainReady(sD) // sentClose becomes EverAttempted=true
	wDoneClose := sD.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mutPath,
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})[0].(csync.EffRequestCreated).WaiterID
	doneReqID := drainReady(sD)[0].RequestID
	tsClose := protocol.Timestamp(99)
	sD.Step(csync.EvServerMessage{
		ConnID: 1,
		Message: protocol.MutationResponseMessage{
			RequestID: doneReqID,
			Success:   true,
			Value:     protocol.Int64(9),
			TS:        &tsClose,
		},
	})
	wUnsentClose := sD.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mutPath,
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})[0].(csync.EffRequestCreated).WaiterID
	// Do NOT drainReady(sD) so wUnsentClose remains !EverAttempted.
	effClose := sD.Step(csync.EvClose{})
	outcomes := make(map[uint64]csync.RequestOutcome)
	for _, e := range effClose {
		if x, ok := e.(csync.EffNotifyRequest); ok {
			outcomes[x.WaiterID] = x.Outcome
		}
	}
	if outcomes[wSentClose].Kind != csync.FailUnknown {
		t.Fatalf("Case D: sent online waiter got %v on Close, want FailUnknown", outcomes[wSentClose].Kind)
	}
	if outcomes[wDoneClose].Kind != csync.FailNone || outcomes[wDoneClose].TS != 99 {
		t.Fatalf("Case D: completed online waiter got %+v on Close, want FailNone TS=99", outcomes[wDoneClose])
	}
	if outcomes[wUnsentClose].Kind != csync.FailClientClosed {
		t.Fatalf("Case D: unsent online waiter got %v on Close, want FailClientClosed", outcomes[wUnsentClose].Kind)
	}
}

func TestFailStaleEpochClearsAttemptedBehindAuthFenceH1(t *testing.T) {
	tokA := mustUserTok(t, "jwt-A")
	adminTok, err := protocol.AdminToken("deploy-key", nil)
	if err != nil {
		t.Fatal(err)
	}

	s := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	s.Step(csync.EvDialConnected{ConnID: 1})
	s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: 1, Success: true, Token: tokA})
	drainReady(s)

	// Send a normal mutation in epoch 1 (EverAttempted=true), then drop before response.
	wOld := s.Step(csync.EvRequest{
		Type:    csync.RequestMutation,
		UdfPath: mustPath(t, "m:userOwned"),
		Args:    protocol.Object(nil),
	})[0].(csync.EffRequestCreated).WaiterID
	drainReady(s)

	s.Step(csync.EvReadExited{ConnID: 1, Reason: "eof"})
	s.Step(csync.EvWriteExited{ConnID: 1, Reason: "eof"})
	s.Step(csync.EvBackoffFired{})
	s.Step(csync.EvDialConnected{ConnID: 2})

	// Handshake fetch fails -> session enters Connected + AuthRetrying with epoch-1 mutation behind authFence.
	effFailHS := s.Step(csync.EvAuthFetched{ConnID: 2, AuthGen: 2, Success: false, ErrType: "err"})
	_ = effFailHS
	drainReady(s) // only MQS{0->1}; epoch-1 mutation stays fenced.

	// Switch identity to Admin -> H1 requires aborting the fenced stale-epoch mutation even though EverAttempted=true!
	effSwitch := s.Step(csync.EvSetAuthStatic{Token: adminTok})
	var gotAuthChanged bool
	for _, e := range effSwitch {
		if x, ok := e.(csync.EffNotifyRequest); ok && x.WaiterID == wOld && x.Outcome.Kind == csync.FailAuthChanged {
			gotAuthChanged = true
		}
	}
	if !gotAuthChanged {
		t.Fatalf("H1: expected FailAuthChanged for fenced stale-epoch EverAttempted request, got %#v", effSwitch)
	}

	// Only Authenticate(admin) may hit the wire on conn 2; epoch-1 mutation MUST NOT execute under adminTok!
	frames := drainReady(s)
	for _, fr := range frames {
		if fr.Kind == csync.FrameRequest {
			t.Fatalf("H1: stale epoch-1 mutation leaked under admin token: %#v", fr)
		}
	}
}

func TestCompletedMutationRemovedFromOutboxOnTransitionM3(t *testing.T) {
	tokA := mustUserTok(t, "jwt-A")
	tokB := mustUserTok(t, "jwt-B")
	s := newTestSession(t, csync.SourceFetcher, protocol.NoToken())
	s.Step(csync.EvDialConnected{ConnID: 1})
	s.Step(csync.EvAuthFetched{ConnID: 1, AuthGen: 1, Success: true, Token: tokA})
	drainReady(s)

	wID := s.Step(csync.EvRequest{
		Type:    csync.RequestMutation,
		UdfPath: mustPath(t, "m:complete"),
		Args:    protocol.Object(nil),
	})[0].(csync.EffRequestCreated).WaiterID
	reqID := drainReady(s)[0].RequestID
	tsFuture := protocol.Timestamp(50)
	s.Step(csync.EvServerMessage{
		ConnID:  1,
		Message: protocol.MutationResponseMessage{RequestID: reqID, Success: true, Value: protocol.Int64(5), TS: &tsFuture},
	})

	// Drop and fail handshake auth -> StatusCompleted request sits behind authFence in outbox.
	s.Step(csync.EvReadExited{ConnID: 1, Reason: "eof"})
	s.Step(csync.EvWriteExited{ConnID: 1, Reason: "eof"})
	s.Step(csync.EvBackoffFired{})
	s.Step(csync.EvDialConnected{ConnID: 2})
	s.Step(csync.EvAuthFetched{ConnID: 2, AuthGen: 2, Success: false, ErrType: "err"})
	drainReady(s) // consume MQS{0->1}; fenced StatusCompleted mutation remains behind authFence.

	// Server delivers Transition(TS=50) that finalizes wID while fenced.
	effTR := s.Step(csync.EvServerMessage{ConnID: 2, Message: mkTransition(0, 0, 0, 1, 0, 50)})
	var completed bool
	for _, e := range effTR {
		if x, ok := e.(csync.EffNotifyRequest); ok && x.WaiterID == wID && x.Outcome.Kind == csync.FailNone {
			completed = true
		}
	}
	if !completed {
		t.Fatalf("expected StatusCompleted waiter %d finalized by Transition, got %#v", wID, effTR)
	}

	// Switch to tokB -> outbox must NOT retain the finalized frame behind the fence!
	s.Step(csync.EvSetAuthStatic{Token: tokB})
	for _, fr := range drainReady(s) {
		if fr.Kind == csync.FrameRequest {
			t.Fatalf("M3: finalized mutation remained in outbox and leaked under tokB: %#v", fr)
		}
	}
}

func TestOnlineMutationStaticAuthErrorLimitM2(t *testing.T) {
	tok := mustUserTok(t, "jwt-bad")
	s := newTestSession(t, csync.SourceStatic, tok)
	s.Step(csync.EvDialConnected{ConnID: 1})
	drainReady(s)

	// Accumulate StaticAuthErrorLimit - 1 errors across reconnects (still below limit=3).
	for attempt := 0; attempt < 2; attempt++ {
		s.Step(csync.EvServerMessage{ConnID: uint64(attempt + 1), Message: protocol.AuthErrorMessage{Error: "bad"}})
		s.Step(csync.EvReadExited{ConnID: uint64(attempt + 1), Reason: "eof"})
		s.Step(csync.EvWriteExited{ConnID: uint64(attempt + 1), Reason: "eof"})
		s.Step(csync.EvBackoffFired{})
		s.Step(csync.EvDialConnected{ConnID: uint64(attempt + 2)})
		drainReady(s)
	}

	// Admit two online mutations on conn 3 before Transition clears consecutiveAuthErrors:
	// pop the first (EverAttempted=true), leave the second unpopped (!EverAttempted).
	wSent := s.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mustPath(t, "devices:rename"),
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})[0].(csync.EffRequestCreated).WaiterID
	drainReady(s)
	wUnsent := s.Step(csync.EvRequest{
		Type:       csync.RequestMutation,
		UdfPath:    mustPath(t, "devices:rename"),
		Args:       protocol.Object(nil),
		OnlineOnly: true,
	})[0].(csync.EffRequestCreated).WaiterID

	effAuthErr := s.Step(csync.EvServerMessage{ConnID: 3, Message: protocol.AuthErrorMessage{Error: "bad"}})
	got := make(map[uint64]csync.RequestFailureKind)
	for _, e := range effAuthErr {
		if x, ok := e.(csync.EffNotifyRequest); ok {
			got[x.WaiterID] = x.Outcome.Kind
		}
	}
	if got[wSent] != csync.FailUnknown {
		t.Fatalf("M2: EverAttempted online mutation got %v, want FailUnknown", got[wSent])
	}
	if got[wUnsent] != csync.FailUnavailable {
		t.Fatalf("M2: unattempted online mutation got %v, want FailUnavailable", got[wUnsent])
	}
}
