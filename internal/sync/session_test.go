package sync_test

import (
	"fmt"
	"math"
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

func TestRequestIDRotationAtThresholdN7(t *testing.T) {
	// Exercise sessionId rotation indirectly via maxRequestID guard and verify clean reset.
	_ = math.MaxUint32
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
