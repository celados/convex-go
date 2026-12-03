package convex

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/celados/convex-go/internal/protocol"
	"github.com/celados/convex-go/internal/testutil"
	"github.com/celados/convex-go/internal/transport"
)

func synctestClientOpts(dialer transport.Dialer, extra ...Option) []Option {
	opts := []Option{
		withDialer(dialer),
		withRandFloat(func() float64 { return 0.5 }),
	}
	return append(opts, extra...)
}

// Scenario 1: Inactivity Timeout & Ping Reset (29s+Ping+29s stays connected; 31s triggers reconnect).
func TestSyncInactivityTimeoutAndPingReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(dialer, WithInactivityTimeout(30*time.Second))...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		st, err := c.ConnectionState(ctx)
		if err != nil || st != StateConnected {
			t.Fatalf("state=%v err=%v, want StateConnected", st, err)
		}

		// 29s elapsed -> send Ping -> resets 30s inactivity timer.
		time.Sleep(29 * time.Second)
		synctest.Wait()
		if conn1.IsClosed() || len(dialer.Attempts()) != 1 {
			t.Fatalf("closed too early at 29s: closed=%v attempts=%d", conn1.IsClosed(), len(dialer.Attempts()))
		}
		conn1.SendServerMessage(protocol.PingMessage{})
		synctest.Wait()

		// Another 29s (58s total, 29s since Ping) -> STILL connected.
		time.Sleep(29 * time.Second)
		synctest.Wait()
		if conn1.IsClosed() || len(dialer.Attempts()) != 1 {
			t.Fatalf("closed too early at 29s after Ping: closed=%v attempts=%d", conn1.IsClosed(), len(dialer.Attempts()))
		}

		// +2s (31s silence since Ping) -> triggers InactiveServer reconnect.
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if !conn1.IsClosed() {
			t.Fatalf("expected conn1 closed on InactivityTimeout")
		}
		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if conn2.Cfg.LastCloseReason != "InactiveServer" {
			t.Fatalf("LastCloseReason=%q, want InactiveServer", conn2.Cfg.LastCloseReason)
		}
	})
}

// Scenario 2: Backoff Discipline, Stability Window & Static AuthError Storm (H6, N8).
func TestSyncBackoffDisciplineStabilityAndStaticAuthErrorStorm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		var dialMu sync.Mutex
		var dialTimes []time.Time
		snapDialTimes := func() []time.Time {
			dialMu.Lock()
			defer dialMu.Unlock()
			cp := make([]time.Time, len(dialTimes))
			copy(cp, dialTimes)
			return cp
		}
		dialer := testutil.NewMockDialer(func(attempt int, _ context.Context, cfg transport.DialConfig) (*testutil.MockConn, string, error) {
			dialMu.Lock()
			dialTimes = append(dialTimes, time.Now())
			dialMu.Unlock()
			if attempt <= 3 {
				return nil, "", errors.New("dial error")
			}
			return testutil.NewMockConn(cfg), "", nil
		})

		tok, err := UserToken("jwt-static")
		if err != nil {
			t.Fatal(err)
		}
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithAuth(tok),
				WithBackoff(100*time.Millisecond, 1*time.Second),
				WithBackoffResetWindow(1*time.Second),
			)...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		// 3 failed dials -> 50ms, 100ms, 200ms -> 4th dial at t = 350ms.
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()

		conn4, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		dts := snapDialTimes()
		if len(dts) != 4 {
			t.Fatalf("dialTimes count=%d, want 4", len(dts))
		}
		// Gaps: 50ms, 100ms, 200ms (with jitter 0.5).
		if g1 := dts[1].Sub(dts[0]); g1 != 50*time.Millisecond {
			t.Fatalf("gap1=%v, want 50ms", g1)
		}
		if g2 := dts[2].Sub(dts[1]); g2 != 100*time.Millisecond {
			t.Fatalf("gap2=%v, want 100ms", g2)
		}
		if g3 := dts[3].Sub(dts[2]); g3 != 200*time.Millisecond {
			t.Fatalf("gap3=%v, want 200ms", g3)
		}

		// Ping alone must NOT reset backoff even after backoffResetWindow!
		conn4.SendServerMessage(protocol.PingMessage{})
		synctest.Wait()
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		// Queue static Mutation and inject 3 AuthErrors -> 1st disconnect uses 400ms (NOT reset by Ping!).
		mutErrCh := make(chan error, 1)
		go func() {
			_, mErr := c.Mutation(ctx, "tasks:create", nil)
			mutErrCh <- mErr
		}()
		synctest.Wait()

		// AuthError #1 triggers draining + next backoff (400ms since Ping didn't reset).
		conn4.SendServerMessage(protocol.AuthErrorMessage{Error: "bad token 1"})
		synctest.Wait()
		time.Sleep(399 * time.Millisecond)
		synctest.Wait()
		if dtsBefore5 := snapDialTimes(); len(dtsBefore5) != 4 {
			t.Fatalf("dial 5 fired early (%v) indicating Ping reset backoff", dtsBefore5)
		}
		time.Sleep(1 * time.Millisecond)
		synctest.Wait()

		conn5, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// AuthError #2 and #3 on subsequent reconnects exhaust StaticAuthErrorLimit=3 -> ErrAuthFailed.
		conn5.SendServerMessage(protocol.AuthErrorMessage{Error: "bad token 2"})
		synctest.Wait()
		time.Sleep(1 * time.Second) // backoff 800ms -> cap 1s * 0.5 = 500ms
		synctest.Wait()
		conn6, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conn6.SendServerMessage(protocol.AuthErrorMessage{Error: "bad token 3"})
		synctest.Wait()

		if mErr := <-mutErrCh; !errors.Is(mErr, ErrAuthFailed) {
			t.Fatalf("static AuthError storm err=%v, want ErrAuthFailed", mErr)
		}

		// Now switch auth, send valid Transition past syncBarrier, stay healthy > backoffResetWindow -> resets backoff!
		if err := c.ClearAuth(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(1 * time.Second)
		synctest.Wait()
		conn7, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// ClearAuth sent Authenticate -> Identity=1; Subscribe sets QuerySet=1.
		sub, err := c.Subscribe(ctx, "tasks:list", nil)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := conn7.WaitSentAtLeast(ctx, 2); err != nil {
			t.Fatal(err)
		}
		conn7.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 10},
			Modifications: []protocol.StateModification{
				{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(1)},
			},
		})
		synctest.Wait()
		if _, err := sub.Next(ctx); err != nil {
			t.Fatal(err)
		}
		_ = sub.Close()

		// Survive full 1s stability window -> resets backoff failures to 0.
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()

		beforeDisconnect := len(snapDialTimes())
		tBefore := time.Now()
		conn7.FailRead(errors.New("drop"))
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if dtsAfter := snapDialTimes(); len(dtsAfter) != beforeDisconnect+1 {
			t.Fatalf("expected reconnect after reset delay 50ms, dialTimes=%v (since %v)", dtsAfter, tBefore)
		}
	})
}

// Scenario 3: Dial Timeout, Late evConnected After Timeout & Auth Fetch Timeout (M3, N5).
func TestSyncDialTimeoutLateDialSuccessAndAuthFetchTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		dial1Release := make(chan struct{})
		lateConn := testutil.NewMockConn(transport.DialConfig{})
		var fetchCalls atomic.Int32

		dialer := testutil.NewMockDialer(func(attempt int, _ context.Context, cfg transport.DialConfig) (*testutil.MockConn, string, error) {
			if attempt == 1 {
				// Deliberately ignore ctx.Done() and return lateConn after release!
				<-dial1Release
				lateConn.Cfg = cfg
				return lateConn, "", nil
			}
			return testutil.NewMockConn(cfg), "", nil
		})

		tok, _ := UserToken("jwt-recovered")
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithDialTimeout(15*time.Second),
				WithAuthFetchTimeout(5*time.Second),
				WithBackoff(100*time.Millisecond, 1*time.Second),
				WithAuthFetcher(func(fctx context.Context, _ bool) (AuthToken, error) {
					n := fetchCalls.Add(1)
					if n == 1 {
						// Hang until AuthFetchTimeout cancels fctx.
						<-fctx.Done()
						return AuthToken{}, fctx.Err()
					}
					return tok, nil
				}),
			)...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		synctest.Wait()
		// Trigger 15s DialTimeout.
		time.Sleep(15*time.Second + 10*time.Millisecond)
		synctest.Wait()

		// Backoff (50ms) -> dial 2 starts and succeeds!
		time.Sleep(60 * time.Millisecond)
		synctest.Wait()
		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}

		// Now release late attempt 1 -> connCtx1 was canceled, so lateConn MUST close immediately!
		close(dial1Release)
		synctest.Wait()
		if !lateConn.IsClosed() || lateConn.ClosedCount() < 1 {
			t.Fatalf("late dial connection was not closed immediately! closed=%v count=%d", lateConn.IsClosed(), lateConn.ClosedCount())
		}
		if len(dialer.Attempts()) != 2 {
			t.Fatalf("expected 2 dial attempts, got %d", len(dialer.Attempts()))
		}

		// Attempt 2 enters Handshaking -> first AuthFetcher call hangs 5s -> AuthFetchTimeout!
		time.Sleep(5*time.Second + 10*time.Millisecond)
		synctest.Wait()

		// AuthFetchTimeout moves Session into Connected(AuthRetrying) and schedules retry timer (50ms).
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()

		sent, err := conn2.WaitSentAtLeast(ctx, 2)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := sent[0].(protocol.ModifyQuerySetMessage); !ok {
			t.Fatalf("expected ModifyQuerySet first on conn2, got %T", sent[0])
		}
		authMsg, ok := sent[1].(protocol.AuthenticateMessage)
		if !ok || !authMsg.Token.Equal(tok.raw) {
			t.Fatalf("expected recovered Authenticate(jwt-recovered), got %#v", sent[1])
		}
	})
}

// Scenario 4: Auth Callback Waiting on Reconnect Deadlock Regression.
func TestSyncAuthCallbackWaitingOnReconnectNoDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		dialer := testutil.NewMockDialer(nil)
		reconnectedCh := make(chan struct{})
		tok1, _ := UserToken("jwt-1")
		tok2, _ := UserToken("jwt-2")

		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithBackoff(50*time.Millisecond, 500*time.Millisecond),
				WithAuthFetcher(func(fctx context.Context, forceRefresh bool) (AuthToken, error) {
					if !forceRefresh {
						return tok1, nil
					}
					select {
					case <-reconnectedCh:
						return tok2, nil
					case <-fctx.Done():
						return AuthToken{}, fctx.Err()
					}
				}),
			)...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		conn1.SendServerMessage(protocol.AuthErrorMessage{Error: "expired"})
		conn1.SendServerMessage(protocol.PingMessage{})
		synctest.Wait()

		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		// AuthFetcher(forceRefresh=true) is blocked waiting for signal while Session is PhaseHandshaking.
		close(reconnectedCh)
		synctest.Wait()

		sent, err := conn2.WaitSentAtLeast(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		authMsg, ok := sent[0].(protocol.AuthenticateMessage)
		if !ok || !authMsg.Token.Equal(tok2.raw) {
			t.Fatalf("expected tok2 after reconnect, got %T", sent[0])
		}
	})
}

// Scenario 5: Stale Connection Isolation (AuthError + trailing stale Transition on draining conn).
func TestSyncStaleConnectionIsolationTrailingTransition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(dialer, WithBackoff(50*time.Millisecond, 500*time.Millisecond))...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		sub, err := c.Subscribe(ctx, "items:list", nil)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, TS: 1},
			Modifications: []protocol.StateModification{
				{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(10)},
			},
		})
		res1, err := sub.Next(ctx)
		if err != nil || !res1.Value().Equal(Int64(10)) {
			t.Fatalf("res1=%v err=%v", res1, err)
		}

		// Trigger draining via AuthError + enqueue a stale trailing Transition on conn1.
		conn1.SendServerMessage(protocol.AuthErrorMessage{Error: "stale auth"})
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{QuerySet: 1, TS: 1},
			EndVersion:   protocol.StateVersion{QuerySet: 1, TS: 2},
			Modifications: []protocol.StateModification{
				{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(999)},
			},
		})
		synctest.Wait()

		// Advance past backoff -> exactly 1 reconnect (attempt 2, never attempt 3).
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if len(dialer.Attempts()) != 2 {
			t.Fatalf("expected 2 dial attempts (no double reconnect), got %d", len(dialer.Attempts()))
		}

		// Verify stale value 999 did NOT poison sub mailbox!
		subCtx, cancelSub := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancelSub()
		if leaked, nErr := sub.Next(subCtx); nErr == nil {
			t.Fatalf("stale Transition poisoned subscriber with %v", leaked)
		}
	})
}

// Scenario 6: Blocked Write Ignoring connCtx Unblocked Only by CloseNow (H8).
func TestSyncBlockedWriteIgnoreCtxUnblockedByCloseNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		conn1 := testutil.NewMockConn(transport.DialConfig{})
		conn1.IgnoreCtxBlockedWrite.Store(true)

		dialer := testutil.NewMockDialer(func(_ int, _ context.Context, cfg transport.DialConfig) (*testutil.MockConn, string, error) {
			conn1.Cfg = cfg
			return conn1, "", nil
		})
		c, err := NewClient("https://example.convex.cloud", synctestClientOpts(dialer)...)
		if err != nil {
			t.Fatal(err)
		}

		go func() { _, _ = c.Mutation(ctx, "tasks:run", nil) }()
		// Wait until writePump enters conn1.WriteMessage and blocks ignoring ctx.Done().
		<-conn1.WriteEnteredCh
		synctest.Wait()

		// Client.Close() calls CancelConn -> CloseNow(), which MUST unblock writePump promptly.
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		if !conn1.IsClosed() {
			t.Fatalf("expected CloseNow invoked on conn1")
		}
	})
}

// Scenario 7: Unbuffered writeCh Handoff & Sticky EverAttempted Boundary.
func TestSyncWriteChHandoffAndStickyEverAttemptedBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		write1Gate := make(chan struct{})
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(dialer, WithBackoff(5*time.Second, 10*time.Second))...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conn1.SetWriteHook(func(wctx context.Context, msg protocol.ClientMessage) error {
			if _, ok := msg.(protocol.ActionMessage); ok {
				select {
				case <-write1Gate:
				case <-wctx.Done():
					return wctx.Err()
				}
			}
			return nil
		})

		// Action1 crosses unbuffered writeCh (EverAttempted=true) and blocks inside WriteHook.
		act1ErrCh := make(chan error, 1)
		go func() {
			_, aErr := c.Action(ctx, "actions:one", nil)
			act1ErrCh <- aErr
		}()
		<-conn1.WriteEnteredCh
		synctest.Wait()

		// Action2 sits BEHIND writeCh in Session.outbox (!EverAttempted); cancel via ctx2.
		ctx2, cancel2 := context.WithCancel(ctx)
		act2ErrCh := make(chan error, 1)
		go func() {
			_, aErr := c.Action(ctx2, "actions:two", nil)
			act2ErrCh <- aErr
		}()
		synctest.Wait()
		cancel2()
		synctest.Wait()
		if aErr := <-act2ErrCh; !errors.Is(aErr, context.Canceled) {
			t.Fatalf("canceled queued Action2 err=%v, want context.Canceled", aErr)
		}

		// Disconnect conn1 -> Action1 fails IMMEDIATELY at OnDisconnect (before 5s backoff reconnect) and never replays!
		conn1.FailRead(errors.New("eof"))
		close(write1Gate)
		synctest.Wait()

		select {
		case aErr := <-act1ErrCh:
			if aErr == nil {
				t.Fatal("expected Action1 error on in-flight disconnect")
			}
		case <-time.After(100 * time.Millisecond):
			t.Fatal("Action1 did not fail immediately at OnDisconnect; waited for reconnect")
		}

		// Advance past 5s backoff -> conn2 connects, MUST NOT contain Action1 or Action2!
		time.Sleep(5 * time.Second)
		synctest.Wait()
		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range conn2.SentMessages() {
			if am, ok := m.(protocol.ActionMessage); ok {
				t.Fatalf("unexpected replayed Action on conn2: %+v", am)
			}
		}
	})
}

// Scenario 8: Auth Fence & Runtime Fetcher Swap (N1, N2, N4).
func TestSyncAuthFenceAndRuntimeFetcherSwap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		tokA, _ := UserToken("jwt-A")
		tokB, _ := UserToken("jwt-B")
		tokRec, _ := UserToken("jwt-recovered")

		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithBackoff(50*time.Millisecond, 500*time.Millisecond),
				WithAuthFetcher(func(_ context.Context, _ bool) (AuthToken, error) {
					return tokA, nil
				}),
			)...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn1.WaitSentAtLeast(ctx, 2); err != nil {
			t.Fatal(err)
		}
		// Advance server QuerySet=1, Identity=1 so conn1 clears syncBarrier cleanly.
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 1},
		})
		synctest.Wait()

		watchConn, err := c.WatchConnectionState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ev0, err := watchConn.Next(ctx)
		if err != nil || ev0.State != StateConnected || ev0.AuthState != AuthStateAuthenticated {
			t.Fatalf("initial connWatch=%+v err=%v", ev0, err)
		}

		// Pause MutationA1 write halfway while swapping AuthFetcher(fB) and queuing MutationB2.
		mutAGate := make(chan struct{})
		fBGate := make(chan struct{})
		var gateOnce sync.Once
		conn1.SetWriteHook(func(wctx context.Context, msg protocol.ClientMessage) error {
			if mm, ok := msg.(protocol.MutationMessage); ok && mm.UdfPath.Canonical() == "mod.js:mutA" {
				gateOnce.Do(func() {})
				select {
				case <-mutAGate:
				case <-wctx.Done():
					return wctx.Err()
				}
			}
			return nil
		})

		mutAResCh := make(chan Value, 1)
		mutAErrCh := make(chan error, 1)
		go func() {
			v, mErr := c.Mutation(ctx, "mod:mutA", nil)
			mutAResCh <- v
			mutAErrCh <- mErr
		}()
		<-conn1.WriteEnteredCh
		synctest.Wait()

		// Swap fetcher fA -> fB at runtime while Connected.
		if err := c.SetAuthFetcher(ctx, func(fctx context.Context, _ bool) (AuthToken, error) {
			select {
			case <-fBGate:
				return tokB, nil
			case <-fctx.Done():
				return AuthToken{}, fctx.Err()
			}
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		// Queue MutationB2 behind authFence!
		mutBErrCh := make(chan error, 1)
		go func() {
			_, mErr := c.Mutation(ctx, "mod:mutB", nil)
			mutBErrCh <- mErr
		}()
		synctest.Wait()

		// Release MutationA1 write first; verify MutationB2 does NOT go out ahead of Authenticate(B)!
		close(mutAGate)
		synctest.Wait()
		if _, err := conn1.WaitSentAtLeast(ctx, 4); err != nil { // Auth(A), MQS(0->1), Mut(A1), Auth(None)
			t.Fatal(err)
		}

		// Release fB -> emits Auth(tokB), then unblocks Mut(B2)!
		close(fBGate)
		synctest.Wait()
		sent, err := conn1.WaitSentAtLeast(ctx, 6)
		if err != nil {
			t.Fatal(err)
		}

		var summary []string
		var mutAReqID, mutBReqID uint32
		for _, m := range sent {
			switch x := m.(type) {
			case protocol.AuthenticateMessage:
				summary = append(summary, fmt.Sprintf("Auth(%d)", x.Token.Kind()))
			case protocol.MutationMessage:
				summary = append(summary, fmt.Sprintf("Mut(%s)", x.UdfPath.Canonical()))
				if x.UdfPath.Canonical() == "mod.js:mutA" {
					mutAReqID = x.RequestID
				}
				if x.UdfPath.Canonical() == "mod.js:mutB" {
					mutBReqID = x.RequestID
				}
			}
		}
		wantOrder := []string{
			fmt.Sprintf("Auth(%d)", protocol.AuthKindUser),
			"Mut(mod.js:mutA)",
			fmt.Sprintf("Auth(%d)", protocol.AuthKindNone),
			fmt.Sprintf("Auth(%d)", protocol.AuthKindUser),
			"Mut(mod.js:mutB)",
		}
		if strings.Join(summary, ",") != strings.Join(wantOrder, ",") {
			t.Fatalf("wire order=%v, want %v", summary, wantOrder)
		}

		// ConnectionState MUST remain StateConnected (no fake StateConnecting event!).
		stNow, err := c.ConnectionState(ctx)
		if err != nil || stNow != StateConnected {
			t.Fatalf("expected StateConnected during runtime swap, got %v err=%v", stNow, err)
		}

		// Deliver MutationResponse for MutationA1 -> succeeds cleanly!
		tsA := protocol.Timestamp(2)
		conn1.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: mutAReqID,
			Success:   true,
			Value:     protocol.Int64(42),
			TS:        &tsA,
		})
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 1},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 3, TS: 3},
		})
		synctest.Wait()
		if aErr := <-mutAErrCh; aErr != nil {
			t.Fatalf("MutationA1 failed: %v", aErr)
		}
		if v := <-mutAResCh; !v.Equal(Int64(42)) {
			t.Fatalf("MutationA1 val=%v, want 42", v)
		}
		// Resolve MutationB2.
		tsB := protocol.Timestamp(4)
		conn1.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: mutBReqID,
			Success:   true,
			Value:     protocol.Int64(99),
			TS:        &tsB,
		})
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{QuerySet: 1, Identity: 3, TS: 3},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 3, TS: 5},
		})
		if bErr := <-mutBErrCh; bErr != nil {
			t.Fatalf("MutationB2 failed: %v", bErr)
		}

		// Subcase B (N4): Failing fetcher enters AuthRetrying; requests under that epoch fail with ErrAuthFailed
		// after retry budget exhausts WITHOUT executing anonymously; subsequent recovery executes cleanly!
		var shouldRecover atomic.Bool
		if err := c.SetAuthFetcher(ctx, func(_ context.Context, _ bool) (AuthToken, error) {
			if shouldRecover.Load() {
				return tokRec, nil
			}
			return AuthToken{}, errors.New("temporary oidc outage")
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		baseSentCount := len(conn1.SentMessages())
		failMutErrCh := make(chan error, 1)
		go func() {
			_, mErr := c.Mutation(ctx, "mod:mutF", nil)
			failMutErrCh <- mErr
		}()
		synctest.Wait()

		// Trigger retries (authRetryBudget=3).
		for i := 0; i < 4; i++ {
			time.Sleep(1 * time.Second)
			synctest.Wait()
		}

		if fErr := <-failMutErrCh; !errors.Is(fErr, ErrAuthFailed) {
			t.Fatalf("expected ErrAuthFailed after retry exhaustion, got %v", fErr)
		}
		// Ensure mutF NEVER leaked anonymously onto conn1!
		for _, m := range conn1.SentMessages()[baseSentCount:] {
			if mm, ok := m.(protocol.MutationMessage); ok {
				t.Fatalf("Mutation %s leaked anonymously past AuthRetrying fence (N4)!", mm.UdfPath.Canonical())
			}
		}

		// Recover fetcher -> future retry recovers -> Mutation executes cleanly!
		shouldRecover.Store(true)
		time.Sleep(1 * time.Second)
		synctest.Wait()

		recErrCh := make(chan error, 1)
		go func() {
			_, mErr := c.Mutation(ctx, "mod:mutRecovered", nil)
			recErrCh <- mErr
		}()
		synctest.Wait()
		allMsgs := conn1.SentMessages()
		lastMut, ok := allMsgs[len(allMsgs)-1].(protocol.MutationMessage)
		if !ok || lastMut.UdfPath.Canonical() != "mod.js:mutRecovered" {
			t.Fatalf("expected mutRecovered sent after recovery, got %T", allMsgs[len(allMsgs)-1])
		}
		tsRec := protocol.Timestamp(6)
		conn1.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: lastMut.RequestID,
			Success:   true,
			Value:     protocol.Bool(true),
			TS:        &tsRec,
		})
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{QuerySet: 1, Identity: 3, TS: 5},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 5, TS: 7},
		})
		if rErr := <-recErrCh; rErr != nil {
			t.Fatalf("mutRecovered failed: %v", rErr)
		}
		_ = watchConn.Close()
	})
}

// Scenario 9: Close() Under Self-Closing and Blocking User AuthFetcher (H1).
func TestSyncCloseUnderBlockingAndSelfClosingAuthFetcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Subcase A: AuthFetcher invokes c.Close() synchronously -> zero deadlock.
		dialer1 := testutil.NewMockDialer(nil)
		clientCh := make(chan *Client, 1)
		c1Closed := make(chan struct{})
		c1, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(dialer1, WithAuthFetcher(func(_ context.Context, _ bool) (AuthToken, error) {
				target := <-clientCh
				_ = target.Close()
				close(c1Closed)
				return NoToken(), nil
			}))...,
		)
		if err != nil {
			t.Fatal(err)
		}
		clientCh <- c1
		synctest.Wait()
		<-c1Closed
		_ = c1.Close()

		// Subcase B: AuthFetcher ignores fetchCtx and unblocks ONLY after c2.Close() returns.
		dialer2 := testutil.NewMockDialer(nil)
		unblockFetcher := make(chan struct{})
		fetcherEntered := make(chan struct{})
		c2, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(dialer2, WithAuthFetcher(func(_ context.Context, _ bool) (AuthToken, error) {
				select {
				case fetcherEntered <- struct{}{}:
				default:
				}
				<-unblockFetcher
				return NoToken(), nil
			}))...,
		)
		if err != nil {
			t.Fatal(err)
		}
		<-fetcherEntered

		closeDone := make(chan struct{})
		go func() {
			_ = c2.Close()
			close(closeDone)
		}()
		// Close() MUST return BEFORE unblockFetcher closes!
		<-closeDone
		close(unblockFetcher)
		synctest.Wait()
	})
}

// Scenario 10: Full-Suite Secret Redaction Canary (M5).
func TestSyncSecretRedactionCanary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		const jwtCanary = "SECRET_JWT_CANARY_999"
		const adminCanary = "SECRET_DEPLOY_KEY_888"

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

		jwtTok, err := UserToken(jwtCanary)
		if err != nil {
			t.Fatal(err)
		}
		adminTok, err := AdminToken(adminCanary, nil)
		if err != nil {
			t.Fatal(err)
		}

		// Verify fmt formatting & slog Valuer redact immediately.
		formatted := fmt.Sprintf("%s %v %#v | %s %v %#v", jwtTok, jwtTok, jwtTok, adminTok, adminTok, adminTok)
		if strings.Contains(formatted, jwtCanary) || strings.Contains(formatted, adminCanary) {
			t.Fatalf("AuthToken formatting leaked secret canary: %s", formatted)
		}

		dialer := testutil.NewMockDialer(nil)
		var mode atomic.Int32
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithLogger(logger),
				WithBackoff(50*time.Millisecond, 100*time.Millisecond),
				WithAuthFetcher(func(_ context.Context, _ bool) (AuthToken, error) {
					switch mode.Load() {
					case 0:
						return jwtTok, nil
					case 1:
						return AuthToken{}, fmt.Errorf("err carrying %s", jwtCanary)
					default:
						panic("panic carrying " + adminCanary)
					}
				}),
			)...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn1.WaitSentAtLeast(ctx, 1); err != nil {
			t.Fatal(err)
		}

		// Log outbound Authenticate message intentionally via slog.
		sent := conn1.SentMessages()
		logger.Info("outbound", "msg", sent[0], "tok", jwtTok)

		// Exercise SetAuth + SetAdminAuth + erroring/panicking AuthFetcher.
		_ = c.SetAdminAuth(ctx, adminCanary, nil)
		synctest.Wait()

		mode.Store(1)
		_ = c.SetAuthFetcher(ctx, func(_ context.Context, _ bool) (AuthToken, error) {
			return AuthToken{}, fmt.Errorf("fetcher failed: %s", jwtCanary)
		})
		synctest.Wait()

		mode.Store(2)
		_ = c.SetAuthFetcher(ctx, func(_ context.Context, _ bool) (AuthToken, error) {
			panic("boom " + adminCanary)
		})
		synctest.Wait()
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		_ = c.Close()

		logs := logBuf.String()
		if strings.Contains(logs, jwtCanary) || strings.Contains(logs, adminCanary) {
			t.Fatalf("secret canary leaked in logs:\n%s", logs)
		}
	})
}

func TestSyncMaxMessageBytesMinusOneAndOptionValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient("https://example.convex.cloud", synctestClientOpts(dialer, WithMaxMessageBytes(-1))...)
		if err != nil {
			t.Fatalf("WithMaxMessageBytes(-1) unexpected error: %v", err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if conn1.Cfg.MaxMessageBytes != -1 {
			t.Fatalf("expected MaxMessageBytes=-1 propagated to dialer, got %d", conn1.Cfg.MaxMessageBytes)
		}

		for _, bad := range []int64{0, -2} {
			if _, badErr := NewClient("https://example.convex.cloud", WithMaxMessageBytes(bad)); !errors.Is(badErr, ErrInvalidConfig) {
				t.Fatalf("WithMaxMessageBytes(%d) err=%v, want ErrInvalidConfig", bad, badErr)
			}
		}
	})
}

func TestSyncDedupedQueryAcrossReconnectAndAuthRetryingR1(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(dialer, WithBackoff(50*time.Millisecond, 500*time.Millisecond))...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		sub1, err := c.Subscribe(ctx, "items:dup", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub1.Close() }()
		synctest.Wait()

		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, TS: 1},
			Modifications: []protocol.StateModification{
				{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(123)},
			},
		})
		res1, err := sub1.Next(ctx)
		if err != nil || !res1.Value().Equal(Int64(123)) {
			t.Fatalf("sub1 initial=%v err=%v", res1, err)
		}

		// Disconnect conn1 -> Query("items:dup") joins during PhaseBackoff!
		conn1.FailRead(errors.New("drop"))
		synctest.Wait()

		qResCh := make(chan Value, 1)
		qErrCh := make(chan error, 1)
		go func() {
			v, qErr := c.Query(ctx, "items:dup", nil)
			qResCh <- v
			qErrCh <- qErr
		}()
		synctest.Wait()

		// Reconnect conn2 -> server delivers SAME value 123 on MQS{0->1}; deduped Query MUST receive it!
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conn2.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, TS: 2},
			Modifications: []protocol.StateModification{
				{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(123)},
			},
		})
		synctest.Wait()

		if qErr := <-qErrCh; qErr != nil {
			t.Fatalf("R1 deduped Query during reconnect failed: %v", qErr)
		}
		if v := <-qResCh; !v.Equal(Int64(123)) {
			t.Fatalf("R1 deduped Query=%v, want 123", v)
		}
	})
}

func TestSyncHandshakeAuthFailureKeepsMutationFencedAndBackoffIndependentR5R6(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		tokA, _ := UserToken("jwt-A")
		var failHandshake atomic.Bool

		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithBackoff(100*time.Millisecond, 1*time.Second),
				WithAuthFetcher(func(_ context.Context, _ bool) (AuthToken, error) {
					if failHandshake.Load() {
						return AuthToken{}, errors.New("temporary oidc outage")
					}
					return tokA, nil
				}),
			)...,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn1.WaitSentAtLeast(ctx, 2); err != nil {
			t.Fatal(err)
		}
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 1},
		})
		synctest.Wait()

		// Launch mutA on conn1 and ensure it hits the wire (EverAttempted=true).
		mutResCh := make(chan Value, 1)
		mutErrCh := make(chan error, 1)
		go func() {
			v, mErr := c.Mutation(ctx, "m:retryable", nil)
			mutResCh <- v
			mutErrCh <- mErr
		}()
		if _, err := conn1.WaitSentAtLeast(ctx, 3); err != nil {
			t.Fatal(err)
		}
		mutReqID := conn1.SentMessages()[2].(protocol.MutationMessage).RequestID

		// Drop conn1 while fetcher fails on reconnect conn2 handshake -> R6: mutA waits behind fence, NOT aborted!
		failHandshake.Store(true)
		conn1.FailRead(errors.New("drop"))
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()

		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn2.WaitSentAtLeast(ctx, 1); err != nil {
			t.Fatal(err)
		}
		// Ensure mutA stays fenced behind MQS{0->1} (zero MutationMessages sent anonymously!).
		for _, m := range conn2.SentMessages() {
			if _, isMut := m.(protocol.MutationMessage); isMut {
				t.Fatal("R6 violation: replayed Mutation leaked anonymously past handshake AuthRetrying fence")
			}
		}

		// Auth recovery on retry -> Authenticate(tokA) + replayed mutA(SAME RequestID) sent and succeeds!
		failHandshake.Store(false)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		sent2, err := conn2.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		rm, ok := sent2[2].(protocol.MutationMessage)
		if !ok || rm.RequestID != mutReqID {
			t.Fatalf("expected replayed Mutation reqID=%d, got %#v", mutReqID, sent2)
		}
		ts := protocol.Timestamp(10)
		conn2.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: mutReqID,
			Success:   true,
			Value:     protocol.Int64(88),
			TS:        &ts,
		})
		conn2.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 10},
		})
		synctest.Wait()

		if mErr := <-mutErrCh; mErr != nil {
			t.Fatalf("mutA failed after recovery: %v", mErr)
		}
		if v := <-mutResCh; !v.Equal(Int64(88)) {
			t.Fatalf("mutA=%v, want 88", v)
		}
	})
}
