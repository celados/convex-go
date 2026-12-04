package convex

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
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

func TestWithHTTPClientOptionAndValidation(t *testing.T) {
	if _, err := NewClient("https://example.convex.cloud", WithHTTPClient(nil)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("WithHTTPClient(nil) err=%v, want ErrInvalidConfig", err)
	}
	hc := &http.Client{Timeout: 5 * time.Second}
	cfg := defaultClientConfig()
	if err := WithHTTPClient(hc)(&cfg); err != nil {
		t.Fatalf("WithHTTPClient valid returned err: %v", err)
	}
	wd, ok := cfg.dialer.(transport.WebSocketDialer)
	if !ok || wd.HTTPClient != hc {
		t.Fatalf("dialer=%#v, want WebSocketDialer with custom HTTPClient", cfg.dialer)
	}
}

func TestSynctestTSAccessorsOnSubscribeCacheWatchAllAndMutation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient("https://example.convex.cloud", synctestClientOpts(dialer)...)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()

		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		sub1, err := c.Subscribe(ctx, "devices:list", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub1.Close() }()
		watchAll, err := c.WatchAll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = watchAll.Close() }()
		synctest.Wait()

		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 2, TS: 100},
			Modifications: []protocol.StateModification{
				{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(1)},
			},
		})
		res1, err := sub1.Next(ctx)
		if err != nil || res1.TS() != 100 || !res1.Value().Equal(Int64(1)) {
			t.Fatalf("sub1=(val=%v ts=%d err=%v), want val=1 ts=100", res1.Value(), res1.TS(), err)
		}
		qr1, err := watchAll.Next(ctx)
		if err != nil || qr1.TS() != 100 {
			t.Fatalf("watchAll=(ts=%d err=%v), want ts=100", qr1.TS(), err)
		}
		if rSnap, ok := qr1.Get(sub1.ID()); !ok || rSnap.TS() != 100 {
			t.Fatalf("watchAll entry=(%v, %v), want ts=100", rSnap, ok)
		}

		// Equal remains value/error equality even when TS differs.
		if !res1.Equal(NewValueResult(Int64(1))) {
			t.Fatal("FunctionResult.Equal must ignore TS metadata")
		}

		// Deduped Subscribe returns cached value with preserved TS=100.
		sub2, err := c.Subscribe(ctx, "devices:list", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub2.Close() }()
		res2, err := sub2.Next(ctx)
		if err != nil || res2.TS() != 100 || !res2.Value().Equal(Int64(1)) {
			t.Fatalf("sub2 cached=(val=%v ts=%d err=%v), want val=1 ts=100", res2.Value(), res2.TS(), err)
		}

		// MutationWithTS waits until remoteVersion.TS >= commitTS and surfaces commitTS alongside subscriber delivery.
		mutResCh := make(chan MutationResult, 1)
		mutErrCh := make(chan error, 1)
		go func() {
			mr, mErr := c.MutationWithTS(ctx, "devices:rename", nil)
			mutResCh <- mr
			mutErrCh <- mErr
		}()
		sent, err := conn1.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		mutReqID := sent[len(sent)-1].(protocol.MutationMessage).RequestID
		commitTS := protocol.Timestamp(150)
		conn1.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: mutReqID,
			Success:   true,
			Value:     protocol.Int64(2),
			TS:        &commitTS,
		})
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{QuerySet: 2, TS: 100},
			EndVersion:   protocol.StateVersion{QuerySet: 2, TS: 160},
			Modifications: []protocol.StateModification{
				{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(2)},
			},
		})
		synctest.Wait()

		if mErr := <-mutErrCh; mErr != nil {
			t.Fatalf("MutationWithTS failed: %v", mErr)
		}
		mr := <-mutResCh
		if mr.TS != 150 || !mr.Value.Equal(Int64(2)) {
			t.Fatalf("MutationResult=%+v, want Value=2 TS=150", mr)
		}
		res1Updated, err := sub1.Next(ctx)
		if err != nil || res1Updated.TS() != 160 || res1Updated.TS() < mr.TS {
			t.Fatalf("sub update TS=%d (want 160 >= %d, err=%v)", res1Updated.TS(), mr.TS, err)
		}
	})
}

func TestSynctestReconnectSkipsBackoffAndReplaysMutation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		var dialTimes []time.Time
		dialer := testutil.NewMockDialer(func(_ int, _ context.Context, cfg transport.DialConfig) (*testutil.MockConn, string, error) {
			dialTimes = append(dialTimes, time.Now())
			return testutil.NewMockConn(cfg), "", nil
		})
		tok, _ := UserToken("jwt-A")
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(dialer, WithAuth(tok), WithBackoff(5*time.Second, 10*time.Second))...,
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

		mutResCh := make(chan MutationResult, 1)
		mutErrCh := make(chan error, 1)
		go func() {
			mr, mErr := c.MutationWithTS(ctx, "devices:rename", nil)
			mutResCh <- mr
			mutErrCh <- mErr
		}()
		sent1, err := conn1.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		origReqID := sent1[2].(protocol.MutationMessage).RequestID

		// Calling Reconnect() must immediately dial conn2 without sleeping for the 5s backoff and replay the mutation.
		if err := c.Reconnect(ctx); err != nil {
			t.Fatalf("Reconnect failed: %v", err)
		}
		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !conn1.IsClosed() {
			t.Fatal("expected conn1 closed after Reconnect")
		}
		if conn2.Cfg.LastCloseReason != "Reconnect" {
			t.Fatalf("LastCloseReason=%q, want Reconnect", conn2.Cfg.LastCloseReason)
		}
		if !dialTimes[1].Equal(dialTimes[0]) {
			t.Fatalf("Reconnect waited for backoff: delta=%v", dialTimes[1].Sub(dialTimes[0]))
		}
		sent2, err := conn2.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		replayed, ok := sent2[2].(protocol.MutationMessage)
		if !ok || replayed.RequestID != origReqID {
			t.Fatalf("expected replayed Mutation reqID=%d, got %#v", origReqID, sent2)
		}

		commitTS := protocol.Timestamp(20)
		conn2.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: origReqID,
			Success:   true,
			Value:     protocol.Int64(99),
			TS:        &commitTS,
		})
		conn2.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 20},
		})
		synctest.Wait()

		if mErr := <-mutErrCh; mErr != nil {
			t.Fatalf("replayed MutationWithTS failed: %v", mErr)
		}
		if mr := <-mutResCh; mr.TS != 20 || !mr.Value.Equal(Int64(99)) {
			t.Fatalf("mr=%+v, want Value=99 TS=20", mr)
		}
	})
}

func TestSynctestRefreshAuthInBandPreservesCacheAndInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		tok1, _ := UserToken("jwt-1")
		tok2, _ := UserToken("jwt-2")

		var calls atomic.Int32
		var sawForce []bool
		var mu sync.Mutex

		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithAuthFetcher(func(_ context.Context, forceRefresh bool) (AuthToken, error) {
					n := calls.Add(1)
					mu.Lock()
					sawForce = append(sawForce, forceRefresh)
					mu.Unlock()
					if n == 1 {
						return tok1, nil
					}
					return tok2, nil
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

		sub1, err := c.Subscribe(ctx, "seat:watch", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub1.Close() }()
		if _, err := conn1.WaitSentAtLeast(ctx, 3); err != nil {
			t.Fatal(err)
		}
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 1},
			EndVersion:   protocol.StateVersion{QuerySet: 2, Identity: 1, TS: 5},
			Modifications: []protocol.StateModification{
				{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(7)},
			},
		})
		if _, err := sub1.Next(ctx); err != nil {
			t.Fatal(err)
		}

		// Launch in-flight Mutation before RefreshAuth; it MUST complete normally without ErrAuthChanged!
		mutResCh := make(chan MutationResult, 1)
		mutErrCh := make(chan error, 1)
		go func() {
			mr, mErr := c.MutationWithTS(ctx, "devices:rename", nil)
			mutResCh <- mr
			mutErrCh <- mErr
		}()
		sent, err := conn1.WaitSentAtLeast(ctx, 4)
		if err != nil {
			t.Fatal(err)
		}
		mutReqID := sent[3].(protocol.MutationMessage).RequestID

		if err := c.RefreshAuth(ctx); err != nil {
			t.Fatalf("RefreshAuth failed: %v", err)
		}
		sentAfter, err := conn1.WaitSentAtLeast(ctx, 5)
		if err != nil {
			t.Fatal(err)
		}
		authFrame, ok := sentAfter[4].(protocol.AuthenticateMessage)
		if !ok || authFrame.BaseVersion != 1 {
			t.Fatalf("expected Authenticate{BaseVersion: 1} at frame[4], got %#v", sentAfter[4])
		}

		mu.Lock()
		gotForce := append([]bool(nil), sawForce...)
		mu.Unlock()
		if len(gotForce) != 2 || gotForce[0] || !gotForce[1] {
			t.Fatalf("expected fetcher calls [false, true], got %v", gotForce)
		}
		if len(dialer.Attempts()) != 1 {
			t.Fatalf("RefreshAuth unexpectedly redialed (%d attempts)", len(dialer.Attempts()))
		}

		// Deduped subscribe while elevated identity barrier is pending must wait until Transition{Identity:2},
		// send no extra ModifyQuerySet, and preserve the cached value across RefreshAuth.
		subPending, err := c.Subscribe(ctx, "seat:watch", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = subPending.Close() }()
		synctest.Wait()
		if got := len(conn1.SentMessages()); got != 5 {
			t.Fatalf("expected 5 sent messages (no ModifyQuerySet for subPending), got %d", got)
		}

		tsCommit := protocol.Timestamp(9)
		conn1.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: mutReqID,
			Success:   true,
			Value:     protocol.Int64(11),
			TS:        &tsCommit,
		})
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{QuerySet: 2, Identity: 1, TS: 5},
			EndVersion:   protocol.StateVersion{QuerySet: 2, Identity: 2, TS: 9},
		})
		synctest.Wait()

		resPending, err := subPending.Next(ctx)
		if err != nil || resPending.TS() != 9 || !resPending.Value().Equal(Int64(7)) {
			t.Fatalf("expected preserved cache(7, ts=9) on subPending after barrier, got val=%v ts=%d err=%v", resPending.Value(), resPending.TS(), err)
		}

		subAfter, err := c.Subscribe(ctx, "seat:watch", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = subAfter.Close() }()
		synctest.Wait()
		if got := len(conn1.SentMessages()); got != 5 {
			t.Fatalf("expected 5 sent messages (no ModifyQuerySet for subAfter), got %d", got)
		}
		resAfter, err := subAfter.Next(ctx)
		if err != nil || resAfter.TS() != 9 || !resAfter.Value().Equal(Int64(7)) {
			t.Fatalf("expected cached(7, ts=9) on subAfter, got val=%v ts=%d err=%v", resAfter.Value(), resAfter.TS(), err)
		}

		sub1Ctx, sub1Cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		defer sub1Cancel()
		if dupRes, dupErr := sub1.Next(sub1Ctx); !errors.Is(dupErr, context.DeadlineExceeded) {
			t.Fatalf("expected no duplicate delivery on sub1 for unchanged query across Transition{Identity:2}, got res=%+v err=%v", dupRes, dupErr)
		}
		if len(dialer.Attempts()) != 1 {
			t.Fatalf("RefreshAuth unexpectedly redialed (%d attempts)", len(dialer.Attempts()))
		}

		if mErr := <-mutErrCh; mErr != nil {
			t.Fatalf("in-flight mutation aborted across RefreshAuth: %v", mErr)
		}
		if mr := <-mutResCh; mr.TS != 9 || !mr.Value.Equal(Int64(11)) {
			t.Fatalf("mr=%+v, want Value=11 TS=9", mr)
		}
	})
}

func TestSynctestMutationOnlineAdmissionRejection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		tok, _ := UserToken("jwt-user")
		var failFetch atomic.Bool

		// Hold dial attempt 1 open initially so client sits in PhaseDialing (StateConnecting).
		dialGate := make(chan struct{})
		dialer := testutil.NewMockDialer(func(_ int, _ context.Context, cfg transport.DialConfig) (*testutil.MockConn, string, error) {
			<-dialGate
			return testutil.NewMockConn(cfg), "", nil
		})
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithAuthFetcher(func(_ context.Context, _ bool) (AuthToken, error) {
					if failFetch.Load() {
						return AuthToken{}, errors.New("fetcher down")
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

		// 1. Offline / PhaseDialing -> ErrUnavailable immediately, never queued.
		if _, err := c.MutationOnline(ctx, "devices:rename", Args{"step": MustString("dialing")}); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("during dialing: err=%v, want ErrUnavailable", err)
		}

		// Connect while fetcher fails -> PhaseConnected + AuthStateFailed (AuthRetrying) -> ErrUnavailable.
		failFetch.Store(true)
		close(dialGate)
		conn1, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := c.MutationOnline(ctx, "devices:rename", Args{"step": MustString("auth_failed")}); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("during auth failed: err=%v, want ErrUnavailable", err)
		}

		// Recover auth -> Connected + AuthStateAuthenticated -> succeeds.
		failFetch.Store(false)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if _, err := conn1.WaitSentAtLeast(ctx, 2); err != nil {
			t.Fatal(err)
		}

		mutResCh := make(chan MutationResult, 1)
		mutErrCh := make(chan error, 1)
		go func() {
			mr, mErr := c.MutationOnline(ctx, "devices:rename", Args{"step": MustString("connected")})
			mutResCh <- mr
			mutErrCh <- mErr
		}()
		sent, err := conn1.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		reqID := sent[2].(protocol.MutationMessage).RequestID
		ts := protocol.Timestamp(7)
		okVal, _ := protocol.NewString("ok")
		conn1.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: reqID,
			Success:   true,
			Value:     okVal,
			TS:        &ts,
		})
		conn1.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 7},
		})
		synctest.Wait()
		if mErr := <-mutErrCh; mErr != nil {
			t.Fatalf("authenticated connected MutationOnline failed: %v", mErr)
		}
		if mr := <-mutResCh; mr.TS != 7 || !mr.Value.Equal(MustString("ok")) {
			t.Fatalf("mr=%+v, want Value=ok TS=7", mr)
		}

		// Switch to ClearAuth (AuthStateNone while Connected) -> ErrUnavailable.
		if err := c.ClearAuth(ctx); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := c.MutationOnline(ctx, "devices:rename", Args{"step": MustString("anon")}); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("during AuthStateNone: err=%v, want ErrUnavailable", err)
		}

		// Call SetAuthFetcher while fetcher blocks -> AuthResolving (fenceActive, before authenticated) -> ErrUnavailable!
		fetchGate := make(chan struct{})
		if err := c.SetAuthFetcher(ctx, func(_ context.Context, _ bool) (AuthToken, error) {
			<-fetchGate
			return tok, nil
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := c.MutationOnline(ctx, "devices:rename", Args{"step": MustString("auth_resolving")}); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("during AuthResolving fence: err=%v, want ErrUnavailable", err)
		}

		// Finish resolving -> confirm none of the rejected calls ever touched the wire!
		close(fetchGate)
		synctest.Wait()
		for _, m := range conn1.SentMessages() {
			if mm, ok := m.(protocol.MutationMessage); ok && mm.RequestID != reqID {
				t.Fatalf("rejected MutationOnline leaked onto the wire: %#v", mm)
			}
		}
	})
}

func TestSynctestMutationOnlineUnknownThenReplayLandsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		tok, _ := UserToken("jwt-user")
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithAuth(tok),
				WithBackoff(50*time.Millisecond, time.Second),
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

		errCh := make(chan error, 1)
		go func() {
			_, mErr := c.MutationOnline(ctx, "devices:rename", Args{"name": MustString("first")})
			errCh <- mErr
		}()
		sent1, err := conn1.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		origMut, ok := sent1[2].(protocol.MutationMessage)
		if !ok {
			t.Fatalf("expected MutationMessage at frame[2], got %#v", sent1[2])
		}
		origSessID := conn1.Cfg.SessionID

		// Drop conn1 before server responds -> caller receives ErrUnknown immediately.
		conn1.FailRead(errors.New("ws drop"))
		synctest.Wait()
		if mErr := <-errCh; !errors.Is(mErr, ErrUnknown) {
			t.Fatalf("connection drop after send: err=%v, want ErrUnknown", mErr)
		}

		// Reconnect -> Mutation stays in Session and replays with IDENTICAL SessionID & RequestID.
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if conn2.Cfg.SessionID != origSessID {
			t.Fatalf("SessionID changed across replay: got %q, want %q", conn2.Cfg.SessionID, origSessID)
		}
		sent2, err := conn2.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		replayedMut, ok := sent2[2].(protocol.MutationMessage)
		if !ok || replayedMut.RequestID != origMut.RequestID || replayedMut.UdfPath != origMut.UdfPath {
			t.Fatalf("expected replayed Mutation reqID=%d, got %#v", origMut.RequestID, sent2)
		}

		// Server executes/dedupes replay and replies -> subsequent online mutation gets next RequestID and succeeds.
		tsCommit := protocol.Timestamp(12)
		conn2.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: origMut.RequestID,
			Success:   true,
			Value:     protocol.Bool(true),
			TS:        &tsCommit,
		})
		conn2.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 12},
		})
		synctest.Wait()

		res2Ch := make(chan MutationResult, 1)
		err2Ch := make(chan error, 1)
		go func() {
			mr, mErr := c.MutationOnline(ctx, "devices:rename", Args{"name": MustString("second")})
			res2Ch <- mr
			err2Ch <- mErr
		}()
		sentAfter, err := conn2.WaitSentAtLeast(ctx, 4)
		if err != nil {
			t.Fatal(err)
		}
		nextMut := sentAfter[3].(protocol.MutationMessage)
		if nextMut.RequestID != origMut.RequestID+1 {
			t.Fatalf("second mutation RequestID=%d, want %d", nextMut.RequestID, origMut.RequestID+1)
		}
		tsNext := protocol.Timestamp(13)
		conn2.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: nextMut.RequestID,
			Success:   true,
			Value:     protocol.Int64(2),
			TS:        &tsNext,
		})
		conn2.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 12},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 13},
		})
		synctest.Wait()
		if mErr := <-err2Ch; mErr != nil {
			t.Fatalf("follow-up MutationOnline failed: %v", mErr)
		}
		if mr := <-res2Ch; mr.TS != 13 || !mr.Value.Equal(Int64(2)) {
			t.Fatalf("mr=%+v, want Value=2 TS=13", mr)
		}
	})
}

func TestSynctestMutationOnlineCtxCancelThenReplayLandsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		tok, _ := UserToken("jwt-user")
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithAuth(tok),
				WithBackoff(50*time.Millisecond, time.Second),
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

		reqCtx, cancelReq := context.WithCancel(ctx)
		errCh := make(chan error, 1)
		go func() {
			_, mErr := c.MutationOnline(reqCtx, "devices:rename", Args{"name": MustString("canceled")})
			errCh <- mErr
		}()
		sent1, err := conn1.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		origMut := sent1[2].(protocol.MutationMessage)
		origSessID := conn1.Cfg.SessionID

		// Cancel caller ctx after Mutation hits wire -> returns ErrUnknown.
		cancelReq()
		synctest.Wait()
		if mErr := <-errCh; !errors.Is(mErr, ErrUnknown) {
			t.Fatalf("ctx cancel after send: err=%v, want ErrUnknown", mErr)
		}

		// Subsequent connection drop still replays the in-flight mutation with same SessionID & RequestID.
		conn1.FailRead(errors.New("drop after cancel"))
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if conn2.Cfg.SessionID != origSessID {
			t.Fatalf("SessionID changed after ctx cancel + drop: got %q, want %q", conn2.Cfg.SessionID, origSessID)
		}
		sent2, err := conn2.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		replayedMut, ok := sent2[2].(protocol.MutationMessage)
		if !ok || replayedMut.RequestID != origMut.RequestID {
			t.Fatalf("expected replay of RequestID=%d after ctx cancel + reconnect, got %#v", origMut.RequestID, sent2)
		}

		tsCommit := protocol.Timestamp(20)
		conn2.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: origMut.RequestID,
			Success:   true,
			Value:     protocol.Bool(true),
			TS:        &tsCommit,
		})
		conn2.SendServerMessage(protocol.TransitionMessage{
			StartVersion: protocol.StateVersion{},
			EndVersion:   protocol.StateVersion{QuerySet: 1, Identity: 1, TS: 20},
		})
		synctest.Wait()
	})
}

func TestSynctestMutationOnlineCloseAfterSendReturnsUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		tok, _ := UserToken("jwt-user")
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(dialer, WithAuth(tok))...,
		)
		if err != nil {
			t.Fatal(err)
		}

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

		errCh := make(chan error, 1)
		go func() {
			_, mErr := c.MutationOnline(ctx, "devices:rename", Args{"name": MustString("closing")})
			errCh <- mErr
		}()
		if _, err := conn1.WaitSentAtLeast(ctx, 3); err != nil {
			t.Fatal(err)
		}

		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if mErr := <-errCh; !errors.Is(mErr, ErrUnknown) {
			t.Fatalf("Close after send: err=%v, want ErrUnknown", mErr)
		}
		if _, err := c.MutationOnline(ctx, "devices:rename", nil); !errors.Is(err, ErrClientClosed) {
			t.Fatalf("MutationOnline on closed client: err=%v, want ErrClientClosed", err)
		}
	})
}

func TestSynctestMutationOnlineCompletedResponseBeforeDisconnectReturnsResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		tok, _ := UserToken("jwt-user")
		dialer := testutil.NewMockDialer(nil)
		c, err := NewClient(
			"https://example.convex.cloud",
			synctestClientOpts(
				dialer,
				WithAuth(tok),
				WithBackoff(50*time.Millisecond, time.Second),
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

		resCh := make(chan MutationResult, 1)
		errCh := make(chan error, 1)
		go func() {
			mr, mErr := c.MutationOnline(ctx, "devices:rename", Args{"name": MustString("committed")})
			resCh <- mr
			errCh <- mErr
		}()
		sent, err := conn1.WaitSentAtLeast(ctx, 3)
		if err != nil {
			t.Fatal(err)
		}
		reqID := sent[2].(protocol.MutationMessage).RequestID
		tsCommit := protocol.Timestamp(50)
		conn1.SendServerMessage(protocol.MutationResponseMessage{
			RequestID: reqID,
			Success:   true,
			Value:     protocol.Int64(42),
			TS:        &tsCommit,
		})
		synctest.Wait()

		// Drop conn1 before Transition{TS:50} arrives -> must return the already-committed Value and TS, NOT ErrUnknown.
		conn1.FailRead(errors.New("drop before transition"))
		synctest.Wait()

		if mErr := <-errCh; mErr != nil {
			t.Fatalf("expected committed MutationResult before disconnect, got err=%v", mErr)
		}
		if mr := <-resCh; mr.TS != 50 || !mr.Value.Equal(Int64(42)) {
			t.Fatalf("mr=%+v, want Value=42 TS=50", mr)
		}

		// Reconnect should not replay the already-committed mutation.
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		conn2, err := dialer.WaitDialed(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn2.WaitSentAtLeast(ctx, 2); err != nil {
			t.Fatal(err)
		}
		for _, m := range conn2.SentMessages() {
			if _, isMut := m.(protocol.MutationMessage); isMut {
				t.Fatalf("already-committed Mutation unexpectedly replayed on conn2: %#v", m)
			}
		}
	})
}
