package convex

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/celados/convex-go/internal/protocol"
	csync "github.com/celados/convex-go/internal/sync"
	"github.com/celados/convex-go/internal/testutil"
)

func fieldVal(v Value, key string) Value {
	m, ok := v.ObjectVal()
	if !ok {
		return Value{}
	}
	return m[key]
}

func authKindTag(tok protocol.AuthToken) string {
	switch tok.Kind() {
	case protocol.AuthKindUser:
		return "user:" + tok.Credential()
	case protocol.AuthKindAdmin:
		if id := tok.ActingAs(); id != nil {
			return "admin:" + id.TokenIdentifier()
		}
		return "admin"
	default:
		return "none"
	}
}

func TestRealWebSocketEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fs := testutil.NewFakeConvexServer(t)
	fs.SetDeprecationHeaders("warning", "upgrade sdk")
	fs.SetQueryHandler(func(_ context.Context, tok protocol.AuthToken, _ protocol.UdfPath, _ protocol.Value, rev int64) (protocol.Value, error) {
		tag, err := protocol.NewString(authKindTag(tok))
		if err != nil {
			return protocol.Value{}, err
		}
		return protocol.Object(map[string]protocol.Value{
			"rev":  protocol.Int64(rev),
			"auth": tag,
		}), nil
	})
	fs.SetMutationHandler(func(_ context.Context, tok protocol.AuthToken, path protocol.UdfPath, args protocol.Value) (protocol.Value, error) {
		tag, _ := protocol.NewString(authKindTag(tok))
		pname, _ := protocol.NewString(path.Canonical())
		return protocol.Object(map[string]protocol.Value{
			"auth": tag,
			"path": pname,
			"args": args,
		}), nil
	})
	fs.SetActionHandler(func(_ context.Context, tok protocol.AuthToken, _ protocol.UdfPath, _ protocol.Value) (protocol.Value, error) {
		tag, _ := protocol.NewString(authKindTag(tok))
		return tag, nil
	})

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	c, err := NewClient(fs.URL(), WithLogger(logger), WithClientID("go-e2e-1.0"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	cw, err := c.WatchConnectionState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cw.Close() }()

	// Wait until StateConnected.
	for {
		ev, nextErr := cw.Next(ctx)
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		if ev.State == StateConnected {
			break
		}
	}

	// Query + Mutation + Action under anonymous identity.
	qVal, err := c.Query(ctx, "tasks:list", nil)
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if auth, ok := fieldVal(qVal, "auth").StringVal(); !ok || auth != "none" {
		t.Fatalf("unexpected Query result: %v", qVal)
	}

	mVal, err := c.Mutation(ctx, "tasks:create", Args{"title": "hello"})
	if err != nil {
		t.Fatalf("Mutation failed: %v", err)
	}
	if title, ok := fieldVal(fieldVal(mVal, "args"), "title").StringVal(); !ok || title != "hello" {
		t.Fatalf("unexpected Mutation result: %v", mVal)
	}

	aVal, err := c.Action(ctx, "actions:send", nil)
	if err != nil {
		t.Fatalf("Action failed: %v", err)
	}
	if aStr, ok := aVal.StringVal(); !ok || aStr != "none" {
		t.Fatalf("unexpected Action result: %v", aVal)
	}

	// Subscribe + WatchAll reactivity.
	sub, err := c.Subscribe(ctx, "tasks:list", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	wa, err := c.WatchAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = wa.Close() }()

	r0, err := sub.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rev, ok := fieldVal(r0.Value(), "rev").Int64Val(); !ok || rev != 0 {
		t.Fatalf("initial sub rev=%v, want 0", r0)
	}

	if err := fs.BumpRevision(ctx); err != nil {
		t.Fatal(err)
	}
	r1, err := sub.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rev, ok := fieldVal(r1.Value(), "rev").Int64Val(); !ok || rev != 1 {
		t.Fatalf("bumped sub rev=%v, want 1", r1)
	}

	qr, err := wa.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if gotR, ok := qr.Get(sub.ID()); !ok || !gotR.Equal(r1) {
		t.Fatalf("WatchAll snapshot mismatch: %+v vs %v", qr.IDs(), gotR)
	}

	// SetAuth (user JWT).
	if err := c.SetAuth(ctx, "user-jwt-e2e"); err != nil {
		t.Fatal(err)
	}
	for {
		res, nextErr := sub.Next(ctx)
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		if auth, ok := fieldVal(res.Value(), "auth").StringVal(); ok && auth == "user:user-jwt-e2e" {
			break
		}
	}

	// SetAdminAuth with acting_as impersonation.
	aliceName := "Alice"
	id, err := NewUserIdentity(UserIdentityInput{
		Issuer:  "https://auth.example.com",
		Subject: "alice",
		Name:    &aliceName,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.SetAdminAuth(ctx, "deploy-key-secret", id); err != nil {
		t.Fatal(err)
	}
	for {
		res, nextErr := sub.Next(ctx)
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		if auth, ok := fieldVal(res.Value(), "auth").StringVal(); ok && auth == "admin:https://auth.example.com|alice" {
			break
		}
	}

	// ClearAuth back to anonymous.
	if err := c.ClearAuth(ctx); err != nil {
		t.Fatal(err)
	}
	for {
		res, nextErr := sub.Next(ctx)
		if nextErr != nil {
			t.Fatal(nextErr)
		}
		if auth, ok := fieldVal(res.Value(), "auth").StringVal(); ok && auth == "none" {
			break
		}
	}

	// Verify deprecation warning logged, secrets never leaked.
	logs := logBuf.String()
	if !strings.Contains(logs, "upgrade sdk") {
		t.Fatalf("expected deprecation warning in logs:\n%s", logs)
	}
	if strings.Contains(logs, "user-jwt-e2e") || strings.Contains(logs, "deploy-key-secret") {
		t.Fatalf("credential leaked into logs:\n%s", logs)
	}

	_ = c.Close()
	fs.AssertHealthy(t)
}

func TestLargeTransitionOver1MiB(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fs := testutil.NewFakeConvexServer(t)
	c, err := NewClient(fs.URL())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	sub, err := c.Subscribe(ctx, "docs:big", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()

	if _, err := sub.Next(ctx); err != nil {
		t.Fatal(err)
	}

	const bigLen = 1600 * 1024
	if err := fs.SendLargeTransitionAll(ctx, bigLen); err != nil {
		t.Fatal(err)
	}

	res, err := sub.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s, ok := res.Value().StringVal()
	if !ok || len(s) != bigLen {
		t.Fatalf("large transition len=%d (ok=%v), want %d", len(s), ok, bigLen)
	}
	_ = c.Close()
	fs.AssertHealthy(t)
}

func TestChaosConcurrentHammer(t *testing.T) {
	seed := int64(20261203)
	if env := os.Getenv("CONVEX_CHAOS_SEED"); env != "" {
		parsed, err := strconv.ParseInt(env, 10, 64)
		if err != nil {
			t.Fatalf("invalid CONVEX_CHAOS_SEED %q: %v", env, err)
		}
		seed = parsed
	}
	t.Logf("chaos seed=%d duration=%v", seed, chaosDuration)

	baselineGoroutines := runtime.NumGoroutine()

	fs := testutil.NewFakeConvexServer(t)
	defer func() {
		if t.Failed() {
			t.Logf("chaos failure seed=%d recent wire trace:\n%s", seed, fs.TraceString())
		}
	}()

	var mutCommitSeq atomic.Int64
	fs.SetQueryHandler(func(_ context.Context, _ protocol.AuthToken, _ protocol.UdfPath, _ protocol.Value, rev int64) (protocol.Value, error) {
		return protocol.Object(map[string]protocol.Value{
			"rev":     protocol.Int64(rev),
			"commits": protocol.Int64(mutCommitSeq.Load()),
		}), nil
	})
	fs.SetMutationHandler(func(_ context.Context, _ protocol.AuthToken, _ protocol.UdfPath, _ protocol.Value) (protocol.Value, error) {
		n := mutCommitSeq.Add(1)
		return protocol.Int64(n), nil
	})
	fs.SetActionHandler(func(_ context.Context, _ protocol.AuthToken, _ protocol.UdfPath, _ protocol.Value) (protocol.Value, error) {
		return protocol.Bool(true), nil
	})

	c, err := NewClient(
		fs.URL(),
		WithBackoff(10*time.Millisecond, 60*time.Millisecond),
		WithBackoffResetWindow(150*time.Millisecond),
		WithDialTimeout(2*time.Second),
		WithAuthFetchTimeout(500*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	chaosCtx, stopChaos := context.WithTimeout(context.Background(), chaosDuration)
	defer stopChaos()

	var chaosWG sync.WaitGroup
	// Fault injector goroutine: injects TCP drops, WS closes, AuthError, Ping, Revision bumps, and out-of-order frames.
	chaosWG.Add(1)
	go func() {
		defer chaosWG.Done()
		injRng := rand.New(rand.NewPCG(uint64(seed), 1))
		for {
			stepDelay := time.Duration(50+injRng.IntN(100)) * time.Millisecond
			select {
			case <-chaosCtx.Done():
				return
			case <-time.After(stepDelay):
			}
			switch injRng.IntN(6) {
			case 0:
				fs.ForceTCPDropAll()
			case 1:
				fs.CloseWSAll(websocket.StatusGoingAway, "chaos_restart")
			case 2:
				fs.SendAuthErrorAll(chaosCtx, "chaos_auth_error")
			case 3:
				fs.PushPingAll(chaosCtx)
			case 4:
				_ = fs.BumpRevision(chaosCtx)
			case 5:
				fs.SetTransitionBeforeMutationResponse(injRng.IntN(2) == 0)
				_ = fs.SendIdentityOnlyTransitionAll(chaosCtx)
			}
		}
	}()

	// 64 concurrent client workers.
	const numWorkers = 64
	var queryOK, mutOK, actOK, subOK atomic.Int64
	var workersWG sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		workersWG.Add(1)
		go func(workerID int) {
			defer workersWG.Done()
			wrng := rand.New(rand.NewPCG(uint64(seed), uint64(workerID+10)))
			var actSeq int64
			for chaosCtx.Err() == nil {
				opCtx, opCancel := context.WithTimeout(chaosCtx, 300*time.Millisecond)
				switch wrng.IntN(7) {
				case 0:
					if _, qErr := c.Query(opCtx, "tasks:list", nil); qErr == nil {
						queryOK.Add(1)
					}
				case 1:
					if _, mErr := c.Mutation(opCtx, "tasks:inc", nil); mErr == nil {
						mutOK.Add(1)
					}
				case 2:
					actSeq++
					if _, aErr := c.Action(opCtx, "actions:once", Args{"opId": fmt.Sprintf("w%d-%d", workerID, actSeq)}); aErr == nil {
						actOK.Add(1)
					}
				case 3:
					sub, sErr := c.Subscribe(opCtx, fmt.Sprintf("tasks:q%d", workerID%8), nil)
					if sErr == nil {
						if _, nErr := sub.Next(opCtx); nErr == nil {
							subOK.Add(1)
						}
						_ = sub.Close()
					}
				case 4:
					wa, wErr := c.WatchAll(opCtx)
					if wErr == nil {
						_, _ = wa.Next(opCtx)
						_ = wa.Close()
					}
				case 5:
					if wrng.IntN(2) == 0 {
						_ = c.SetAuth(opCtx, fmt.Sprintf("tok-%d", wrng.IntN(4)))
					} else {
						_ = c.ClearAuth(opCtx)
					}
				case 6:
					tok, _ := UserToken(fmt.Sprintf("dyn-%d", wrng.IntN(3)))
					shouldFail := wrng.IntN(4) == 0
					_ = c.SetAuthFetcher(opCtx, func(_ context.Context, _ bool) (AuthToken, error) {
						if shouldFail {
							return AuthToken{}, errors.New("transient fetcher err")
						}
						return tok, nil
					})
				}
				opCancel()
			}
		}(w)
	}

	<-chaosCtx.Done()
	chaosWG.Wait()
	workersWG.Wait()

	// Stop fault variations and ensure clean recovery & convergence.
	fs.SetTransitionBeforeMutationResponse(false)
	fs.SetAuthError(false, "")

	convCtx, cancelConv := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelConv()

	if err := c.ClearAuth(convCtx); err != nil {
		t.Fatalf("ClearAuth during convergence failed: %v", err)
	}
	if err := fs.BumpRevision(convCtx); err != nil {
		t.Fatalf("BumpRevision during convergence failed: %v", err)
	}

	var converged bool
	for convCtx.Err() == nil {
		attemptCtx, attemptCancel := context.WithTimeout(convCtx, time.Second)
		_, mErr := c.Mutation(attemptCtx, "tasks:converge", nil)
		qVal, qErr := c.Query(attemptCtx, "tasks:list", nil)
		attemptCancel()
		if mErr == nil && qErr == nil && fieldVal(qVal, "commits").Kind() == KindInt64 {
			converged = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !converged {
		t.Fatalf("client did not converge cleanly after chaos stopped (seed=%d)", seed)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if queryOK.Load() == 0 || mutOK.Load() == 0 || actOK.Load() == 0 || subOK.Load() == 0 {
		t.Fatalf("liveness failure during chaos: queryOK=%d mutOK=%d actOK=%d subOK=%d", queryOK.Load(), mutOK.Load(), actOK.Load(), subOK.Load())
	}
	if fs.MutationExecCount() < mutOK.Load() {
		t.Fatalf("server mutation executions %d < client-confirmed mutations %d", fs.MutationExecCount(), mutOK.Load())
	}
	fs.AssertHealthy(t)
	fs.Close()

	// Verify zero leaked internal goroutines once server and client both close.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baselineGoroutines+2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baselineGoroutines+2 {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		t.Fatalf("goroutine leak detected: baseline=%d current=%d\n%s", baselineGoroutines, got, string(buf[:n]))
	}
}

func TestSlowConsumerBackpressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	fs := testutil.NewFakeConvexServer(t)
	c, err := NewClient(fs.URL())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	// 2 stalled subscribers (unique queries so each updates independently) + 8 fast subscribers.
	stalled := make([]*Subscription, 2)
	for i := range stalled {
		sub, sErr := c.Subscribe(ctx, fmt.Sprintf("slow:q%d", i), nil)
		if sErr != nil {
			t.Fatal(sErr)
		}
		defer func() { _ = sub.Close() }()
		stalled[i] = sub
		if _, err := sub.Next(ctx); err != nil {
			t.Fatal(err)
		}
	}

	fast := make([]*Subscription, 8)
	for i := range fast {
		sub, sErr := c.Subscribe(ctx, fmt.Sprintf("fast:q%d", i), nil)
		if sErr != nil {
			t.Fatal(sErr)
		}
		defer func() { _ = sub.Close() }()
		fast[i] = sub
		if _, err := sub.Next(ctx); err != nil {
			t.Fatal(err)
		}
	}

	const totalBumps = 2000
	var fastDone atomic.Int64
	var fastWG sync.WaitGroup
	for _, sub := range fast {
		fastWG.Add(1)
		go func(s *Subscription) {
			defer fastWG.Done()
			for {
				res, nErr := s.Next(ctx)
				if nErr != nil {
					return
				}
				if v, ok := res.Value().Int64Val(); ok && v >= totalBumps {
					fastDone.Add(1)
					return
				}
			}
		}(sub)
	}

	var mutWG sync.WaitGroup
	mutErrs := make(chan error, 8)
	mutWG.Add(1)
	go func() {
		defer mutWG.Done()
		for i := 0; i < 8; i++ {
			if _, mErr := c.Mutation(ctx, "tasks:concurrent", nil); mErr != nil {
				mutErrs <- mErr
				return
			}
		}
	}()

	for i := 0; i < totalBumps; i++ {
		if err := fs.BumpRevision(ctx); err != nil {
			t.Fatalf("BumpRevision %d failed: %v", i, err)
		}
	}

	mutWG.Wait()
	close(mutErrs)
	for mErr := range mutErrs {
		t.Fatalf("concurrent mutation blocked or failed under backpressure: %v", mErr)
	}

	fastWG.Wait()
	if got := fastDone.Load(); got != int64(len(fast)) {
		t.Fatalf("only %d/%d fast consumers reached rev %d", got, len(fast), totalBumps)
	}

	// Verify stalled consumers coalesce directly to totalBumps without draining 2000 stale frames.
	for i, sub := range stalled {
		res, nErr := sub.Next(ctx)
		if nErr != nil {
			t.Fatalf("stalled[%d] Next failed: %v", i, nErr)
		}
		if v, ok := res.Value().Int64Val(); !ok || v != totalBumps {
			t.Fatalf("stalled[%d] coalesced to %v, want %d", i, res, totalBumps)
		}
	}

	_ = c.Close()
	fs.AssertHealthy(t)
}

func TestConcurrentCloseIdempotency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	fs := testutil.NewFakeConvexServer(t)
	c, err := NewClient(fs.URL())
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if id%4 == 0 {
				_ = c.Close()
				return
			}
			sub, sErr := c.Subscribe(ctx, fmt.Sprintf("items:s%d", id), nil)
			if sErr == nil {
				_ = sub.Close()
			}
			_, _ = c.Mutation(ctx, "items:put", nil)
			_ = c.Close()
		}(i)
	}
	wg.Wait()
	if err := c.Close(); err != nil {
		t.Fatalf("subsequent Close returned non-nil: %v", err)
	}
	fs.AssertHealthy(t)
}

func BenchmarkEncodeValue(b *testing.B) {
	v := protocol.Object(map[string]protocol.Value{
		"id":    protocol.Int64(123456),
		"name":  MustString("benchmark-item").raw,
		"score": protocol.Float64(99.5),
		"flags": protocol.Array(protocol.Bool(true), protocol.Bool(false)),
	})
	b.ReportAllocs()
	for b.Loop() {
		if _, err := protocol.EncodeValueJSON(v); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeValue(b *testing.B) {
	raw := []byte(`{"flags":[true,false],"id":{"$integer":"QOIAAAAAAAA="},"name":"benchmark-item","score":99.5}`)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := protocol.DecodeValueJSON(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSessionTransition(b *testing.B) {
	s := csync.NewSession(csync.Config{SessionID: "bench-session"})
	s.Step(csync.EvStart{})
	s.Step(csync.EvDialConnected{ConnID: 1})
	p, err := protocol.ParseUdfPath("items:list")
	if err != nil {
		b.Fatal(err)
	}
	s.Step(csync.EvSubscribe{UdfPath: p, Args: protocol.Object(nil)})
	for {
		if _, ok := s.NextReady(); !ok {
			break
		}
		s.PopReady()
	}

	b.ReportAllocs()
	var ts uint64
	for b.Loop() {
		prev := ts
		ts++
		s.Step(csync.EvServerMessage{
			ConnID: 1,
			Message: protocol.TransitionMessage{
				StartVersion: protocol.StateVersion{QuerySet: 1, TS: protocol.Timestamp(prev)},
				EndVersion:   protocol.StateVersion{QuerySet: 1, TS: protocol.Timestamp(ts)},
				Modifications: []protocol.StateModification{
					{Kind: protocol.StateModQueryUpdated, QueryID: 0, Value: protocol.Int64(int64(ts))},
				},
			},
		})
	}
}

func BenchmarkConcurrentMutations(b *testing.B) {
	fs := testutil.NewFakeConvexServer(b)
	c, err := NewClient(fs.URL())
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.Mutation(ctx, "bench:inc", nil); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
