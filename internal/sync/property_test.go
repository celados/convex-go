package sync_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/celados/convex-go/internal/backoff"
	"github.com/celados/convex-go/internal/protocol"
	csync "github.com/celados/convex-go/internal/sync"
)

// TestSessionReducerProperties executes seeded random operation sequences x 300 steps
// (default 2000 seeds, overridable via CONVEX_PROP_SEEDS) over the pure Session reducer, checking
// protocol contiguity, N2 BeforeSend/everAttempted, N3 syncBarrier identity isolation, exact wire
// token identity matching, monotonic maxObservedTS, H1/M3 fence isolation, and Action at-most-once.
func TestSessionReducerProperties(t *testing.T) {
	seeds := uint64(2000)
	if raw := os.Getenv("CONVEX_PROP_SEEDS"); raw != "" {
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || n == 0 {
			t.Fatalf("invalid CONVEX_PROP_SEEDS=%q: %v", raw, err)
		}
		seeds = n
	}
	const stepsPerSeed = 300

	for seed := uint64(1); seed <= seeds; seed++ {
		runPropertyTrace(t, seed, stepsPerSeed)
	}
}

type connWireModel struct {
	connectedSent   bool
	nextIdentityVer uint32
	nextQuerySetVer uint32
	wireToken       protocol.AuthToken
	activeQueries   map[uint32]bool
	seenActionWire  map[uint32]bool
}

func runPropertyTrace(t *testing.T, seed uint64, steps int) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))

	tokA := mustUserTok(t, "jwt-A")
	tokB := mustUserTok(t, "jwt-B")
	adminTok, _ := protocol.AdminToken("admin-k", nil)

	sessionSeq := 0
	s := csync.NewSession(csync.Config{
		SessionID:            "prop-sess-0",
		NewSessionID:         func() string { sessionSeq++; return fmt.Sprintf("prop-sess-%d", sessionSeq) },
		AuthSource:           csync.SourceFetcher,
		InitialToken:         protocol.NoToken(),
		AuthRetryBudget:      2,
		StaticAuthErrorLimit: 3,
		DialTimeout:          15 * time.Second,
		AuthFetchTimeout:     15 * time.Second,
		InactivityTimeout:    30 * time.Second,
		BackoffResetWindow:   time.Second,
		Backoff:              backoff.New(50*time.Millisecond, 5*time.Second, rng.Float64),
	})

	var (
		activeSubs          []uint64
		liveWaiters         = make(map[uint64]bool)
		onlineWaiters       = make(map[uint64]bool)
		removedWaiters      = make(map[uint64]bool)
		waiterOriginEpoch   = make(map[uint64]uint64)
		epochBoundToken     = make(map[uint64]protocol.AuthToken)
		waiterEverAttempted = make(map[uint64]bool)
		abortedBeforeSend   = make(map[uint32]bool)
		sentActionWireIDs   = make(map[uint32]bool)
		reqIDToWaiter       = make(map[uint32]uint64)
		waiterToReqID       = make(map[uint64]uint32)
		pendingServerResps  = make(map[uint32]csync.RequestType)
		latestAuthGen       uint64
		prevSessionMaxTS    uint64
		lastObservedTS      uint64
		serverRemoteVer     protocol.StateVersion
		wireByConn          = make(map[uint64]*connWireModel)
	)

	getConnModel := func(cid uint64) *connWireModel {
		m, ok := wireByConn[cid]
		if !ok {
			m = &connWireModel{
				activeQueries:  make(map[uint32]bool),
				seenActionWire: make(map[uint32]bool),
				wireToken:      protocol.NoToken(),
			}
			wireByConn[cid] = m
		}
		return m
	}

	processEffects := func(eff []csync.Effect) {
		if s.Phase() == csync.PhaseConnected && s.AuthResolution() != csync.AuthResolved && !s.FenceActive() {
			t.Fatalf("seed %d: invariant violated: PhaseConnected with authResolution=%v but fenceActive=false", seed, s.AuthResolution())
		}
		for _, e := range eff {
			switch x := e.(type) {
			case csync.EffStartDial:
				m := getConnModel(x.ConnID)
				m.connectedSent = true
				if x.MaxObservedTS != nil && uint64(*x.MaxObservedTS) > lastObservedTS {
					t.Fatalf("seed %d: dial maxObservedTS %d > tracked %d", seed, *x.MaxObservedTS, lastObservedTS)
				}
			case csync.EffStartAuthFetch:
				latestAuthGen = x.AuthGen
			case csync.EffNotifySubscriber, csync.EffNotifyWatchAll:
				cm := getConnModel(s.ConnID())
				if serverRemoteVer.Identity < cm.nextIdentityVer {
					t.Fatalf("seed %d: query notification leaked before remoteVersion.Identity (%d) reached sent Authenticate (%d) (N3)", seed, serverRemoteVer.Identity, cm.nextIdentityVer)
				}
				if serverRemoteVer.QuerySet == 0 && cm.nextQuerySetVer >= 1 {
					t.Fatalf("seed %d: query notification leaked before replayed QuerySet took effect (H4)", seed)
				}
			case csync.EffNotifyRequest:
				if x.Outcome.Kind == csync.FailUnavailable || x.Outcome.Kind == csync.FailUnknown {
					if !onlineWaiters[x.WaiterID] {
						t.Fatalf("seed %d: non-online waiter %d received online-only failure %v", seed, x.WaiterID, x.Outcome.Kind)
					}
				}
				if x.Outcome.Kind == csync.FailUnavailable && waiterEverAttempted[x.WaiterID] {
					t.Fatalf("seed %d: online waiter %d had EverAttempted=true yet received FailUnavailable", seed, x.WaiterID)
				}
				if x.Outcome.Kind == csync.FailUnknown && !waiterEverAttempted[x.WaiterID] {
					t.Fatalf("seed %d: online waiter %d had EverAttempted=false yet received FailUnknown", seed, x.WaiterID)
				}
				if x.Outcome.Kind == csync.FailAuthChangedBeforeSend || x.Outcome.Kind == csync.FailUnavailable {
					if waiterEverAttempted[x.WaiterID] {
						t.Fatalf("seed %d: waiter %d had EverAttempted=true yet received %v (N2)", seed, x.WaiterID, x.Outcome.Kind)
					}
					removedWaiters[x.WaiterID] = true
					if rid, ok := waiterToReqID[x.WaiterID]; ok {
						abortedBeforeSend[rid] = true
					}
				}
				delete(reqIDToWaiter, waiterToReqID[x.WaiterID])
				delete(waiterToReqID, x.WaiterID)
				delete(liveWaiters, x.WaiterID)
			}
		}
	}

	processEffects(s.Step(csync.EvStart{}))

	pathPool := []protocol.UdfPath{
		mustPath(t, "a:list"),
		mustPath(t, "b:get"),
		mustPath(t, "c:watch"),
	}

	for step := 0; step < steps; step++ {
		if s.Phase() == csync.PhaseConnected {
			flushes := rng.IntN(4)
			for f := 0; f < flushes; f++ {
				if _, ok := s.NextReady(); !ok {
					break
				}
				entry := s.PopReady()
				cm := getConnModel(s.ConnID())
				if !cm.connectedSent {
					t.Fatalf("seed %d step %d: wire frame sent before Connect on conn %d", seed, step, s.ConnID())
				}
				switch msg := entry.Message.(type) {
				case protocol.AuthenticateMessage:
					if msg.BaseVersion != cm.nextIdentityVer {
						t.Fatalf("seed %d step %d: Authenticate baseVersion=%d != expected %d", seed, step, msg.BaseVersion, cm.nextIdentityVer)
					}
					cm.nextIdentityVer++
					cm.wireToken = msg.Token.Clone()
				case protocol.ModifyQuerySetMessage:
					if msg.BaseVersion != cm.nextQuerySetVer || msg.NewVersion != msg.BaseVersion+1 {
						t.Fatalf("seed %d step %d: MQS base=%d new=%d != expected %d->%d", seed, step, msg.BaseVersion, msg.NewVersion, cm.nextQuerySetVer, cm.nextQuerySetVer+1)
					}
					cm.nextQuerySetVer = msg.NewVersion
					for _, mod := range msg.Modifications {
						if mod.Type == protocol.QueryModAdd {
							cm.activeQueries[mod.QueryID] = true
						} else {
							delete(cm.activeQueries, mod.QueryID)
						}
					}
				case protocol.MutationMessage:
					if removedWaiters[entry.WaiterID] || abortedBeforeSend[msg.RequestID] {
						t.Fatalf("seed %d step %d: aborted/removed Mutation (waiter %d req %d) hit wire!", seed, step, entry.WaiterID, msg.RequestID)
					}
					if s.AuthResolution() == csync.AuthRetrying && entry.AuthEpoch == s.AuthEpoch() && !waiterEverAttempted[entry.WaiterID] {
						t.Fatalf("seed %d step %d: Mutation %d slipped through AuthRetrying fence anonymously (N4)!", seed, step, msg.RequestID)
					}
					wantTok, bound := epochBoundToken[waiterOriginEpoch[entry.WaiterID]]
					if !bound {
						t.Fatalf("seed %d step %d: Mutation %d sent under unresolved epoch %d!", seed, step, msg.RequestID, waiterOriginEpoch[entry.WaiterID])
					}
					if !cm.wireToken.Equal(wantTok) {
						t.Fatalf("seed %d step %d: Mutation %d origin token %s (epoch %d) != wire token %s!", seed, step, msg.RequestID, wantTok, waiterOriginEpoch[entry.WaiterID], cm.wireToken)
					}
					waiterEverAttempted[entry.WaiterID] = true
					waiterToReqID[entry.WaiterID] = msg.RequestID
					reqIDToWaiter[msg.RequestID] = entry.WaiterID
					pendingServerResps[msg.RequestID] = csync.RequestMutation
				case protocol.ActionMessage:
					if removedWaiters[entry.WaiterID] || abortedBeforeSend[msg.RequestID] {
						t.Fatalf("seed %d step %d: aborted/removed Action (waiter %d req %d) hit wire!", seed, step, entry.WaiterID, msg.RequestID)
					}
					if s.AuthResolution() == csync.AuthRetrying && entry.AuthEpoch == s.AuthEpoch() {
						t.Fatalf("seed %d step %d: Action %d slipped through AuthRetrying fence anonymously (N4)!", seed, step, msg.RequestID)
					}
					wantTok, bound := epochBoundToken[waiterOriginEpoch[entry.WaiterID]]
					if !bound {
						t.Fatalf("seed %d step %d: Action %d sent under unresolved epoch %d!", seed, step, msg.RequestID, waiterOriginEpoch[entry.WaiterID])
					}
					if !cm.wireToken.Equal(wantTok) {
						t.Fatalf("seed %d step %d: Action %d origin token %s (epoch %d) != wire token %s!", seed, step, msg.RequestID, wantTok, waiterOriginEpoch[entry.WaiterID], cm.wireToken)
					}
					if sentActionWireIDs[msg.RequestID] {
						t.Fatalf("seed %d step %d: Action %d re-executed on wire!", seed, step, msg.RequestID)
					}
					sentActionWireIDs[msg.RequestID] = true
					waiterEverAttempted[entry.WaiterID] = true
					waiterToReqID[entry.WaiterID] = msg.RequestID
					reqIDToWaiter[msg.RequestID] = entry.WaiterID
					pendingServerResps[msg.RequestID] = csync.RequestAction
				}
			}
		}

		op := rng.IntN(15)
		switch op {
		case 0, 1: // Subscribe
			p := pathPool[rng.IntN(len(pathPool))]
			eff := s.Step(csync.EvSubscribe{UdfPath: p, Args: protocol.Object(nil)})
			processEffects(eff)
			for _, e := range eff {
				if sub, ok := e.(csync.EffSubscribeCreated); ok {
					activeSubs = append(activeSubs, sub.SubscriberID)
				}
			}
		case 2: // Unsubscribe
			if len(activeSubs) > 0 {
				idx := rng.IntN(len(activeSubs))
				subID := activeSubs[idx]
				activeSubs = append(activeSubs[:idx], activeSubs[idx+1:]...)
				processEffects(s.Step(csync.EvUnsubscribe{SubID: subID}))
			}
		case 3, 4: // Mutation or Action
			rt := csync.RequestMutation
			if op == 4 {
				rt = csync.RequestAction
			}
			curEpoch := s.AuthEpoch()
			eff := s.Step(csync.EvRequest{Type: rt, UdfPath: mustPath(t, "fn:run"), Args: protocol.Object(nil)})
			for _, e := range eff {
				if cr, ok := e.(csync.EffRequestCreated); ok {
					waiterOriginEpoch[cr.WaiterID] = curEpoch
					liveWaiters[cr.WaiterID] = true
				}
			}
			processEffects(eff)
		case 5: // Cancel waiter
			if len(liveWaiters) > 0 {
				for wid := range liveWaiters {
					delete(liveWaiters, wid)
					if !waiterEverAttempted[wid] {
						removedWaiters[wid] = true
					}
					processEffects(s.Step(csync.EvCancelWaiter{WaiterID: wid}))
					break
				}
			}
		case 6: // Dial outcomes or BackoffFired
			switch s.Phase() {
			case csync.PhaseDialing:
				switch rng.IntN(4) {
				case 0:
					processEffects(s.Step(csync.EvDialFailed{ConnID: s.ConnID(), Reason: "conn_refused"}))
				case 1:
					processEffects(s.Step(csync.EvDialTimeout{ConnID: s.ConnID()}))
				default:
					clear(pendingServerResps)
					serverRemoteVer = protocol.StateVersion{}
					processEffects(s.Step(csync.EvDialConnected{ConnID: s.ConnID()}))
				}
			case csync.PhaseBackoff:
				processEffects(s.Step(csync.EvBackoffFired{}))
			case csync.PhaseDraining:
				processEffects(s.Step(csync.EvReadExited{ConnID: s.ConnID(), Reason: "eof"}))
				processEffects(s.Step(csync.EvWriteExited{ConnID: s.ConnID(), Reason: "eof"}))
			}
		case 7: // Auth fetch outcome or timeout/retry
			if s.Phase() == csync.PhaseHandshaking || (s.Phase() == csync.PhaseConnected && s.AuthResolution() == csync.AuthResolving) {
				if rng.IntN(3) == 0 {
					processEffects(s.Step(csync.EvAuthFetched{ConnID: s.ConnID(), AuthGen: latestAuthGen, Success: false, ErrType: "err"}))
				} else {
					epochBoundToken[s.AuthEpoch()] = tokA.Clone()
					processEffects(s.Step(csync.EvAuthFetched{ConnID: s.ConnID(), AuthGen: latestAuthGen, Success: true, Token: tokA}))
				}
			} else if s.Phase() == csync.PhaseConnected && s.AuthResolution() == csync.AuthRetrying {
				processEffects(s.Step(csync.EvAuthRetryFired{ConnID: s.ConnID(), AuthGen: latestAuthGen}))
				if rng.IntN(2) == 0 {
					epochBoundToken[s.AuthEpoch()] = tokA.Clone()
					processEffects(s.Step(csync.EvAuthFetched{ConnID: s.ConnID(), AuthGen: latestAuthGen, Success: true, Token: tokA}))
				} else {
					processEffects(s.Step(csync.EvAuthFetched{ConnID: s.ConnID(), AuthGen: latestAuthGen, Success: false, ErrType: "err"}))
				}
			}
		case 8: // SetAuthStatic or SetAuthFetcher
			switch rng.IntN(4) {
			case 0:
				processEffects(s.Step(csync.EvSetAuthStatic{Token: protocol.NoToken()}))
				epochBoundToken[s.AuthEpoch()] = protocol.NoToken()
			case 1:
				processEffects(s.Step(csync.EvSetAuthStatic{Token: adminTok}))
				epochBoundToken[s.AuthEpoch()] = adminTok.Clone()
			case 2:
				processEffects(s.Step(csync.EvSetAuthStatic{Token: tokB}))
				epochBoundToken[s.AuthEpoch()] = tokB.Clone()
			case 3:
				processEffects(s.Step(csync.EvSetAuthFetcher{}))
			}
		case 9, 10: // Server Transition (including identity-only transitions)
			if s.Phase() == csync.PhaseConnected {
				cm := getConnModel(s.ConnID())
				endVer := serverRemoteVer
				if rng.IntN(4) == 0 && cm.nextIdentityVer > endVer.Identity {
					endVer.Identity = cm.nextIdentityVer
				} else {
					endVer.QuerySet = cm.nextQuerySetVer
					endVer.Identity = cm.nextIdentityVer
				}
				endVer.TS = protocol.Timestamp(lastObservedTS + 1)
				var mods []protocol.StateModification
				for qid := range cm.activeQueries {
					val := protocol.Int64(int64(step))
					mods = append(mods, protocol.StateModification{
						Kind:    protocol.StateModQueryUpdated,
						QueryID: qid,
						Value:   val,
					})
				}
				tr := protocol.TransitionMessage{
					StartVersion:  serverRemoteVer,
					EndVersion:    endVer,
					Modifications: mods,
				}
				serverRemoteVer = endVer
				lastObservedTS = uint64(endVer.TS)
				processEffects(s.Step(csync.EvServerMessage{ConnID: s.ConnID(), Message: tr}))
			}
		case 11: // Server MutationResponse / ActionResponse
			if s.Phase() == csync.PhaseConnected {
				for rid, rt := range pendingServerResps {
					delete(pendingServerResps, rid)
					if rt == csync.RequestMutation {
						commitTS := protocol.Timestamp(lastObservedTS + 1)
						if uint64(commitTS) > lastObservedTS {
							lastObservedTS = uint64(commitTS)
						}
						processEffects(s.Step(csync.EvServerMessage{
							ConnID: s.ConnID(),
							Message: protocol.MutationResponseMessage{
								RequestID: rid,
								Success:   true,
								Value:     protocol.Bool(true),
								TS:        &commitTS,
							},
						}))
					} else {
						processEffects(s.Step(csync.EvServerMessage{
							ConnID: s.ConnID(),
							Message: protocol.ActionResponseMessage{
								RequestID: rid,
								Success:   true,
								Value:     protocol.Bool(true),
							},
						}))
					}
					break
				}
			}
		case 12: // Disconnect / AuthError / InactivityTimeout
			if s.Phase() == csync.PhaseConnected || s.Phase() == csync.PhaseHandshaking {
				if rng.IntN(2) == 0 {
					processEffects(s.Step(csync.EvInactivityTimeout{ConnID: s.ConnID()}))
				} else {
					processEffects(s.Step(csync.EvServerMessage{ConnID: s.ConnID(), Message: protocol.AuthErrorMessage{Error: "expired"}}))
				}
			}
		case 13: // BackoffResetFired
			processEffects(s.Step(csync.EvBackoffResetFired{ConnID: s.ConnID()}))
		case 14: // OnlineOnly Mutation
			canAdmit := s.CanAdmitOnlineRequest()
			curEpoch := s.AuthEpoch()
			eff := s.Step(csync.EvRequest{Type: csync.RequestMutation, UdfPath: mustPath(t, "fn:online"), Args: protocol.Object(nil), OnlineOnly: true})
			if !canAdmit {
				if len(eff) != 1 || eff[0] != (csync.EffRequestRejected{Kind: csync.FailUnavailable}) {
					t.Fatalf("seed %d step %d: !CanAdmitOnlineRequest yet EffRequestRejected not returned: %#v", seed, step, eff)
				}
			} else {
				created := false
				for _, e := range eff {
					if cr, ok := e.(csync.EffRequestCreated); ok {
						created = true
						onlineWaiters[cr.WaiterID] = true
						waiterOriginEpoch[cr.WaiterID] = curEpoch
						liveWaiters[cr.WaiterID] = true
					}
				}
				if !created {
					t.Fatalf("seed %d step %d: CanAdmitOnlineRequest yet no EffRequestCreated: %#v", seed, step, eff)
				}
			}
			processEffects(eff)
		}

		// Monotonic MaxObservedTimestamp invariant
		if m := s.MaxObservedTimestamp(); m != nil {
			if uint64(*m) < prevSessionMaxTS {
				t.Fatalf("seed %d step %d: MaxObservedTimestamp regressed %d < %d", seed, step, *m, prevSessionMaxTS)
			}
			prevSessionMaxTS = uint64(*m)
		}
	}

	processEffects(s.Step(csync.EvClose{}))
}
