package sync

import (
	"fmt"
	"math"
	"slices"

	"github.com/celados/convex-go/internal/protocol"
)

// MaxRequestIDBeforeRotation leaves headroom before uint32 overflow so in-flight
// requests can drain cleanly before rotating sessionId.
const MaxRequestIDBeforeRotation = math.MaxUint32 - 1024

// FunctionOutcome is the pure internal representation of a query/mutation/action result.
type FunctionOutcome struct {
	IsOK      bool
	Value     protocol.Value
	ErrMsg    string
	ErrorData protocol.Optional[protocol.Value]
}

// Equal compares two FunctionOutcomes deeply.
func (o FunctionOutcome) Equal(other FunctionOutcome) bool {
	if o.IsOK != other.IsOK {
		return false
	}
	if o.IsOK {
		return o.Value.Equal(other.Value)
	}
	if o.ErrMsg != other.ErrMsg || o.ErrorData.Present != other.ErrorData.Present {
		return false
	}
	if o.ErrorData.Present {
		return o.ErrorData.Value.Equal(other.ErrorData.Value)
	}
	return true
}

// RequestFailureKind distinguishes internal vs application vs auth-abort failures.
type RequestFailureKind uint8

const (
	FailNone RequestFailureKind = iota
	FailFunction
	FailActionInFlight
	FailAuthChanged
	FailAuthChangedBeforeSend
	FailAuthFailed
	FailClientClosed
	FailUnavailable
	FailUnknown
)

// RequestOutcome carries the completed outcome of a Mutation or Action.
type RequestOutcome struct {
	Kind   RequestFailureKind
	Result FunctionOutcome
	TS     protocol.Timestamp
}

// RequestType distinguishes Mutation vs Action.
type RequestType uint8

const (
	RequestMutation RequestType = iota
	RequestAction
)

// RequestStatus tracks request execution state.
type RequestStatus uint8

const (
	StatusRequested RequestStatus = iota
	StatusCompleted
)

// Request tracks a single Mutation or Action across retries and reconnects.
type Request struct {
	WaiterID          uint64
	RequestID         uint32
	RequestIDAssigned bool
	Type              RequestType
	Status            RequestStatus
	TS                *protocol.Timestamp
	Outcome           *FunctionOutcome
	UdfPath           protocol.UdfPath
	Args              protocol.Value
	AuthEpoch         uint64
	OnlineOnly        bool
	// EverAttempted is sticky across reconnects (N2): once handed to writePump over
	// unbuffered writeCh, it becomes true and is NEVER reset.
	EverAttempted bool
}

func (r *Request) buildWireMessage() protocol.ClientMessage {
	if r.Type == RequestMutation {
		return protocol.MutationMessage{
			RequestID: r.RequestID,
			UdfPath:   r.UdfPath,
			Args:      r.Args,
		}
	}
	return protocol.ActionMessage{
		RequestID: r.RequestID,
		UdfPath:   r.UdfPath,
		Args:      r.Args,
	}
}

type localQuery struct {
	createdSeq     uint64
	wireQueryID    uint32
	udfPath        protocol.UdfPath
	args           protocol.Value
	token          string
	subscribers    map[uint64]struct{}
	pendingInitial map[uint64]struct{}
}

type cachedResult struct {
	outcome   FunctionOutcome
	authEpoch uint64
	idVersion uint32
	ts        protocol.Timestamp
}

// Core owns pure Convex protocol state: subscriptions, remote query set,
// identity-scoped result cache, request tracking, and syncBarrier.
type Core struct {
	nextSubscriberID uint64
	nextCreatedSeq   uint64
	nextWireQueryID  uint32
	querySetVersion  uint32
	identityVersion  uint32

	queriesByToken  map[string]*localQuery
	queriesByWireID map[uint32]*localQuery
	subToQuery      map[uint64]*localQuery

	remoteVersion  protocol.StateVersion
	remoteQuerySet map[uint32]FunctionOutcome
	latestResults  map[uint64]cachedResult // keyed by createdSeq

	nextRequestID   uint32
	nextWaiterID    uint64
	rotatingSession bool
	requests        map[uint64]*Request // keyed by WaiterID
	reqByWireID     map[uint32]*Request // keyed by RequestID when assigned

	maxObservedTS *protocol.Timestamp

	syncBarrier       protocol.StateVersion
	syncBarrierActive bool
}

// NewCore initializes an empty protocol Core.
func NewCore() *Core {
	return &Core{
		nextSubscriberID: 1,
		nextCreatedSeq:   1,
		nextWaiterID:     1,
		queriesByToken:   make(map[string]*localQuery),
		queriesByWireID:  make(map[uint32]*localQuery),
		subToQuery:       make(map[uint64]*localQuery),
		remoteQuerySet:   make(map[uint32]FunctionOutcome),
		latestResults:    make(map[uint64]cachedResult),
		requests:         make(map[uint64]*Request),
		reqByWireID:      make(map[uint32]*Request),
	}
}

// MaxObservedTimestamp returns a copy of the highest timestamp observed.
func (c *Core) MaxObservedTimestamp() *protocol.Timestamp {
	if c.maxObservedTS == nil {
		return nil
	}
	v := *c.maxObservedTS
	return &v
}

func (c *Core) observeTS(ts protocol.Timestamp) {
	if c.maxObservedTS == nil || ts > *c.maxObservedTS {
		v := ts
		c.maxObservedTS = &v
	}
}

func (c *Core) clearLatestResults() {
	clear(c.latestResults)
}

func (c *Core) elevateIdentityBarrier(idVer uint32) {
	if idVer > c.syncBarrier.Identity {
		c.syncBarrier.Identity = idVer
	}
	c.syncBarrierActive = true
}

func (c *Core) barrierSatisfied() bool {
	if !c.syncBarrierActive {
		return true
	}
	return c.remoteVersion.QuerySet >= c.syncBarrier.QuerySet &&
		c.remoteVersion.Identity >= c.syncBarrier.Identity
}

// subscribe adds a subscriber. Returns (subID, cachedIfAllowed, cachedTS, optionalWireMsg, error).
// emitWire controls whether a ModifyQuerySet message should be produced (true only in PhaseConnected).
func (c *Core) subscribe(
	udfPath protocol.UdfPath,
	args protocol.Value,
	emitWire bool,
	allowCache bool,
	currentAuthEpoch uint64,
) (uint64, *FunctionOutcome, protocol.Timestamp, *protocol.ModifyQuerySetMessage, error) {
	token, err := protocol.BuildQueryToken(udfPath, args)
	if err != nil {
		return 0, nil, 0, nil, err
	}

	subID := c.nextSubscriberID
	c.nextSubscriberID++

	if existing, ok := c.queriesByToken[token]; ok {
		existing.subscribers[subID] = struct{}{}
		c.subToQuery[subID] = existing
		var cached *FunctionOutcome
		var cachedTS protocol.Timestamp
		if allowCache && c.barrierSatisfied() {
			if entry, has := c.latestResults[existing.createdSeq]; has && entry.authEpoch == currentAuthEpoch {
				cp := entry.outcome
				cached = &cp
				cachedTS = entry.ts
			}
		}
		if cached == nil {
			existing.pendingInitial[subID] = struct{}{}
		}
		return subID, cached, cachedTS, nil, nil
	}

	seq := c.nextCreatedSeq
	c.nextCreatedSeq++

	q := &localQuery{
		createdSeq:     seq,
		udfPath:        udfPath,
		args:           args,
		token:          token,
		subscribers:    map[uint64]struct{}{subID: {}},
		pendingInitial: map[uint64]struct{}{subID: {}},
	}

	var msg *protocol.ModifyQuerySetMessage
	if emitWire {
		wireID := c.nextWireQueryID
		c.nextWireQueryID++
		q.wireQueryID = wireID
		baseVer := c.querySetVersion
		c.querySetVersion++
		m := protocol.ModifyQuerySetMessage{
			BaseVersion: baseVer,
			NewVersion:  c.querySetVersion,
			Modifications: []protocol.QuerySetModification{{
				Type:    protocol.QueryModAdd,
				QueryID: wireID,
				UdfPath: udfPath,
				Args:    args,
			}},
		}
		msg = &m
		c.queriesByWireID[wireID] = q
	}

	c.queriesByToken[token] = q
	c.subToQuery[subID] = q
	return subID, nil, 0, msg, nil
}

// unsubscribe removes a subscriber and optionally returns a Remove wire message when emitWire is true
// and the query had a live wire ID assigned in the current connection.
func (c *Core) unsubscribe(subID uint64, emitWire bool) (*protocol.ModifyQuerySetMessage, bool) {
	q, ok := c.subToQuery[subID]
	if !ok {
		return nil, false
	}
	delete(c.subToQuery, subID)
	delete(q.subscribers, subID)
	delete(q.pendingInitial, subID)
	if len(q.subscribers) > 0 {
		return nil, true
	}

	delete(c.queriesByToken, q.token)
	delete(c.latestResults, q.createdSeq)

	var msg *protocol.ModifyQuerySetMessage
	if existingWire, hasWire := c.queriesByWireID[q.wireQueryID]; hasWire && existingWire == q {
		delete(c.queriesByWireID, q.wireQueryID)
		delete(c.remoteQuerySet, q.wireQueryID)
		if emitWire {
			baseVer := c.querySetVersion
			c.querySetVersion++
			m := protocol.ModifyQuerySetMessage{
				BaseVersion: baseVer,
				NewVersion:  c.querySetVersion,
				Modifications: []protocol.QuerySetModification{{
					Type:    protocol.QueryModRemove,
					QueryID: q.wireQueryID,
				}},
			}
			msg = &m
		}
	}
	return msg, true
}

func (c *Core) prepareRequest(
	reqType RequestType,
	udfPath protocol.UdfPath,
	args protocol.Value,
	authEpoch uint64,
	onlineOnly bool,
) *Request {
	waiterID := c.nextWaiterID
	c.nextWaiterID++

	req := &Request{
		WaiterID:   waiterID,
		Type:       reqType,
		Status:     StatusRequested,
		UdfPath:    udfPath,
		Args:       args,
		AuthEpoch:  authEpoch,
		OnlineOnly: onlineOnly,
	}
	if !c.rotatingSession && c.nextRequestID < MaxRequestIDBeforeRotation {
		req.RequestID = c.nextRequestID
		req.RequestIDAssigned = true
		c.nextRequestID++
		c.reqByWireID[req.RequestID] = req
	} else {
		c.rotatingSession = true
	}
	c.requests[waiterID] = req
	return req
}

func (c *Core) hasAttemptedRequests() bool {
	for _, req := range c.requests {
		if req.EverAttempted {
			return true
		}
	}
	return false
}

func (c *Core) removeRequest(req *Request) {
	delete(c.requests, req.WaiterID)
	if req.RequestIDAssigned {
		if cur, ok := c.reqByWireID[req.RequestID]; ok && cur == req {
			delete(c.reqByWireID, req.RequestID)
		}
	}
}

func (c *Core) sortedActiveQueries() []*localQuery {
	out := make([]*localQuery, 0, len(c.queriesByToken))
	for _, q := range c.queriesByToken {
		out = append(out, q)
	}
	slices.SortFunc(out, func(a, b *localQuery) int {
		if a.createdSeq < b.createdSeq {
			return -1
		}
		if a.createdSeq > b.createdSeq {
			return 1
		}
		return 0
	})
	return out
}

func (c *Core) sortedRequests() []*Request {
	out := make([]*Request, 0, len(c.requests))
	for _, req := range c.requests {
		out = append(out, req)
	}
	slices.SortFunc(out, func(a, b *Request) int {
		if a.WaiterID < b.WaiterID {
			return -1
		}
		if a.WaiterID > b.WaiterID {
			return 1
		}
		return 0
	})
	return out
}

func (c *Core) buildSnapshot(currentAuthEpoch uint64) map[uint64]FunctionOutcome {
	snap := make(map[uint64]FunctionOutcome, len(c.subToQuery))
	for subID, q := range c.subToQuery {
		if entry, ok := c.latestResults[q.createdSeq]; ok && entry.authEpoch == currentAuthEpoch {
			snap[subID] = entry.outcome
		}
	}
	return snap
}

type transitionDelta struct {
	subUpdates []subUpdate
	snapshot   map[uint64]FunctionOutcome
	ts         protocol.Timestamp
	completed  []completedWaiter
	logLines   []string
	crossed    bool
}

type subUpdate struct {
	subID   uint64
	outcome FunctionOutcome
	ts      protocol.Timestamp
}

type completedWaiter struct {
	waiterID uint64
	outcome  RequestOutcome
}

func outcomeFromErrorFields(errMsg string, errData protocol.Optional[protocol.Value]) FunctionOutcome {
	return FunctionOutcome{
		IsOK:      false,
		ErrMsg:    errMsg,
		ErrorData: errData,
	}
}

func (c *Core) applyTransition(tr protocol.TransitionMessage, currentAuthEpoch uint64) (transitionDelta, error) {
	if tr.StartVersion != c.remoteVersion {
		return transitionDelta{}, fmt.Errorf("StartVersionMismatch")
	}
	c.observeTS(tr.EndVersion.TS)

	var logs []string
	for _, mod := range tr.Modifications {
		switch mod.Kind {
		case protocol.StateModQueryUpdated:
			logs = append(logs, mod.LogLines...)
			c.remoteQuerySet[mod.QueryID] = FunctionOutcome{IsOK: true, Value: mod.Value}
		case protocol.StateModQueryFailed:
			logs = append(logs, mod.LogLines...)
			c.remoteQuerySet[mod.QueryID] = outcomeFromErrorFields(mod.ErrorMessage, mod.ErrorData)
		case protocol.StateModQueryRemoved:
			delete(c.remoteQuerySet, mod.QueryID)
		}
	}
	c.remoteVersion = tr.EndVersion

	// Suppress query publication and mutation completions until syncBarrier is reached (N3 / H4).
	if !c.barrierSatisfied() {
		return transitionDelta{logLines: logs, crossed: false}, nil
	}
	c.syncBarrierActive = false

	updates := c.projectQueryUpdates(currentAuthEpoch, tr.EndVersion.Identity, tr.EndVersion.TS)
	completed := c.finalizeCompletedMutations(tr.EndVersion.TS)
	snap := c.buildSnapshot(currentAuthEpoch)
	return transitionDelta{
		subUpdates: updates,
		snapshot:   snap,
		ts:         tr.EndVersion.TS,
		completed:  completed,
		logLines:   logs,
		crossed:    true,
	}, nil
}

func (c *Core) projectQueryUpdates(currentAuthEpoch uint64, identityVer uint32, ts protocol.Timestamp) []subUpdate {
	var updates []subUpdate
	for wireID, q := range c.queriesByWireID {
		outcome, hasRemote := c.remoteQuerySet[wireID]
		if !hasRemote {
			continue
		}
		prev, hadPrev := c.latestResults[q.createdSeq]
		changed := !hadPrev || prev.authEpoch != currentAuthEpoch || !prev.outcome.Equal(outcome)
		c.latestResults[q.createdSeq] = cachedResult{
			outcome:   outcome,
			authEpoch: currentAuthEpoch,
			idVersion: identityVer,
			ts:        ts,
		}
		if changed {
			for subID := range q.subscribers {
				updates = append(updates, subUpdate{subID: subID, outcome: outcome, ts: ts})
			}
			clear(q.pendingInitial)
		} else if len(q.pendingInitial) > 0 {
			for subID := range q.pendingInitial {
				updates = append(updates, subUpdate{subID: subID, outcome: outcome, ts: ts})
			}
			clear(q.pendingInitial)
		}
	}
	slices.SortFunc(updates, func(a, b subUpdate) int {
		if a.subID < b.subID {
			return -1
		}
		if a.subID > b.subID {
			return 1
		}
		return 0
	})
	return updates
}

func (c *Core) publishRemoteForPending(currentAuthEpoch uint64) transitionDelta {
	if !c.barrierSatisfied() {
		return transitionDelta{}
	}
	c.syncBarrierActive = false
	updates := c.projectQueryUpdates(currentAuthEpoch, c.remoteVersion.Identity, c.remoteVersion.TS)
	snap := c.buildSnapshot(currentAuthEpoch)
	return transitionDelta{
		subUpdates: updates,
		snapshot:   snap,
		ts:         c.remoteVersion.TS,
		crossed:    true,
	}
}

func (c *Core) finalizeCompletedMutations(visibleTS protocol.Timestamp) []completedWaiter {
	var done []completedWaiter
	for _, req := range c.sortedRequests() {
		if req.Status != StatusCompleted {
			continue
		}
		if req.TS != nil && *req.TS > visibleTS {
			continue
		}
		outcome := *req.Outcome
		ts := visibleTS
		if req.TS != nil {
			ts = *req.TS
		}
		c.removeRequest(req)
		done = append(done, completedWaiter{
			waiterID: req.WaiterID,
			outcome:  RequestOutcome{Kind: FailFunctionOrOK(outcome), Result: outcome, TS: ts},
		})
	}
	return done
}

// FailFunctionOrOK returns FailNone if outcome succeeded or FailFunction otherwise.
func FailFunctionOrOK(outcome FunctionOutcome) RequestFailureKind {
	if outcome.IsOK {
		return FailNone
	}
	return FailFunction
}

func (c *Core) handleMutationResponse(mr protocol.MutationResponseMessage) ([]completedWaiter, error) {
	if mr.TS != nil {
		c.observeTS(*mr.TS)
	}
	req, ok := c.reqByWireID[mr.RequestID]
	if !ok {
		return nil, nil
	}
	if req.Type != RequestMutation {
		return nil, fmt.Errorf("MismatchedRequestType")
	}
	if req.Status == StatusCompleted {
		return nil, nil
	}

	var outcome FunctionOutcome
	if mr.Success {
		outcome = FunctionOutcome{IsOK: true, Value: mr.Value}
	} else {
		outcome = outcomeFromErrorFields(mr.ErrorMessage, mr.ErrorData)
	}
	req.Outcome = &outcome
	req.TS = mr.TS
	req.Status = StatusCompleted

	ts := c.remoteVersion.TS
	if mr.TS != nil {
		ts = *mr.TS
	}
	if !mr.Success {
		c.removeRequest(req)
		return []completedWaiter{{
			waiterID: req.WaiterID,
			outcome:  RequestOutcome{Kind: FailFunction, Result: outcome, TS: ts},
		}}, nil
	}

	// Complete immediately only if syncBarrier is clear and remoteVersion.TS already reached commit TS.
	if c.barrierSatisfied() && (mr.TS == nil || c.remoteVersion.TS >= *mr.TS) {
		c.removeRequest(req)
		return []completedWaiter{{
			waiterID: req.WaiterID,
			outcome:  RequestOutcome{Kind: FailNone, Result: outcome, TS: ts},
		}}, nil
	}
	return nil, nil
}

func (c *Core) handleActionResponse(ar protocol.ActionResponseMessage) ([]completedWaiter, error) {
	req, ok := c.reqByWireID[ar.RequestID]
	if !ok {
		return nil, nil
	}
	if req.Type != RequestAction {
		return nil, fmt.Errorf("MismatchedRequestType")
	}
	if req.Status == StatusCompleted {
		return nil, nil
	}

	var outcome FunctionOutcome
	if ar.Success {
		outcome = FunctionOutcome{IsOK: true, Value: ar.Value}
	} else {
		outcome = outcomeFromErrorFields(ar.ErrorMessage, ar.ErrorData)
	}
	req.Outcome = &outcome
	req.Status = StatusCompleted
	c.removeRequest(req)
	return []completedWaiter{{
		waiterID: req.WaiterID,
		outcome:  RequestOutcome{Kind: FailFunctionOrOK(outcome), Result: outcome},
	}}, nil
}
