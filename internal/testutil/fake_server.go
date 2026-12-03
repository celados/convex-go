package testutil

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/celados/convex-go/internal/protocol"
)

// ExecutionRecord records one server-side execution together with its active identity.
type ExecutionRecord struct {
	ConnID    uint64
	SessionID string
	Kind      string // "Query", "Mutation", "Action"
	RequestID uint32
	UdfPath   string
	Identity  protocol.AuthToken
}

type sessionReqKey struct {
	sessionID string
	requestID uint32
}

type fakeConn struct {
	id uint64
	ws *websocket.Conn

	// Lock ordering rule:
	//   txMu -> mu -> writeMu
	// Never acquire fs.mu while holding any fakeConn mutex, and never acquire
	// fakeConn mutexes while holding fs.mu.
	txMu    sync.Mutex
	mu      sync.Mutex
	writeMu sync.Mutex

	connected   bool
	sessionID   string
	remoteQSVer uint32
	remoteIDVer uint32
	sentVersion protocol.StateVersion
	queries     map[uint32]protocol.QuerySetModification
	identity    protocol.AuthToken
}

// QueryHandler evaluates subscribed queries on FakeConvexServer.
type QueryHandler func(ctx context.Context, identity protocol.AuthToken, path protocol.UdfPath, args protocol.Value, revision int64) (protocol.Value, error)

// RequestHandler evaluates Mutations and Actions on FakeConvexServer.
type RequestHandler func(ctx context.Context, identity protocol.AuthToken, path protocol.UdfPath, args protocol.Value) (protocol.Value, error)

// AuthValidator validates Authenticate tokens on FakeConvexServer; returning non-nil sends AuthError.
type AuthValidator func(tok protocol.AuthToken) error

// FakeConvexServer is a real WebSocket server enforcing strict Convex wire protocol invariants.
type FakeConvexServer struct {
	srv *httptest.Server

	mu sync.Mutex

	depState   string
	depMsg     string
	nextConnID uint64
	tsCounter  uint64
	revision   int64

	activeConns             map[uint64]*fakeConn
	lastConnBySess          map[string]uint32
	mutationCache           map[sessionReqKey]protocol.MutationResponseMessage
	actionExecuted          map[sessionReqKey]ExecutionRecord
	actionOpExecuted        map[string]ExecutionRecord
	mutationExecCount       atomic.Int64
	executions              []ExecutionRecord
	violations              []string
	traceRing               []string
	maxTraceEntries         int
	delayResponses          time.Duration
	transitionBeforeMutResp bool
	authErrorOnAuth         bool
	authErrorMessage        string

	queryHandler    QueryHandler
	mutationHandler RequestHandler
	actionHandler   RequestHandler
	authValidator   AuthValidator
}

// NewFakeConvexServer starts a live loopback WebSocket server for tests and registers cleanup.
func NewFakeConvexServer(t testing.TB) *FakeConvexServer {
	t.Helper()
	fs := &FakeConvexServer{
		activeConns:      make(map[uint64]*fakeConn),
		lastConnBySess:   make(map[string]uint32),
		mutationCache:    make(map[sessionReqKey]protocol.MutationResponseMessage),
		actionExecuted:   make(map[sessionReqKey]ExecutionRecord),
		actionOpExecuted: make(map[string]ExecutionRecord),
		maxTraceEntries:  512,
	}
	fs.srv = httptest.NewServer(http.HandlerFunc(fs.handleHTTP))
	t.Cleanup(func() {
		fs.Close()
	})
	return fs
}

// URL returns the base HTTP URL suitable for convex.NewClient(fs.URL(), ...).
func (fs *FakeConvexServer) URL() string {
	return fs.srv.URL
}

// Close stops all active connections and closes the underlying httptest.Server.
func (fs *FakeConvexServer) Close() {
	fs.ForceTCPDropAll()
	fs.srv.Close()
}

// SetDeprecationHeaders configures optional Convex deprecation headers on upgrade responses.
func (fs *FakeConvexServer) SetDeprecationHeaders(state, msg string) {
	fs.mu.Lock()
	fs.depState = state
	fs.depMsg = msg
	fs.mu.Unlock()
}

// SetQueryHandler customizes query evaluations.
func (fs *FakeConvexServer) SetQueryHandler(fn QueryHandler) {
	fs.mu.Lock()
	fs.queryHandler = fn
	fs.mu.Unlock()
}

// SetMutationHandler customizes mutation evaluations.
func (fs *FakeConvexServer) SetMutationHandler(fn RequestHandler) {
	fs.mu.Lock()
	fs.mutationHandler = fn
	fs.mu.Unlock()
}

// SetActionHandler customizes action evaluations.
func (fs *FakeConvexServer) SetActionHandler(fn RequestHandler) {
	fs.mu.Lock()
	fs.actionHandler = fn
	fs.mu.Unlock()
}

// SetAuthValidator customizes Authenticate rejection.
func (fs *FakeConvexServer) SetAuthValidator(fn AuthValidator) {
	fs.mu.Lock()
	fs.authValidator = fn
	fs.mu.Unlock()
}

// SetAuthError toggles forced AuthError responses on Authenticate messages.
func (fs *FakeConvexServer) SetAuthError(enabled bool, msg string) {
	fs.mu.Lock()
	fs.authErrorOnAuth = enabled
	fs.authErrorMessage = msg
	fs.mu.Unlock()
}

// SetResponseDelay pauses briefly before emitting mutation/action/transition responses.
func (fs *FakeConvexServer) SetResponseDelay(d time.Duration) {
	fs.mu.Lock()
	fs.delayResponses = d
	fs.mu.Unlock()
}

// SetTransitionBeforeMutationResponse flips ordering between MutationResponse and advancing Transition.
func (fs *FakeConvexServer) SetTransitionBeforeMutationResponse(before bool) {
	fs.mu.Lock()
	fs.transitionBeforeMutResp = before
	fs.mu.Unlock()
}

func (fs *FakeConvexServer) recordTrace(entry string) {
	fs.mu.Lock()
	fs.recordTraceLocked(entry)
	fs.mu.Unlock()
}

func (fs *FakeConvexServer) recordTraceLocked(entry string) {
	if len(fs.traceRing) >= fs.maxTraceEntries {
		copy(fs.traceRing, fs.traceRing[1:])
		fs.traceRing[len(fs.traceRing)-1] = entry
		return
	}
	fs.traceRing = append(fs.traceRing, entry)
}

func (fs *FakeConvexServer) addViolationLocked(msg string) {
	fs.violations = append(fs.violations, msg)
	fs.recordTraceLocked("VIOLATION: " + msg)
}

func (fs *FakeConvexServer) addViolation(msg string) {
	fs.mu.Lock()
	fs.addViolationLocked(msg)
	fs.mu.Unlock()
}

func (fs *FakeConvexServer) nextTS(minTS protocol.Timestamp) protocol.Timestamp {
	fs.mu.Lock()
	if fs.tsCounter < uint64(minTS) {
		fs.tsCounter = uint64(minTS)
	} else {
		fs.tsCounter++
	}
	ts := protocol.Timestamp(fs.tsCounter)
	fs.mu.Unlock()
	return ts
}

func (fs *FakeConvexServer) handleHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.URL.Path, "/api/sync") {
		fs.addViolation(fmt.Sprintf("unexpected WS path %q", r.URL.Path))
	}
	if strings.TrimSpace(r.Header.Get("Convex-Client")) == "" {
		fs.addViolation("missing Convex-Client upgrade header")
	}

	fs.mu.Lock()
	depState := fs.depState
	depMsg := fs.depMsg
	fs.mu.Unlock()

	if depState != "" {
		w.Header().Set("x-convex-deprecation-state", depState)
	}
	if depMsg != "" {
		w.Header().Set("x-convex-deprecation-message", depMsg)
	}

	wsConn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	wsConn.SetReadLimit(64 << 20)

	fs.mu.Lock()
	fs.nextConnID++
	connID := fs.nextConnID
	fc := &fakeConn{
		id:       connID,
		ws:       wsConn,
		queries:  make(map[uint32]protocol.QuerySetModification),
		identity: protocol.NoToken(),
	}
	fs.activeConns[connID] = fc
	fs.recordTraceLocked(fmt.Sprintf("CONN#%d UPGRADE %s", connID, r.URL.Path))
	fs.mu.Unlock()

	defer func() {
		_ = wsConn.CloseNow()
		fs.mu.Lock()
		delete(fs.activeConns, connID)
		fs.recordTraceLocked(fmt.Sprintf("CONN#%d CLOSED", connID))
		fs.mu.Unlock()
	}()

	ctx := r.Context()
	for {
		msgType, data, err := wsConn.Read(ctx)
		if err != nil {
			return
		}
		if msgType != websocket.MessageText {
			fs.addViolation(fmt.Sprintf("CONN#%d sent non-text WS frame", connID))
			return
		}
		cmsg, err := protocol.DecodeClientMessage(data)
		if err != nil {
			fs.addViolation(fmt.Sprintf("CONN#%d invalid ClientMessage: %v", connID, err))
			return
		}
		fs.recordTrace(fmt.Sprintf("CONN#%d -> %s", connID, cmsg.String()))

		if err := fs.handleClientMessage(ctx, fc, cmsg); err != nil {
			return
		}
	}
}

func (fs *FakeConvexServer) writeServerMsg(ctx context.Context, fc *fakeConn, msg protocol.ServerMessage) error {
	payload, err := protocol.EncodeServerMessage(msg)
	if err != nil {
		return err
	}
	fs.recordTrace(fmt.Sprintf("CONN#%d <- %T", fc.id, msg))
	fc.writeMu.Lock()
	err = fc.ws.Write(ctx, websocket.MessageText, payload)
	fc.writeMu.Unlock()
	return err
}

func (fs *FakeConvexServer) emitTransition(ctx context.Context, fc *fakeConn, newQSVer, newIDVer *uint32, minTS protocol.Timestamp, evalQueries bool) error {
	fc.txMu.Lock()
	defer fc.txMu.Unlock()

	fc.mu.Lock()
	startVer := fc.sentVersion
	qsVer := startVer.QuerySet
	idVer := startVer.Identity
	if newQSVer != nil {
		qsVer = *newQSVer
	}
	if newIDVer != nil {
		idVer = *newIDVer
	}
	tok := fc.identity.Clone()
	modsSnapshot := make([]protocol.QuerySetModification, 0, len(fc.queries))
	for _, q := range fc.queries {
		modsSnapshot = append(modsSnapshot, q)
	}
	sessID := fc.sessionID
	fc.mu.Unlock()

	var mods []protocol.StateModification
	if evalQueries {
		mods = fs.evalQueryMods(ctx, fc.id, sessID, tok, modsSnapshot)
	}

	needTS := minTS
	if needTS <= startVer.TS {
		needTS = startVer.TS + 1
	}
	endTS := fs.nextTS(needTS)
	if endTS < needTS {
		endTS = needTS
	}
	endVer := protocol.StateVersion{
		QuerySet: qsVer,
		Identity: idVer,
		TS:       endTS,
	}

	fc.mu.Lock()
	fc.sentVersion = endVer
	fc.mu.Unlock()

	return fs.writeServerMsg(ctx, fc, protocol.TransitionMessage{
		StartVersion:  startVer,
		EndVersion:    endVer,
		Modifications: mods,
	})
}

func (fs *FakeConvexServer) handleClientMessage(ctx context.Context, fc *fakeConn, cmsg protocol.ClientMessage) error {
	fc.mu.Lock()
	connected := fc.connected
	fc.mu.Unlock()

	if !connected {
		cm, ok := cmsg.(protocol.ConnectMessage)
		if !ok {
			fs.addViolation(fmt.Sprintf("CONN#%d first frame %T != ConnectMessage", fc.id, cmsg))
			return errors.New("expected Connect first")
		}
		fc.mu.Lock()
		fc.connected = true
		fc.sessionID = cm.SessionID
		fc.mu.Unlock()

		fs.mu.Lock()
		if prevCount, seen := fs.lastConnBySess[cm.SessionID]; seen && cm.ConnectionCount <= prevCount {
			fs.addViolationLocked(fmt.Sprintf("session %s connectionCount=%d <= prev %d", cm.SessionID, cm.ConnectionCount, prevCount))
		}
		fs.lastConnBySess[cm.SessionID] = cm.ConnectionCount
		fs.mu.Unlock()
		return nil
	}

	fs.mu.Lock()
	delay := fs.delayResponses
	fs.mu.Unlock()
	if delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}

	switch m := cmsg.(type) {
	case protocol.ConnectMessage:
		fs.addViolation(fmt.Sprintf("CONN#%d sent duplicate ConnectMessage", fc.id))
		return errors.New("duplicate connect")
	case protocol.AuthenticateMessage:
		return fs.handleAuthenticate(ctx, fc, m)
	case protocol.ModifyQuerySetMessage:
		return fs.handleModifyQuerySet(ctx, fc, m)
	case protocol.MutationMessage:
		return fs.handleMutation(ctx, fc, m)
	case protocol.ActionMessage:
		return fs.handleAction(ctx, fc, m)
	}
	return nil
}

func (fs *FakeConvexServer) handleAuthenticate(ctx context.Context, fc *fakeConn, m protocol.AuthenticateMessage) error {
	fc.mu.Lock()
	expectedBase := fc.remoteIDVer
	badBase := m.BaseVersion != expectedBase
	if !badBase {
		fc.remoteIDVer++
	}
	newIDVer := fc.remoteIDVer
	fc.identity = m.Token.Clone()
	tok := fc.identity.Clone()
	fc.mu.Unlock()

	if badBase {
		fs.addViolation(fmt.Sprintf("CONN#%d Authenticate baseVersion=%d != expected %d", fc.id, m.BaseVersion, expectedBase))
	}

	fs.mu.Lock()
	validator := fs.authValidator
	forceErr := fs.authErrorOnAuth
	forceMsg := fs.authErrorMessage
	fs.mu.Unlock()

	attempted := true
	if validator != nil {
		if err := validator(tok); err != nil {
			base := m.BaseVersion
			return fs.writeServerMsg(ctx, fc, protocol.AuthErrorMessage{
				Error:               err.Error(),
				BaseVersion:         &base,
				AuthUpdateAttempted: &attempted,
			})
		}
	}
	if forceErr {
		base := m.BaseVersion
		return fs.writeServerMsg(ctx, fc, protocol.AuthErrorMessage{
			Error:               forceMsg,
			BaseVersion:         &base,
			AuthUpdateAttempted: &attempted,
		})
	}

	return fs.emitTransition(ctx, fc, nil, &newIDVer, 0, true)
}

func (fs *FakeConvexServer) handleModifyQuerySet(ctx context.Context, fc *fakeConn, m protocol.ModifyQuerySetMessage) error {
	fc.mu.Lock()
	expectedBase := fc.remoteQSVer
	badBase := m.BaseVersion != expectedBase || m.NewVersion != m.BaseVersion+1
	fc.remoteQSVer = m.NewVersion
	for _, mod := range m.Modifications {
		if mod.Type == protocol.QueryModAdd {
			fc.queries[mod.QueryID] = mod
		} else {
			delete(fc.queries, mod.QueryID)
		}
	}
	newQSVer := fc.remoteQSVer
	fc.mu.Unlock()

	if badBase {
		fs.addViolation(fmt.Sprintf("CONN#%d MQS base=%d new=%d != expected %d->%d", fc.id, m.BaseVersion, m.NewVersion, expectedBase, expectedBase+1))
	}

	return fs.emitTransition(ctx, fc, &newQSVer, nil, 0, true)
}

func (fs *FakeConvexServer) evalQueryMods(ctx context.Context, connID uint64, sessID string, tok protocol.AuthToken, modsSnapshot []protocol.QuerySetModification) []protocol.StateModification {
	fs.mu.Lock()
	qh := fs.queryHandler
	rev := fs.revision
	fs.mu.Unlock()

	out := make([]protocol.StateModification, 0, len(modsSnapshot))
	for _, q := range modsSnapshot {
		fs.mu.Lock()
		fs.executions = append(fs.executions, ExecutionRecord{
			ConnID:    connID,
			SessionID: sessID,
			Kind:      "Query",
			UdfPath:   q.UdfPath.Canonical(),
			Identity:  tok.Clone(),
		})
		fs.mu.Unlock()

		var val protocol.Value
		var qErr error
		if qh != nil {
			val, qErr = qh(ctx, tok.Clone(), q.UdfPath, q.Args, rev)
		} else {
			val = protocol.Int64(rev)
		}
		if qErr != nil {
			out = append(out, protocol.StateModification{
				Kind:         protocol.StateModQueryFailed,
				QueryID:      q.QueryID,
				ErrorMessage: qErr.Error(),
			})
		} else {
			out = append(out, protocol.StateModification{
				Kind:    protocol.StateModQueryUpdated,
				QueryID: q.QueryID,
				Value:   val,
			})
		}
	}
	return out
}

func (fs *FakeConvexServer) handleMutation(ctx context.Context, fc *fakeConn, m protocol.MutationMessage) error {
	fc.mu.Lock()
	sessID := fc.sessionID
	tok := fc.identity.Clone()
	fc.mu.Unlock()

	key := sessionReqKey{sessionID: sessID, requestID: m.RequestID}
	fs.mu.Lock()
	if cached, ok := fs.mutationCache[key]; ok {
		trBefore := fs.transitionBeforeMutResp
		fs.mu.Unlock()
		if err := fs.sendMutationAndTransition(ctx, fc, cached, trBefore); err != nil {
			return err
		}
		return nil
	}
	mh := fs.mutationHandler
	fs.executions = append(fs.executions, ExecutionRecord{
		ConnID:    fc.id,
		SessionID: sessID,
		Kind:      "Mutation",
		RequestID: m.RequestID,
		UdfPath:   m.UdfPath.Canonical(),
		Identity:  tok.Clone(),
	})
	fs.mu.Unlock()

	var val protocol.Value
	var mErr error
	if mh != nil {
		val, mErr = mh(ctx, tok.Clone(), m.UdfPath, m.Args)
	} else {
		val = protocol.Int64(int64(m.RequestID))
	}

	ts := fs.nextTS(0)
	resp := protocol.MutationResponseMessage{
		RequestID: m.RequestID,
		Success:   mErr == nil,
		TS:        &ts,
	}
	if mErr != nil {
		resp.ErrorMessage = mErr.Error()
	} else {
		resp.Value = val
	}

	fs.mu.Lock()
	fs.mutationCache[key] = resp
	fs.mutationExecCount.Add(1)
	trBefore := fs.transitionBeforeMutResp
	fs.mu.Unlock()

	return fs.sendMutationAndTransition(ctx, fc, resp, trBefore)
}

func (fs *FakeConvexServer) sendMutationAndTransition(ctx context.Context, fc *fakeConn, resp protocol.MutationResponseMessage, trBefore bool) error {
	if !resp.Success {
		return fs.writeServerMsg(ctx, fc, resp)
	}
	var minTS protocol.Timestamp
	if resp.TS != nil {
		minTS = *resp.TS
	}
	if trBefore {
		if err := fs.emitTransition(ctx, fc, nil, nil, minTS, true); err != nil {
			return err
		}
		return fs.writeServerMsg(ctx, fc, resp)
	}
	if err := fs.writeServerMsg(ctx, fc, resp); err != nil {
		return err
	}
	return fs.emitTransition(ctx, fc, nil, nil, minTS, true)
}

func (fs *FakeConvexServer) handleAction(ctx context.Context, fc *fakeConn, m protocol.ActionMessage) error {
	fc.mu.Lock()
	sessID := fc.sessionID
	tok := fc.identity.Clone()
	fc.mu.Unlock()

	key := sessionReqKey{sessionID: sessID, requestID: m.RequestID}
	rec := ExecutionRecord{
		ConnID:    fc.id,
		SessionID: sessID,
		Kind:      "Action",
		RequestID: m.RequestID,
		UdfPath:   m.UdfPath.Canonical(),
		Identity:  tok.Clone(),
	}

	var opID string
	if mObj, ok := m.Args.ObjectVal(); ok {
		if rawOp, hasOp := mObj["opId"]; hasOp {
			opID, _ = rawOp.StringVal()
		}
	}

	fs.mu.Lock()
	if prev, dup := fs.actionExecuted[key]; dup {
		fs.addViolationLocked(fmt.Sprintf("duplicate Action execution for (%s, requestId=%d, prevConn=%d, newConn=%d)", sessID, m.RequestID, prev.ConnID, fc.id))
	}
	if opID != "" {
		if prev, dup := fs.actionOpExecuted[opID]; dup {
			fs.addViolationLocked(fmt.Sprintf("cross-session duplicate Action execution for opId=%q (prevSess=%s/req=%d, newSess=%s/req=%d)", opID, prev.SessionID, prev.RequestID, sessID, m.RequestID))
		}
		fs.actionOpExecuted[opID] = rec
	}
	fs.actionExecuted[key] = rec
	fs.executions = append(fs.executions, rec)
	ah := fs.actionHandler
	fs.mu.Unlock()

	var val protocol.Value
	var aErr error
	if ah != nil {
		val, aErr = ah(ctx, tok.Clone(), m.UdfPath, m.Args)
	} else {
		val = protocol.Int64(int64(m.RequestID))
	}

	resp := protocol.ActionResponseMessage{
		RequestID: m.RequestID,
		Success:   aErr == nil,
	}
	if aErr != nil {
		resp.ErrorMessage = aErr.Error()
	} else {
		resp.Value = val
	}
	return fs.writeServerMsg(ctx, fc, resp)
}

func (fs *FakeConvexServer) snapshotConns() []*fakeConn {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	conns := make([]*fakeConn, 0, len(fs.activeConns))
	for _, c := range fs.activeConns {
		conns = append(conns, c)
	}
	return conns
}

// BumpRevision increments the reactive revision and broadcasts updated Transition frames to all active connections.
func (fs *FakeConvexServer) BumpRevision(ctx context.Context) error {
	fs.mu.Lock()
	fs.revision++
	fs.mu.Unlock()

	for _, fc := range fs.snapshotConns() {
		if err := fs.emitTransition(ctx, fc, nil, nil, 0, true); err != nil {
			return err
		}
	}
	return nil
}

// ForceTCPDropAll abruptly terminates all active server WebSocket connections without sending WS Close frames.
func (fs *FakeConvexServer) ForceTCPDropAll() {
	for _, fc := range fs.snapshotConns() {
		_ = fc.ws.CloseNow()
	}
}

// CloseWSAll cleanly closes all active connections with a WebSocket status frame.
func (fs *FakeConvexServer) CloseWSAll(code websocket.StatusCode, reason string) {
	for _, fc := range fs.snapshotConns() {
		_ = fc.ws.Close(code, reason)
	}
}

// PushPingAll broadcasts Ping frames to all active connections.
func (fs *FakeConvexServer) PushPingAll(ctx context.Context) {
	for _, fc := range fs.snapshotConns() {
		_ = fs.writeServerMsg(ctx, fc, protocol.PingMessage{})
	}
}

// SendAuthErrorAll sends an AuthError frame to all active connections.
func (fs *FakeConvexServer) SendAuthErrorAll(ctx context.Context, msg string) {
	for _, fc := range fs.snapshotConns() {
		fc.mu.Lock()
		base := fc.remoteIDVer
		fc.mu.Unlock()
		_ = fs.writeServerMsg(ctx, fc, protocol.AuthErrorMessage{
			Error:       msg,
			BaseVersion: &base,
		})
	}
}

// SendFatalErrorAll sends a FatalError frame to all active connections.
func (fs *FakeConvexServer) SendFatalErrorAll(ctx context.Context, msg string) {
	for _, fc := range fs.snapshotConns() {
		_ = fs.writeServerMsg(ctx, fc, protocol.FatalErrorMessage{
			Error: msg,
		})
	}
}

// SendLargeTransitionAll broadcasts a Transition > payloadBytes to subscribed queries.
func (fs *FakeConvexServer) SendLargeTransitionAll(ctx context.Context, payloadBytes int) error {
	bigVal, err := protocol.NewString(string(bytes.Repeat([]byte("x"), payloadBytes)))
	if err != nil {
		return err
	}

	for _, fc := range fs.snapshotConns() {
		fc.txMu.Lock()
		fc.mu.Lock()
		startVer := fc.sentVersion
		mods := make([]protocol.StateModification, 0, len(fc.queries))
		for qid := range fc.queries {
			mods = append(mods, protocol.StateModification{
				Kind:    protocol.StateModQueryUpdated,
				QueryID: qid,
				Value:   bigVal,
			})
		}
		fc.mu.Unlock()

		ts := fs.nextTS(startVer.TS + 1)
		endVer := protocol.StateVersion{
			QuerySet: startVer.QuerySet,
			Identity: startVer.Identity,
			TS:       ts,
		}
		fc.mu.Lock()
		fc.sentVersion = endVer
		fc.mu.Unlock()

		writeErr := fs.writeServerMsg(ctx, fc, protocol.TransitionMessage{
			StartVersion:  startVer,
			EndVersion:    endVer,
			Modifications: mods,
		})
		fc.txMu.Unlock()
		if writeErr != nil {
			return writeErr
		}
	}
	return nil
}

// SendIdentityOnlyTransitionAll broadcasts an identity-only Transition (leaving QuerySet unchanged).
func (fs *FakeConvexServer) SendIdentityOnlyTransitionAll(ctx context.Context) error {
	for _, fc := range fs.snapshotConns() {
		fc.mu.Lock()
		idVer := fc.remoteIDVer
		fc.mu.Unlock()
		if err := fs.emitTransition(ctx, fc, nil, &idVer, 0, false); err != nil {
			return err
		}
	}
	return nil
}

// ActiveConnCount returns the number of currently open WebSocket connections.
func (fs *FakeConvexServer) ActiveConnCount() int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return len(fs.activeConns)
}

// MutationExecCount returns the number of unique non-deduped mutations executed by the server.
func (fs *FakeConvexServer) MutationExecCount() int64 {
	return fs.mutationExecCount.Load()
}

// Executions returns a snapshot of all recorded Query/Mutation/Action executions.
func (fs *FakeConvexServer) Executions() []ExecutionRecord {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	out := make([]ExecutionRecord, len(fs.executions))
	copy(out, fs.executions)
	return out
}

// TraceString returns the bounded recent frame log for failure debugging.
func (fs *FakeConvexServer) TraceString() string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return strings.Join(fs.traceRing, "\n")
}

// Violations returns a copy of any protocol invariant violations observed.
func (fs *FakeConvexServer) Violations() []string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	out := make([]string, len(fs.violations))
	copy(out, fs.violations)
	return out
}

// AssertHealthy fails the test immediately if any protocol invariant was violated.
func (fs *FakeConvexServer) AssertHealthy(t testing.TB) {
	t.Helper()
	if v := fs.Violations(); len(v) > 0 {
		t.Fatalf("FakeConvexServer protocol violations:\n%s\n\nRecent wire trace:\n%s", strings.Join(v, "\n"), fs.TraceString())
	}
}
