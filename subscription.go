package convex

import (
	"context"
	"slices"
	"sync"

	csync "github.com/celados/convex-go/internal/sync"
)

// SubscriberID uniquely identifies a logical Subscription on a Client.
type SubscriberID uint64

// Subscription receives coalesced latest query updates for a subscribed Convex query.
type Subscription struct {
	id        SubscriberID
	box       *mailbox[FunctionResult]
	onClose   func(SubscriberID)
	closeOnce sync.Once
}

// ID returns the unique SubscriberID of this subscription.
func (s *Subscription) ID() SubscriberID {
	return s.id
}

// Next waits for the next latest query evaluation result (including Convex UDF errors inside FunctionResult)
// or returns ctx.Err(), ErrSubscriptionClosed, or ErrClientClosed.
func (s *Subscription) Next(ctx context.Context) (FunctionResult, error) {
	return s.box.Next(ctx)
}

// Close terminates this subscription idempotently and releases its client reference.
func (s *Subscription) Close() error {
	s.closeOnce.Do(func() {
		s.box.Close(ErrSubscriptionClosed)
		if s.onClose != nil {
			s.onClose(s.id)
		}
	})
	return nil
}

// MutationResult holds the return value of a Convex mutation and the commit timestamp observed.
type MutationResult struct {
	Value Value
	TS    uint64
}

// QueryResults is an immutable consistent snapshot of all active subscribed queries at one server version.
type QueryResults struct {
	results map[SubscriberID]FunctionResult
	ts      uint64
}

func newQueryResults(m map[SubscriberID]FunctionResult, ts uint64) QueryResults {
	cp := make(map[SubscriberID]FunctionResult, len(m))
	for k, v := range m {
		cp[k] = v
	}
	return QueryResults{results: cp, ts: ts}
}

// TS returns the Convex logical timestamp of this consistent snapshot.
func (qr QueryResults) TS() uint64 {
	return qr.ts
}

// Get looks up the result for id in this snapshot.
func (qr QueryResults) Get(id SubscriberID) (FunctionResult, bool) {
	if len(qr.results) == 0 {
		return FunctionResult{}, false
	}
	v, ok := qr.results[id]
	return v, ok
}

// Len returns the number of queries present in this snapshot.
func (qr QueryResults) Len() int {
	return len(qr.results)
}

// IDs returns all SubscriberIDs present in this snapshot in sorted order.
func (qr QueryResults) IDs() []SubscriberID {
	if len(qr.results) == 0 {
		return nil
	}
	ids := make([]SubscriberID, 0, len(qr.results))
	for id := range qr.results {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// WatchAllSubscription receives consistent atomic QueryResults snapshots across all Client subscriptions.
type WatchAllSubscription struct {
	id        uint64
	box       *mailbox[QueryResults]
	onClose   func(uint64)
	closeOnce sync.Once
}

// Next waits for the next consistent multi-query snapshot or returns ctx.Err(), ErrSubscriptionClosed, or ErrClientClosed.
func (w *WatchAllSubscription) Next(ctx context.Context) (QueryResults, error) {
	return w.box.Next(ctx)
}

// Close terminates this WatchAll subscription idempotently.
func (w *WatchAllSubscription) Close() error {
	w.closeOnce.Do(func() {
		w.box.Close(ErrSubscriptionClosed)
		if w.onClose != nil {
			w.onClose(w.id)
		}
	})
	return nil
}

// ConnectionState reflects whether the underlying WebSocket sync pipeline is currently connected.
type ConnectionState int

const (
	StateConnecting ConnectionState = iota
	StateConnected
)

func (s ConnectionState) String() string {
	switch s {
	case StateConnecting:
		return "Connecting"
	case StateConnected:
		return "Connected"
	default:
		return "Unknown"
	}
}

// AuthState reflects whether authentication is absent, active, or failing.
type AuthState int

const (
	AuthStateNone AuthState = iota
	AuthStateAuthenticated
	AuthStateFailed
)

func (a AuthState) String() string {
	switch a {
	case AuthStateNone:
		return "None"
	case AuthStateAuthenticated:
		return "Authenticated"
	case AuthStateFailed:
		return "Failed"
	default:
		return "Unknown"
	}
}

// ConnectionEvent describes an observable transition in connection or authentication state.
type ConnectionEvent struct {
	State     ConnectionState
	Epoch     uint64
	AuthState AuthState
}

func fromSyncConnectionEvent(ev csync.ConnectionEvent) ConnectionEvent {
	var st ConnectionState
	if ev.State == csync.PublicConnected {
		st = StateConnected
	}
	var ast AuthState
	switch ev.AuthState {
	case csync.PublicAuthAuthenticated:
		ast = AuthStateAuthenticated
	case csync.PublicAuthFailed:
		ast = AuthStateFailed
	default:
		ast = AuthStateNone
	}
	return ConnectionEvent{
		State:     st,
		Epoch:     ev.Epoch,
		AuthState: ast,
	}
}

// ConnectionStateWatch observes coalesced ConnectionEvent transitions.
type ConnectionStateWatch struct {
	id        uint64
	box       *mailbox[ConnectionEvent]
	onClose   func(uint64)
	closeOnce sync.Once
}

// Next waits for the next connection state event or returns ctx.Err(), ErrSubscriptionClosed, or ErrClientClosed.
func (w *ConnectionStateWatch) Next(ctx context.Context) (ConnectionEvent, error) {
	return w.box.Next(ctx)
}

// Close terminates this connection state watch idempotently.
func (w *ConnectionStateWatch) Close() error {
	w.closeOnce.Do(func() {
		w.box.Close(ErrSubscriptionClosed)
		if w.onClose != nil {
			w.onClose(w.id)
		}
	})
	return nil
}
