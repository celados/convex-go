package convex

import (
	"errors"
	"fmt"
)

var (
	// ErrClientClosed is returned when operations observe a closed Client.
	ErrClientClosed = errors.New("convex: client closed")
	// ErrUnavailable is returned by MutationOnline when the session cannot admit an immediate
	// write (disconnected, unauthenticated, behind an auth fence, or awaiting session rotation) or
	// loses its connection before transport handoff; the mutation was never sent or replayed.
	ErrUnavailable = errors.New("convex: session unavailable for online mutation")
	// ErrUnknown is returned by MutationOnline when connection loss or Client.Close occurs after
	// transport handoff before MutationResponse arrives, or when ctx is canceled after admission;
	// the mutation may still commit on the server (including via reconnect replay using the same
	// SessionID and RequestID unless authEpoch changes).
	ErrUnknown = errors.New("convex: online mutation outcome unknown")
	// ErrSubscriptionClosed is returned by Next after Close is called on a subscription or watch.
	ErrSubscriptionClosed = errors.New("convex: subscription closed")
	// ErrInvalidConfig is returned by NewClient or option constructors for invalid configuration.
	ErrInvalidConfig = errors.New("convex: invalid configuration")
	// ErrAuthFailed is returned when authentication fails repeatedly or exhausts retry budget.
	ErrAuthFailed = errors.New("convex: authentication failed")
	// ErrAuthChanged indicates an in-flight or attempted request was aborted due to an auth change.
	ErrAuthChanged = errors.New("convex: authentication changed before request completed")
	// ErrAuthChangedBeforeSend indicates an unattempted queued request was aborted before leaving the client.
	ErrAuthChangedBeforeSend = errors.New("convex: authentication changed before request was sent")
)

// FunctionError represents a server-side Convex function failure without custom errorData.
type FunctionError struct {
	Message string
}

func (e *FunctionError) Error() string {
	return e.Message
}

// ConvexError represents an application-level ConvexError thrown by a Convex function.
type ConvexError struct {
	Message string
	Data    Value
}

func (e *ConvexError) Error() string {
	return e.Message
}

// AuthChangedError wraps either ErrAuthChanged or ErrAuthChangedBeforeSend.
type AuthChangedError struct {
	Err error
}

func (e *AuthChangedError) Error() string {
	if e.Err == nil {
		return ErrAuthChanged.Error()
	}
	return e.Err.Error()
}

func (e *AuthChangedError) Unwrap() error {
	return e.Err
}

// FunctionResult holds the outcome of one Convex query evaluation delivered on a Subscription or WatchAll.
// A non-nil Err inside FunctionResult is a function execution error and does not close the subscription.
type FunctionResult struct {
	value Value
	err   error
	ts    uint64
}

// NewValueResult constructs a successful FunctionResult.
func NewValueResult(v Value) FunctionResult {
	return FunctionResult{value: v}
}

// NewErrorResult constructs a failed FunctionResult (e.g. *FunctionError or *ConvexError).
func NewErrorResult(err error) FunctionResult {
	if err == nil {
		panic("convex: NewErrorResult requires non-nil error")
	}
	return FunctionResult{err: err}
}

func (r FunctionResult) withTS(ts uint64) FunctionResult {
	r.ts = ts
	return r
}

// TS returns the Convex logical timestamp of the Transition snapshot at which
// this query result was published or cached. Unchanged query values on live
// subscriptions are not re-delivered on later transitions; use QueryResults.TS()
// on WatchAll for global cross-query freshness barriers.
func (r FunctionResult) TS() uint64 {
	return r.ts
}

// IsOK reports whether the function returned a value rather than a function error.
func (r FunctionResult) IsOK() bool {
	return r.err == nil
}

// Value returns the value when IsOK() is true, or the zero Value otherwise.
func (r FunctionResult) Value() Value {
	return r.value
}

// Err returns the function execution error (*FunctionError or *ConvexError), or nil.
func (r FunctionResult) Err() error {
	return r.err
}

// Unwrap returns (r.Value(), r.Err()).
func (r FunctionResult) Unwrap() (Value, error) {
	return r.value, r.err
}

// Equal compares two FunctionResults deeply. TS metadata is excluded.
func (r FunctionResult) Equal(other FunctionResult) bool {
	if (r.err == nil) != (other.err == nil) {
		return false
	}
	if r.err == nil {
		return r.value.Equal(other.value)
	}
	var ceA, ceB *ConvexError
	if errors.As(r.err, &ceA) && errors.As(other.err, &ceB) {
		return ceA.Message == ceB.Message && ceA.Data.Equal(ceB.Data)
	}
	if errors.As(r.err, &ceA) || errors.As(other.err, &ceB) {
		return false
	}
	return r.err.Error() == other.err.Error()
}

func (r FunctionResult) String() string {
	if r.err != nil {
		return fmt.Sprintf("Err(%s)", r.err.Error())
	}
	return fmt.Sprintf("Ok(%s)", r.value.Kind())
}
