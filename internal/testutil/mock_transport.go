package testutil

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/celados/convex-go/internal/protocol"
	"github.com/celados/convex-go/internal/transport"
)

// ErrMockConnClosed is returned by MockConn operations after CloseNow.
var ErrMockConnClosed = errors.New("testutil: mock connection closed")

// DialHandler customizes each Dial call inside MockDialer.
type DialHandler func(attempt int, ctx context.Context, cfg transport.DialConfig) (*MockConn, string, error)

// MockDialer is a pure channel-backed transport.Dialer safe inside testing/synctest bubbles.
// It must be constructed inside the synctest bubble that uses it.
type MockDialer struct {
	mu       sync.Mutex
	onDial   DialHandler
	attempts []transport.DialConfig
	conns    []*MockConn
	dialedCh chan *MockConn
}

// NewMockDialer creates a MockDialer with an optional dial handler.
// If onDial is nil, each Dial returns a newly allocated MockConn immediately.
func NewMockDialer(onDial DialHandler) *MockDialer {
	return &MockDialer{
		onDial:   onDial,
		dialedCh: make(chan *MockConn, 64),
	}
}

// SetHandler updates the dial handler safely between steps.
func (d *MockDialer) SetHandler(fn DialHandler) {
	d.mu.Lock()
	d.onDial = fn
	d.mu.Unlock()
}

// Dial implements transport.Dialer.
func (d *MockDialer) Dial(ctx context.Context, cfg transport.DialConfig) (transport.Conn, string, error) {
	d.mu.Lock()
	attempt := len(d.attempts) + 1
	d.attempts = append(d.attempts, cfg)
	handler := d.onDial
	d.mu.Unlock()

	if handler != nil {
		conn, warn, err := handler(attempt, ctx, cfg)
		if err != nil {
			return nil, warn, err
		}
		d.recordConn(conn)
		return conn, warn, nil
	}

	conn := NewMockConn(cfg)
	d.recordConn(conn)
	return conn, "", nil
}

func (d *MockDialer) recordConn(conn *MockConn) {
	if conn == nil {
		return
	}
	d.mu.Lock()
	d.conns = append(d.conns, conn)
	d.mu.Unlock()
	select {
	case d.dialedCh <- conn:
	default:
	}
}

// WaitDialed waits for the next successfully dialed MockConn.
func (d *MockDialer) WaitDialed(ctx context.Context) (*MockConn, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case c := <-d.dialedCh:
		return c, nil
	}
}

// Attempts returns a snapshot of all DialConfigs received so far.
func (d *MockDialer) Attempts() []transport.DialConfig {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]transport.DialConfig, len(d.attempts))
	copy(out, d.attempts)
	return out
}

// Conns returns a snapshot of all MockConns returned by Dial.
func (d *MockDialer) Conns() []*MockConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]*MockConn, len(d.conns))
	copy(out, d.conns)
	return out
}

type mockReadItem struct {
	msg protocol.ServerMessage
	err error
}

// WriteHandler intercepts outbound WriteMessage calls on MockConn.
type WriteHandler func(ctx context.Context, msg protocol.ClientMessage) error

// MockConn is a pure channel-based transport.Conn designed for deterministic testing/synctest execution.
type MockConn struct {
	Cfg transport.DialConfig

	inCh       chan mockReadItem
	sentNotify chan struct{}
	closedCh   chan struct{}
	closeOnce  sync.Once
	closedCnt  atomic.Int64

	// IgnoreCtxBlockedWrite forces WriteMessage to ignore ctx.Done() completely and
	// unblock ONLY when CloseNow() is called (Scenario 6 / H8).
	IgnoreCtxBlockedWrite atomic.Bool

	// WriteEnteredCh receives a signal (non-blocking) when WriteMessage begins executing.
	WriteEnteredCh chan protocol.ClientMessage

	mu        sync.Mutex
	sent      []protocol.ClientMessage
	writeHook WriteHandler
}

// NewMockConn creates a MockConn bound to the caller's synctest bubble.
func NewMockConn(cfg transport.DialConfig) *MockConn {
	return &MockConn{
		Cfg:            cfg,
		inCh:           make(chan mockReadItem, 256),
		sentNotify:     make(chan struct{}, 1),
		closedCh:       make(chan struct{}),
		WriteEnteredCh: make(chan protocol.ClientMessage, 64),
	}
}

// SetWriteHook installs an optional synchronous hook invoked inside WriteMessage.
func (c *MockConn) SetWriteHook(fn WriteHandler) {
	c.mu.Lock()
	c.writeHook = fn
	c.mu.Unlock()
}

// SendServerMessage enqueues a server frame for ReadMessage.
func (c *MockConn) SendServerMessage(msg protocol.ServerMessage) {
	c.inCh <- mockReadItem{msg: msg}
}

// FailRead enqueues a terminal read error for ReadMessage.
func (c *MockConn) FailRead(err error) {
	c.inCh <- mockReadItem{err: err}
}

// ReadMessage implements transport.Conn.
func (c *MockConn) ReadMessage(ctx context.Context) (protocol.ServerMessage, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.closedCh:
		return nil, ErrMockConnClosed
	case item := <-c.inCh:
		if item.err != nil {
			return nil, item.err
		}
		return item.msg, nil
	}
}

// WriteMessage implements transport.Conn.
func (c *MockConn) WriteMessage(ctx context.Context, msg protocol.ClientMessage) error {
	select {
	case c.WriteEnteredCh <- msg:
	default:
	}

	if c.IgnoreCtxBlockedWrite.Load() {
		<-c.closedCh
		return ErrMockConnClosed
	}

	c.mu.Lock()
	hook := c.writeHook
	c.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, msg); err != nil {
			return err
		}
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closedCh:
		return ErrMockConnClosed
	default:
	}

	c.mu.Lock()
	c.sent = append(c.sent, msg)
	c.mu.Unlock()

	select {
	case c.sentNotify <- struct{}{}:
	default:
	}
	return nil
}

// CloseNow implements transport.Conn idempotently and unblocks all waiting readers/writers.
func (c *MockConn) CloseNow() error {
	c.closedCnt.Add(1)
	c.closeOnce.Do(func() {
		close(c.closedCh)
	})
	return nil
}

// ClosedCount returns how many times CloseNow was invoked.
func (c *MockConn) ClosedCount() int64 {
	return c.closedCnt.Load()
}

// IsClosed reports whether CloseNow has been invoked at least once.
func (c *MockConn) IsClosed() bool {
	return c.closedCnt.Load() > 0
}

// SentMessages returns a snapshot of successfully written outbound frames.
func (c *MockConn) SentMessages() []protocol.ClientMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]protocol.ClientMessage, len(c.sent))
	copy(out, c.sent)
	return out
}

// WaitSentAtLeast blocks cleanly (without mutex contention or sleeps) until at least n frames are sent.
func (c *MockConn) WaitSentAtLeast(ctx context.Context, n int) ([]protocol.ClientMessage, error) {
	for {
		got := c.SentMessages()
		if len(got) >= n {
			return got, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.closedCh:
			// Check one final time in case messages landed concurrently with close.
			got = c.SentMessages()
			if len(got) >= n {
				return got, nil
			}
			return nil, ErrMockConnClosed
		case <-c.sentNotify:
		}
	}
}
