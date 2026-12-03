package convex

import (
	"context"
	"sync"
)

// mailbox is a latest-value coalescing single-consumer/producer handoff box.
type mailbox[T any] struct {
	mu       sync.Mutex
	latest   T
	hasValue bool
	closed   bool
	closeErr error
	notify   chan struct{}
	done     chan struct{}
}

func newMailbox[T any]() *mailbox[T] {
	return &mailbox[T]{
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
}

func (m *mailbox[T]) Publish(v T) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.latest = v
	m.hasValue = true
	m.mu.Unlock()

	select {
	case m.notify <- struct{}{}:
	default:
	}
}

func (m *mailbox[T]) Close(err error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	var zero T
	m.latest = zero
	m.hasValue = false
	m.closed = true
	m.closeErr = err
	close(m.done)
	m.mu.Unlock()
}

func (m *mailbox[T]) Next(ctx context.Context) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}

	for {
		m.mu.Lock()
		if m.closed {
			err := m.closeErr
			m.mu.Unlock()
			return zero, err
		}
		if m.hasValue {
			v := m.latest
			m.latest = zero
			m.hasValue = false
			m.mu.Unlock()
			return v, nil
		}
		m.mu.Unlock()

		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-m.done:
			m.mu.Lock()
			err := m.closeErr
			m.mu.Unlock()
			return zero, err
		case <-m.notify:
		}
	}
}
