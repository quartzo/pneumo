package actor

import (
	"context"
	"errors"
	"sync"
)

var (
	// ErrClosed means the mailbox was discarded (crash or forced shutdown) and
	// its queued messages were dropped.
	ErrClosed = errors.New("actor: mailbox closed")
	// ErrDrained means the mailbox is not accepting new deliveries and all
	// previously queued messages were processed.
	ErrDrained = errors.New("actor: mailbox drained")
)

// Mailbox is an unbounded FIFO queue. It has no capacity and no rejection
// policy: a delivery is appended immediately or silently dropped because the
// mailbox is draining, closed, or belongs to another Epoch.
type Mailbox struct {
	epoch uint64

	mu        sync.Mutex
	queue     []*Message
	head      int
	accepting bool
	drained   bool
	closed    bool
	notify    chan struct{}
	onDepth   func(delta int)
}

func NewMailbox(epoch uint64, onDepth func(delta int)) *Mailbox {
	return &Mailbox{
		epoch:     epoch,
		accepting: true,
		notify:    make(chan struct{}, 1),
		onDepth:   onDepth,
	}
}

func (m *Mailbox) Epoch() uint64 { return m.epoch }

// Deliver appends msg if it targets this incarnation. The result is internal
// to the runtime; Tell never exposes it to the sender.
func (m *Mailbox) Deliver(msg *Message) bool {
	if msg == nil {
		return false
	}
	m.mu.Lock()
	if m.closed || !m.accepting || msg.TargetEpoch != m.epoch {
		m.mu.Unlock()
		return false
	}
	m.queue = append(m.queue, msg)
	m.mu.Unlock()
	m.depthChanged(1)
	m.wake()
	return true
}

func (m *Mailbox) wake() {
	select {
	case m.notify <- struct{}{}:
	default:
	}
}

func (m *Mailbox) depthChanged(delta int) {
	if delta != 0 && m.onDepth != nil {
		m.onDepth(delta)
	}
}

func (m *Mailbox) Dequeue(ctx context.Context) (*Message, error) {
	for {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, ErrClosed
		}
		if m.head < len(m.queue) {
			msg := m.queue[m.head]
			m.queue[m.head] = nil
			m.head++
			m.compactLocked()
			m.mu.Unlock()
			m.depthChanged(-1)
			return msg, nil
		}
		if m.drained {
			m.mu.Unlock()
			return nil, ErrDrained
		}
		m.mu.Unlock()

		select {
		case <-m.notify:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (m *Mailbox) compactLocked() {
	if m.head == len(m.queue) {
		m.queue = nil
		m.head = 0
		return
	}
	if m.head > 1024 && m.head*2 >= len(m.queue) {
		n := copy(m.queue, m.queue[m.head:])
		clear(m.queue[n:])
		m.queue = m.queue[:n]
		m.head = 0
	}
}

func (m *Mailbox) Depth() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.queue) - m.head
}

// BeginDrain stops accepting deliveries. Messages already queued are still
// consumed by the actor loop.
func (m *Mailbox) BeginDrain() {
	m.mu.Lock()
	if !m.closed && !m.drained {
		m.accepting = false
		m.drained = true
	}
	m.mu.Unlock()
	m.wake()
}

// Close discards the mailbox and all messages that were still queued.
func (m *Mailbox) Close() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	remaining := len(m.queue) - m.head
	m.closed = true
	m.accepting = false
	m.queue = nil
	m.head = 0
	m.mu.Unlock()
	m.depthChanged(-remaining)
	m.wake()
}
