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
	// queued messages have been consumed.
	ErrDrained = errors.New("actor: mailbox drained")
)

// Mailbox is an unbounded FIFO mailbox with Erlang-like selective receive
// state. Messages are not removed until Consume is called. Calling Next again
// without consuming the previous candidate leaves it in its original position
// (an implicit save) and advances the current receive cursor. A consume or
// receive timeout resets the cursor to the beginning so older saved messages
// are reconsidered before newer ones.
type Mailbox struct {
	mu sync.Mutex

	queue      []*Message
	cursor     int
	current    *Message
	currentIdx int

	accepting bool
	drained   bool
	closed    bool
	notify    chan struct{}
	onDepth   func(delta int)
}

func NewMailbox(_ uint64, onDepth func(delta int)) *Mailbox {
	return &Mailbox{
		accepting:  true,
		currentIdx: -1,
		notify:     make(chan struct{}, 1),
		onDepth:    onDepth,
	}
}

// Deliver appends msg to this mailbox incarnation. The result is internal to
// the runtime; Tell never exposes it to the sender.
func (m *Mailbox) Deliver(msg *Message) bool {
	if msg == nil {
		return false
	}
	m.mu.Lock()
	if m.closed || !m.accepting {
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

// Next returns the next candidate message without removing it. If the
// previously returned message was not consumed, it remains saved in place and
// this call continues after it. If the mailbox has no new candidate, Next waits
// for a delivery or until ctx is done; on timeout/cancel the receive cursor is
// reset to the beginning while saved messages remain queued.
func (m *Mailbox) Next(ctx context.Context) (*Message, error) {
	for {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, ErrClosed
		}
		// A new Next implicitly saves any unconfirmed previous candidate.
		m.current = nil
		m.currentIdx = -1
		if m.cursor < len(m.queue) {
			idx := m.cursor
			msg := m.queue[idx]
			m.current = msg
			m.currentIdx = idx
			m.cursor = idx + 1
			m.mu.Unlock()
			return msg, nil
		}
		if m.drained {
			if len(m.queue) == 0 {
				m.mu.Unlock()
				return nil, ErrDrained
			}
			// No new tail messages will arrive; revisit saved messages from
			// the beginning so the actor can finish draining.
			m.cursor = 0
			m.mu.Unlock()
			continue
		}
		m.mu.Unlock()

		select {
		case <-m.notify:
		case <-ctx.Done():
			m.mu.Lock()
			m.cursor = 0
			m.current = nil
			m.currentIdx = -1
			m.mu.Unlock()
			return nil, ctx.Err()
		}
	}
}

// TryNext is the non-blocking "after 0" receive. It implicitly saves the
// previous unconfirmed candidate; if no next candidate exists, it resets the
// receive cursor to the beginning.
func (m *Mailbox) TryNext() (*Message, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, false
	}
	m.current = nil
	m.currentIdx = -1
	if m.cursor < len(m.queue) {
		idx := m.cursor
		msg := m.queue[idx]
		m.current = msg
		m.currentIdx = idx
		m.cursor = idx + 1
		return msg, true
	}
	m.cursor = 0
	return nil, false
}

// Consume removes the current candidate from the mailbox, resetting the
// receive cursor so older saved messages are reconsidered before newer ones.
func (m *Mailbox) Consume(msg *Message) bool {
	m.mu.Lock()
	if m.closed || m.current == nil || msg == nil || msg != m.current {
		m.mu.Unlock()
		return false
	}
	idx := m.currentIdx
	copy(m.queue[idx:], m.queue[idx+1:])
	m.queue[len(m.queue)-1] = nil
	m.queue = m.queue[:len(m.queue)-1]
	m.current = nil
	m.currentIdx = -1
	m.cursor = 0
	m.mu.Unlock()
	m.depthChanged(-1)
	return true
}

func (m *Mailbox) Depth() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.queue)
}

// BeginDrain stops accepting deliveries. Messages already queued are still
// available to the actor loop.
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
	remaining := len(m.queue)
	m.closed = true
	m.accepting = false
	m.queue = nil
	m.cursor = 0
	m.current = nil
	m.currentIdx = -1
	m.mu.Unlock()
	m.depthChanged(-remaining)
	m.wake()
}
