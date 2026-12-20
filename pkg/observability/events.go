package observability

import (
	"sync"

	towerpb "pneumo/pkg/pb/tower"
)

type subscriber struct {
	ch chan *towerpb.TowerEvent
}

// EventBus fans Tower lifecycle events out to subscribers. Publishing never
// blocks on a subscriber: an event is dropped for subscribers whose buffer is
// full, while metrics and supervision are unaffected.
type EventBus struct {
	mu     sync.Mutex
	next   uint64
	subs   map[uint64]*subscriber
	closed bool
}

func NewEventBus() *EventBus {
	return &EventBus{subs: make(map[uint64]*subscriber)}
}

func (b *EventBus) Subscribe(buffer int) (uint64, <-chan *towerpb.TowerEvent) {
	if buffer <= 0 {
		buffer = 16
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		ch := make(chan *towerpb.TowerEvent)
		close(ch)
		return 0, ch
	}
	b.next++
	sub := &subscriber{ch: make(chan *towerpb.TowerEvent, buffer)}
	b.subs[b.next] = sub
	return b.next, sub.ch
}

func (b *EventBus) Unsubscribe(id uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sub, ok := b.subs[id]; ok {
		delete(b.subs, id)
		close(sub.ch)
	}
}

func (b *EventBus) Publish(ev *towerpb.TowerEvent) {
	if ev == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	for _, sub := range b.subs {
		select {
		case sub.ch <- ev:
		default:
		}
	}
}

func (b *EventBus) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	for id, sub := range b.subs {
		delete(b.subs, id)
		close(sub.ch)
	}
}
