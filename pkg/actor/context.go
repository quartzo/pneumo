package actor

import (
	"context"
	"time"
)

// ActorContext is passed to an actor behavior loop. The actor owns the loop and
// chooses which messages to consume; messages not consumed before the next
// Next call remain in the mailbox as saved prefix.
type ActorContext struct {
	rt        *Runtime
	self      ActorRef
	mailbox   *Mailbox
	metrics   Metrics
	nodeID    string
	actorType string

	currentSince time.Time
}

func (ac *ActorContext) Self() ActorRef { return ac.self }

// Next returns the next candidate message without removing it. Call Consume
// after handling it; if Next is called again without consuming, the previous
// message stays saved in its original position.
func (ac *ActorContext) Next(ctx context.Context) (*Message, error) {
	msg, err := ac.mailbox.Next(ctx)
	if err == nil {
		ac.currentSince = time.Now()
	}
	return msg, err
}

// TryNext is the non-blocking "after 0" receive variant.
func (ac *ActorContext) TryNext() (*Message, bool) {
	msg, ok := ac.mailbox.TryNext()
	if ok {
		ac.currentSince = time.Now()
	}
	return msg, ok
}

// Consume removes the current candidate from the mailbox. Without Consume the
// message remains available for a later receive (implicit save).
func (ac *ActorContext) Consume(msg *Message) bool {
	if !ac.mailbox.Consume(msg) {
		return false
	}
	if ac.metrics != nil && !ac.currentSince.IsZero() {
		ac.metrics.MessageProcessed(ac.nodeID, ac.actorType, time.Since(ac.currentSince))
		ac.currentSince = time.Time{}
	}
	return true
}
