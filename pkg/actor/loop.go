package actor

import (
	"context"
	"fmt"
	"runtime/debug"
)

// Crash describes a recovered panic or abnormal behavior exit that ended an
// actor loop.
type Crash struct {
	ActorID   ActorID
	ActorType string
	Reason    string
	Err       error
	Stack     []byte
}

func (c *Crash) Error() string {
	return fmt.Sprintf("actor %d crashed: %v", c.ActorID, c.Err)
}

// Loop is the single goroutine that owns one actor incarnation. It runs the
// actor behavior loop and returns a Crash for panics/errors; the Tower, not the
// loop, decides how to restart.
type Loop struct {
	ActorID   ActorID
	ActorType string
	NodeID    string
	Mailbox   *Mailbox
	Runtime   *Runtime
	Self      ActorRef
	Behavior  func(ctx context.Context, ac *ActorContext) error
	Metrics   Metrics
}

func (l *Loop) Run(ctx context.Context) (crash *Crash) {
	metrics := l.Metrics
	if metrics == nil {
		metrics = NoopMetrics{}
	}
	ac := &ActorContext{
		rt:        l.Runtime,
		mailbox:   l.Mailbox,
		metrics:   metrics,
		nodeID:    l.NodeID,
		actorType: l.ActorType,
	}
	switch {
	case l.Runtime != nil:
		ac.self = l.Runtime.LocalRef(l.ActorID)
	case !l.Self.IsZero():
		ac.self = l.Self
	}
	if l.Behavior == nil {
		return &Crash{ActorID: l.ActorID, ActorType: l.ActorType, Reason: "no_run", Err: fmt.Errorf("actor: behavior Run is nil")}
	}
	defer func() {
		if rec := recover(); rec != nil {
			crash = &Crash{Reason: "panic", Err: fmt.Errorf("%v", rec), Stack: debug.Stack()}
		}
		if crash != nil {
			crash.ActorID = l.ActorID
			crash.ActorType = l.ActorType
			if crash.Reason == "" {
				crash.Reason = "panic"
			}
		}
	}()
	if err := l.Behavior(ctx, ac); err != nil && ctx.Err() == nil {
		return &Crash{Reason: "error", Err: err}
	}
	return nil
}
