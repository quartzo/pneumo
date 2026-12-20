package actor

import (
	"context"
	"fmt"
	"runtime/debug"
	"time"

	"google.golang.org/protobuf/proto"
)

// Crash describes a recovered panic that ended an actor loop.
type Crash struct {
	ActorID   ActorID
	ActorType string
	Epoch     uint64
	Reason    string
	Err       error
	Stack     []byte
}

func (c *Crash) Error() string {
	return fmt.Sprintf("actor %d (node epoch %d) crashed: %v", c.ActorID, c.Epoch, c.Err)
}

// Loop is the single goroutine that owns an actor incarnation. It consumes its
// mailbox sequentially. A panic inside the handler is recovered here and
// returned as a Crash; the Tower, not the loop, decides how to restart.
type Loop struct {
	ActorID   ActorID
	ActorType string
	NodeID    string
	Mailbox   *Mailbox
	Handler   Handler
	Metrics   Metrics
	Reply     func(req *Message, resp proto.Message)
}

func (l *Loop) Run(ctx context.Context) *Crash {
	metrics := l.Metrics
	if metrics == nil {
		metrics = NoopMetrics{}
	}
	for {
		msg, err := l.Mailbox.Dequeue(ctx)
		if err != nil {
			return nil
		}
		start := time.Now()
		crash := l.process(ctx, msg)
		metrics.MessageProcessed(l.NodeID, l.ActorType, msg.Type, time.Since(start))
		if crash != nil {
			crash.ActorID = l.ActorID
			crash.ActorType = l.ActorType
			crash.Epoch = l.Mailbox.Epoch()
			if crash.Reason == "" {
				crash.Reason = "panic"
			}
			return crash
		}
	}
}

func (l *Loop) process(ctx context.Context, msg *Message) (crash *Crash) {
	defer func() {
		if rec := recover(); rec != nil {
			crash = &Crash{Reason: "panic", Err: fmt.Errorf("%v", rec), Stack: debug.Stack()}
		}
	}()

	handlerCtx := WithSender(ctx, msg.SenderID)
	resp, err := l.Handler.Handle(handlerCtx, msg)
	if err != nil {
		// A handler error is an application result, not a crash: no reply is
		// sent and an Ask caller observes only its own timeout.
		return nil
	}
	if resp != nil && msg.CorrelationID != "" && msg.ReplyTo != 0 && l.Reply != nil {
		l.Reply(msg, resp)
	}
	return nil
}
