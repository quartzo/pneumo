package actor

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestMailboxUnboundedFIFOWithoutConsumer(t *testing.T) {
	var depth int64
	mb := NewMailbox(0, func(delta int) { atomic.AddInt64(&depth, int64(delta)) })
	const n = 20000

	for i := 0; i < n; i++ {
		if !mb.Deliver(&Message{Payload: "test.Message"}) {
			t.Fatalf("delivery %d was not enqueued", i)
		}
	}
	if got := mb.Depth(); got != n {
		t.Fatalf("depth = %d, want %d", got, n)
	}
	if got := atomic.LoadInt64(&depth); got != n {
		t.Fatalf("depth delta sum = %d, want %d", got, n)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for i := 0; i < n; i++ {
		msg, err := mb.Dequeue(ctx)
		if err != nil {
			t.Fatalf("dequeue %d: %v", i, err)
		}
		if msg.Payload != "test.Message" {
			t.Fatalf("message %d payload = %q", i, msg.Payload)
		}
	}
	if got := mb.Depth(); got != 0 {
		t.Fatalf("final depth = %d, want 0", got)
	}
}

func TestMailboxDrainAndClose(t *testing.T) {
	mb := NewMailbox(0, nil)
	for i := 0; i < 3; i++ {
		if !mb.Deliver(&Message{Payload: fmt.Sprint(i)}) {
			t.Fatalf("delivery %d failed", i)
		}
	}
	mb.BeginDrain()
	if mb.Deliver(&Message{Payload: "late"}) {
		t.Fatal("delivery accepted after BeginDrain")
	}
	for i := 0; i < 3; i++ {
		msg, err := mb.Dequeue(context.Background())
		if err != nil || msg.Payload != fmt.Sprint(i) {
			t.Fatalf("drain dequeue %d = %+v, %v", i, msg, err)
		}
	}
	if _, err := mb.Dequeue(context.Background()); !errors.Is(err, ErrDrained) {
		t.Fatalf("after drain err = %v, want ErrDrained", err)
	}

	other := NewMailbox(0, nil)
	_ = other.Deliver(&Message{})
	_ = other.Deliver(&Message{})
	other.Close()
	if got := other.Depth(); got != 0 {
		t.Fatalf("closed mailbox depth = %d, want 0", got)
	}
	if _, err := other.Dequeue(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("after close err = %v, want ErrClosed", err)
	}
}

func TestMailboxDequeueHonorsContext(t *testing.T) {
	mb := NewMailbox(0, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := mb.Dequeue(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("dequeue err = %v, want deadline exceeded", err)
	}
}
