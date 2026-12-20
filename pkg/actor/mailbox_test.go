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
	mb := NewMailbox(7, func(delta int) { atomic.AddInt64(&depth, int64(delta)) })
	const n = 20000

	for i := 0; i < n; i++ {
		ok := mb.Deliver(&Message{
			TargetActorID: 1,
			TargetEpoch:   7,
			Type:          "test.Message",
			Payload:       nil,
		})
		if !ok {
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
		if msg.TargetEpoch != 7 {
			t.Fatalf("message %d epoch = %d", i, msg.TargetEpoch)
		}
	}
	if got := mb.Depth(); got != 0 {
		t.Fatalf("final depth = %d, want 0", got)
	}
	if got := atomic.LoadInt64(&depth); got != 0 {
		t.Fatalf("final depth delta sum = %d, want 0", got)
	}
}

func TestMailboxDropsWrongEpochSilently(t *testing.T) {
	mb := NewMailbox(42, nil)
	if mb.Deliver(&Message{TargetEpoch: 41}) {
		t.Fatal("stale epoch delivery was accepted")
	}
	if mb.Deliver(&Message{TargetEpoch: 43}) {
		t.Fatal("future epoch delivery was accepted")
	}
	if got := mb.Depth(); got != 0 {
		t.Fatalf("depth = %d, want 0", got)
	}
	if !mb.Deliver(&Message{TargetEpoch: 42, Type: "ok"}) {
		t.Fatal("current epoch delivery was not accepted")
	}
	msg, err := mb.Dequeue(context.Background())
	if err != nil || msg.Type != "ok" {
		t.Fatalf("dequeue = %+v, %v", msg, err)
	}
}

func TestMailboxDrainAndClose(t *testing.T) {
	mb := NewMailbox(1, nil)
	for i := 0; i < 3; i++ {
		if !mb.Deliver(&Message{TargetEpoch: 1, Type: fmt.Sprint(i)}) {
			t.Fatalf("delivery %d failed", i)
		}
	}
	mb.BeginDrain()
	if mb.Deliver(&Message{TargetEpoch: 1, Type: "late"}) {
		t.Fatal("delivery accepted after BeginDrain")
	}
	for i := 0; i < 3; i++ {
		msg, err := mb.Dequeue(context.Background())
		if err != nil || msg.Type != fmt.Sprint(i) {
			t.Fatalf("drain dequeue %d = %+v, %v", i, msg, err)
		}
	}
	if _, err := mb.Dequeue(context.Background()); !errors.Is(err, ErrDrained) {
		t.Fatalf("after drain err = %v, want ErrDrained", err)
	}

	other := NewMailbox(2, nil)
	_ = other.Deliver(&Message{TargetEpoch: 2})
	_ = other.Deliver(&Message{TargetEpoch: 2})
	other.Close()
	if got := other.Depth(); got != 0 {
		t.Fatalf("closed mailbox depth = %d, want 0", got)
	}
	if _, err := other.Dequeue(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("after close err = %v, want ErrClosed", err)
	}
}

func TestMailboxDequeueHonorsContext(t *testing.T) {
	mb := NewMailbox(1, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := mb.Dequeue(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("dequeue err = %v, want deadline exceeded", err)
	}
}
