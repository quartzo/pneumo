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
		msg, err := mb.Next(ctx)
		if err != nil {
			t.Fatalf("next %d: %v", i, err)
		}
		if !mb.Consume(msg) {
			t.Fatalf("consume %d failed", i)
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
		msg, err := mb.Next(context.Background())
		if err != nil || msg.Payload != fmt.Sprint(i) {
			t.Fatalf("drain next %d = %+v, %v", i, msg, err)
		}
		mb.Consume(msg)
	}
	if _, err := mb.Next(context.Background()); !errors.Is(err, ErrDrained) {
		t.Fatalf("after drain err = %v, want ErrDrained", err)
	}

	other := NewMailbox(0, nil)
	_ = other.Deliver(&Message{})
	_ = other.Deliver(&Message{})
	other.Close()
	if got := other.Depth(); got != 0 {
		t.Fatalf("closed mailbox depth = %d, want 0", got)
	}
	if _, err := other.Next(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("after close err = %v, want ErrClosed", err)
	}
}

func TestMailboxNextHonorsContextAndResetsSave(t *testing.T) {
	mb := NewMailbox(0, nil)
	_ = mb.Deliver(&Message{Payload: "saved"})
	msg, err := mb.Next(context.Background())
	if err != nil || msg.Payload != "saved" {
		t.Fatalf("first next = %+v, %v", msg, err)
	}
	// Do not consume. Waiting at the end of the queue times out and resets
	// the receive cursor to the beginning.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := mb.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("next err = %v, want deadline exceeded", err)
	}
	msg, err = mb.Next(context.Background())
	if err != nil || msg.Payload != "saved" {
		t.Fatalf("saved message not reconsidered: %+v, %v", msg, err)
	}
}

func TestMailboxImplicitSaveAndConsumeResetsCursor(t *testing.T) {
	mb := NewMailbox(0, nil)
	for _, value := range []string{"m1", "m2", "m3"} {
		_ = mb.Deliver(&Message{Payload: value})
	}
	m1, err := mb.Next(context.Background())
	if err != nil || m1.Payload != "m1" {
		t.Fatalf("next m1 = %+v, %v", m1, err)
	}
	// Calling Next without Consume leaves m1 saved and returns m2.
	m2, err := mb.Next(context.Background())
	if err != nil || m2.Payload != "m2" {
		t.Fatalf("next m2 = %+v, %v", m2, err)
	}
	if mb.Consume(m1) {
		t.Fatal("Consume accepted a saved (non-current) message")
	}
	if !mb.Consume(m2) {
		t.Fatal("Consume(m2) failed")
	}
	// Consume resets the receive cursor: m1 is reconsidered before m3.
	again, err := mb.Next(context.Background())
	if err != nil || again.Payload != "m1" {
		t.Fatalf("next saved m1 = %+v, %v", again, err)
	}
	if !mb.Consume(again) {
		t.Fatal("Consume m1 failed")
	}
	m3, err := mb.Next(context.Background())
	if err != nil || m3.Payload != "m3" {
		t.Fatalf("next m3 = %+v, %v", m3, err)
	}
	if !mb.Consume(m3) {
		t.Fatal("Consume m3 failed")
	}
	if got := mb.Depth(); got != 0 {
		t.Fatalf("depth = %d, want 0", got)
	}
}

func TestMailboxTryNextAfterZeroResetsCursor(t *testing.T) {
	mb := NewMailbox(0, nil)
	_ = mb.Deliver(&Message{Payload: "m1"})
	_ = mb.Deliver(&Message{Payload: "m2"})
	m1, err := mb.Next(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	m2, ok := mb.TryNext()
	if !ok || m2.Payload != "m2" {
		t.Fatalf("TryNext = %+v, %v", m2, ok)
	}
	if _, ok := mb.TryNext(); ok {
		t.Fatal("TryNext returned a message at end of queue")
	}
	// after-0 timeout reset the cursor; m1 is first again (m1 was unconfirmed).
	first, err := mb.Next(context.Background())
	if err != nil || first.Payload != "m1" || first != m1 {
		t.Fatalf("Next after TryNext = %+v, %v; want m1", first, err)
	}
}

func TestMailboxNextWakesOnConcurrentDelivery(t *testing.T) {
	mb := NewMailbox(0, nil)
	done := make(chan *Message, 1)
	go func() {
		msg, err := mb.Next(context.Background())
		if err == nil {
			done <- msg
		}
	}()
	time.Sleep(10 * time.Millisecond)
	_ = mb.Deliver(&Message{Payload: "late"})
	select {
	case msg := <-done:
		if msg.Payload != "late" {
			t.Fatalf("payload = %v", msg.Payload)
		}
		mb.Consume(msg)
	case <-time.After(time.Second):
		t.Fatal("Next did not wake on delivery")
	}
}
