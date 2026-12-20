package actor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type fakeNames struct {
	mu      sync.Mutex
	bind    map[string]ActorRef
	changed chan struct{}
}

func newFakeNames() *fakeNames {
	return &fakeNames{bind: make(map[string]ActorRef), changed: make(chan struct{})}
}

func (f *fakeNames) notifyLocked() {
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *fakeNames) Resolve(name string) (ActorRef, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ref, ok := f.bind[name]
	return ref, ok
}

func (f *fakeNames) Changed() <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.changed
}

func (f *fakeNames) BindLocal(name string, ref ActorRef, _ string) {
	f.mu.Lock()
	f.bind[name] = ref
	f.notifyLocked()
	f.mu.Unlock()
}

func (f *fakeNames) UnbindLocal(name string, ref ActorRef) {
	f.mu.Lock()
	if cur, ok := f.bind[name]; ok && cur == ref {
		delete(f.bind, name)
		f.notifyLocked()
	}
	f.mu.Unlock()
}

func newTestRuntime() *Runtime {
	rt := NewRuntime(7, 1042, "node-a", nil, NoopMetrics{})
	rt.SetNameRegistry(newFakeNames())
	return rt
}

func startTestActor(t *testing.T, rt *Runtime, name, typ string, handler Handler) ActorRef {
	t.Helper()
	id := rt.NextActorID()
	mb := rt.NewMailbox(typ, rt.Epoch())
	rt.RegisterLocal(id, name, typ, mb, StateStarting)
	rt.SetLocalState(id, StateRunning)
	ctx, cancel := context.WithCancel(context.Background())
	loop := &Loop{
		ActorID:   id,
		ActorType: typ,
		NodeID:    rt.NodeID(),
		Mailbox:   mb,
		Handler:   handler,
		Metrics:   NoopMetrics{},
		Reply:     rt.SendReply,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = loop.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		mb.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Errorf("actor %s loop did not stop", name)
		}
	})
	return rt.LocalRef(id)
}

func TestTellLocalFastPathAndNumericRefs(t *testing.T) {
	rt := newTestRuntime()
	id := rt.NextActorID()
	mb := rt.NewMailbox("sink", rt.Epoch())
	rt.RegisterLocal(id, "sink", "sink", mb, StateStarting)
	rt.SetLocalState(id, StateRunning)
	ref := rt.LocalRef(id)
	if ref.Realm != 7 || ref.Node != 1042 || ref.ActorID != id {
		t.Fatalf("ref = %v", ref)
	}
	defer mb.Close()

	const n = 5000
	for i := 0; i < n; i++ {
		Tell(rt.NameTarget("sink"), wrapperspb.String("x"))
	}
	if got := mb.Depth(); got != n {
		t.Fatalf("depth = %d, want %d", got, n)
	}
	bound, ok := rt.ResolveName("sink")
	if !ok || bound != ref {
		t.Fatalf("name bind = %v, %v; want %v", bound, ok, ref)
	}

	// A restarted actor gets a new monotonic ActorID; the old ref stays dead
	// and the local name resolves to the new ref.
	newID := rt.NextActorID()
	newMB := rt.NewMailbox("sink", rt.Epoch())
	defer newMB.Close()
	rt.RegisterLocal(newID, "sink", "sink", newMB, StateStarting)
	rt.SetLocalState(newID, StateRunning)
	rt.RemoveLocal(id, "panic")
	mb.Close()
	Tell(rt.Target(ref), wrapperspb.String("old"))
	if newMB.Depth() != 0 {
		t.Fatalf("old ref delivered to new mailbox")
	}
	Tell(rt.NameTarget("sink"), wrapperspb.String("new"))
	if newMB.Depth() != 1 {
		t.Fatalf("name target depth = %d, want 1", newMB.Depth())
	}
}

func TestActorCanBindMultipleWellKnownNames(t *testing.T) {
	rt := newTestRuntime()
	ref := startTestActor(t, rt, "worker-0", "worker", HandlerFunc(func(context.Context, *Message) (proto.Message, error) {
		return nil, nil
	}))
	if !rt.BindName(ref.ActorID, "workers") || !rt.BindName(ref.ActorID, "pool-primary") {
		t.Fatal("BindName failed")
	}
	for _, name := range []string{"worker-0", "workers", "pool-primary"} {
		got, ok := rt.ResolveName(name)
		if !ok || got != ref {
			t.Fatalf("name %q resolved to %v, %v; want %v", name, got, ok, ref)
		}
	}
	if !rt.UnbindName(ref.ActorID, "workers") {
		t.Fatal("UnbindName failed")
	}
	if _, ok := rt.ResolveName("workers"); ok {
		t.Fatal("unbound name still present")
	}
	if got, ok := rt.ResolveName("worker-0"); !ok || got != ref {
		t.Fatal("unbinding one alias removed another name")
	}
	rt.RemoveLocal(ref.ActorID, "shutdown")
	for _, name := range []string{"worker-0", "pool-primary"} {
		if _, ok := rt.ResolveName(name); ok {
			t.Fatalf("name %q still bound after actor removal", name)
		}
	}
}

func TestAskResponseAndTimeout(t *testing.T) {
	rt := newTestRuntime()
	release := make(chan struct{})
	handled := make(chan struct{})
	handler := HandlerFunc(func(_ context.Context, msg *Message) (proto.Message, error) {
		val := msg.Payload.(*wrapperspb.StringValue).GetValue()
		switch val {
		case "echo":
			return wrapperspb.String("pong"), nil
		case "slow":
			<-release
			close(handled)
			return wrapperspb.String("late"), nil
		default:
			return nil, nil
		}
	})
	startTestActor(t, rt, "echo", "echo", handler)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	resp, err := Ask(ctx, rt.NameTarget("echo"), wrapperspb.String("echo"))
	cancel()
	if err != nil {
		t.Fatalf("Ask echo: %v", err)
	}
	if got := resp.(*wrapperspb.StringValue).GetValue(); got != "pong" {
		t.Fatalf("response = %q, want pong", got)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	_, err = Ask(ctx, rt.NameTarget("echo"), wrapperspb.String("slow"))
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ask slow err = %v, want deadline exceeded", err)
	}
	close(release)
	select {
	case <-handled:
	case <-time.After(time.Second):
		t.Fatal("handler did not finish")
	}
	deadline := time.Now().Add(time.Second)
	for {
		rt.pendingMu.Lock()
		n := len(rt.pending)
		rt.pendingMu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d pending Ask entries leaked", n)
		}
		time.Sleep(time.Millisecond)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	_, err = Ask(ctx, rt.NameTarget("missing"), wrapperspb.String("x"))
	cancel()
	if err == nil {
		t.Fatal("Ask for unbound name succeeded")
	}
}

func TestMonitorDeliversDownAndStopsWithIncarnation(t *testing.T) {
	rt := NewRuntime(7, 1042, "node-a", nil, NoopMetrics{})
	observerID := rt.NextActorID()
	targetID := rt.NextActorID()
	observerMB := rt.NewMailbox("observer", rt.Epoch())
	targetMB := rt.NewMailbox("target", rt.Epoch())
	rt.RegisterLocal(observerID, "observer", "observer", observerMB, StateRunning)
	rt.RegisterLocal(targetID, "target", "target", targetMB, StateRunning)
	defer observerMB.Close()
	defer targetMB.Close()

	ref, ok := rt.Monitor(observerID, targetID)
	if !ok {
		t.Fatal("Monitor returned false")
	}
	targetRef := rt.LocalRef(targetID)
	rt.RemoveLocal(targetID, "panic")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	msg, err := observerMB.Dequeue(ctx)
	cancel()
	if err != nil {
		t.Fatalf("observer did not receive DOWN: %v", err)
	}
	down, ok := msg.Payload.(*MonitorDown)
	if !ok || down.Ref != ref || down.Target != targetRef || down.Reason != "panic" {
		t.Fatalf("DOWN = %#v", msg.Payload)
	}

	id2 := rt.NextActorID()
	mb2 := rt.NewMailbox("t2", rt.Epoch())
	rt.RegisterLocal(id2, "t2", "t2", mb2, StateRunning)
	m2, _ := rt.Monitor(observerID, id2)
	if !rt.Demonitor(m2) {
		t.Fatal("Demonitor returned false")
	}
	rt.RemoveLocal(id2, "shutdown")
	if observerMB.Depth() != 0 {
		t.Fatalf("demonitored actor delivered DOWN")
	}
	id3 := rt.NextActorID()
	mb3 := rt.NewMailbox("t3", rt.Epoch())
	rt.RegisterLocal(id3, "t3", "t3", mb3, StateRunning)
	_, _ = rt.Monitor(observerID, id3)
	rt.RemoveLocal(observerID, "shutdown")
	rt.RemoveLocal(id3, "shutdown")
	rt.monMu.Lock()
	left := len(rt.monitors)
	rt.monMu.Unlock()
	if left != 0 {
		t.Fatalf("%d monitors leaked", left)
	}
}

func TestLoopRecoversPanicAndReturnsCrash(t *testing.T) {
	rt := NewRuntime(7, 1042, "node-a", nil, NoopMetrics{})
	id := rt.NextActorID()
	mb := rt.NewMailbox("boom", rt.Epoch())
	rt.RegisterLocal(id, "boom", "boom", mb, StateRunning)
	defer mb.Close()

	crashes := make(chan *Crash, 1)
	go func() {
		loop := &Loop{
			ActorID:   id,
			ActorType: "boom",
			NodeID:    rt.NodeID(),
			Mailbox:   mb,
			Handler: HandlerFunc(func(context.Context, *Message) (proto.Message, error) {
				panic("injected failure")
			}),
			Metrics: NoopMetrics{},
		}
		crashes <- loop.Run(context.Background())
	}()
	Tell(rt.NameTarget("boom"), wrapperspb.String("go"))
	// No name registry is installed in this runtime; use the fixed target.
	Tell(rt.Target(rt.LocalRef(id)), wrapperspb.String("go"))
	select {
	case crash := <-crashes:
		if crash == nil || crash.ActorID != id || crash.Reason != "panic" {
			t.Fatalf("crash = %+v", crash)
		}
	case <-time.After(time.Second):
		t.Fatal("panic did not terminate the loop")
	}
}
