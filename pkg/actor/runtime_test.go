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

// fakeNames is an in-test implementation of the registry actor contract. The
// real implementation lives in pkg/registry and is an actor itself.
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

func (f *fakeNames) BindLocal(name string, ref ActorRef, _ string)  { f.bindName(name, ref) }
func (f *fakeNames) BindRemote(name string, ref ActorRef, _ string) { f.bindName(name, ref) }
func (f *fakeNames) bindName(name string, ref ActorRef) {
	f.mu.Lock()
	f.bind[name] = ref
	f.notifyLocked()
	f.mu.Unlock()
}

func (f *fakeNames) UnbindLocal(name string, ref ActorRef)  { f.unbind(name, ref) }
func (f *fakeNames) UnbindRemote(name string, ref ActorRef) { f.unbind(name, ref) }
func (f *fakeNames) unbind(name string, ref ActorRef) {
	f.mu.Lock()
	if cur, ok := f.bind[name]; ok && cur == ref {
		delete(f.bind, name)
		f.notifyLocked()
	}
	f.mu.Unlock()
}

func (f *fakeNames) ClearNode(nodeID string) {
	f.mu.Lock()
	for name, ref := range f.bind {
		if ref.NodeID == nodeID {
			delete(f.bind, name)
		}
	}
	f.notifyLocked()
	f.mu.Unlock()
}

func startTestActor(t *testing.T, rt *Runtime, name, typ string, handler Handler) (ActorID, ActorRef) {
	t.Helper()
	id := rt.NextActorID()
	epoch := rt.Epoch()
	mb := rt.NewMailbox(typ, epoch)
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
	return id, rt.LocalRef(id)
}

func TestTellIsUnboundedAndUsesImmutableNumericRefs(t *testing.T) {
	rt := NewRuntime("node-a", nil, NoopMetrics{})
	names := newFakeNames()
	rt.SetNameRegistry(names)

	id := rt.NextActorID()
	epoch := rt.Epoch()
	mb := rt.NewMailbox("sink", epoch)
	rt.RegisterLocal(id, "sink", "sink", mb, StateStarting)
	ref := rt.LocalRef(id)
	target := rt.Target(ref)
	defer mb.Close()

	const n = 5000
	for i := 0; i < n; i++ {
		Tell(target, wrapperspb.String("x"))
	}
	if got := mb.Depth(); got != n {
		t.Fatalf("depth = %d, want %d: Tell did not enqueue every message", got, n)
	}

	// Wrong node Epoch (old process incarnation) is dropped before directory
	// lookup, even if the numeric ActorID happens to be reused.
	staleEpoch := rt.Target(ActorRef{NodeID: "node-a", Epoch: epoch - 1, ActorID: id})
	Tell(staleEpoch, wrapperspb.String("old boot"))
	if got := mb.Depth(); got != n {
		t.Fatalf("depth after stale Epoch = %d, want %d", got, n)
	}
	if mb.Deliver(&Message{TargetEpoch: epoch - 1, Type: "stale"}) {
		t.Fatal("stale Epoch was delivered")
	}

	// A restarted actor gets a new monotonic ActorID. The old immutable ref
	// stays dead; a name target resolves to the new ref after rebinding.
	rt.SetLocalState(id, StateRunning)
	bound, ok := names.Resolve("sink")
	if !ok || bound != ref {
		t.Fatalf("name sink resolved to %v, %v; want %v", bound, ok, ref)
	}
	newID := rt.NextActorID()
	if newID <= id {
		t.Fatalf("new ActorID %d is not greater than old %d", newID, id)
	}
	newMB := rt.NewMailbox("sink", rt.Epoch())
	defer newMB.Close()
	rt.RegisterLocal(newID, "sink", "sink", newMB, StateStarting)
	rt.SetLocalState(newID, StateRunning)
	rt.RemoveLocal(id, "panic")
	mb.Close()

	Tell(target, wrapperspb.String("to old ref"))
	if got := newMB.Depth(); got != 0 {
		t.Fatalf("old ref delivered to new mailbox (depth %d)", got)
	}
	Tell(rt.NameTarget("sink"), wrapperspb.String("to name"))
	if got := newMB.Depth(); got != 1 {
		t.Fatalf("name target depth = %d, want 1", got)
	}
	if got := mb.Depth(); got != 0 {
		t.Fatalf("old mailbox depth = %d, want 0", got)
	}
}

func TestAskResponseAndTimeout(t *testing.T) {
	rt := NewRuntime("node-a", nil, NoopMetrics{})
	rt.SetNameRegistry(newFakeNames())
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
	_, ref := startTestActor(t, rt, "echo", "echo", handler)
	target := rt.Target(ref)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	resp, err := Ask(ctx, target, wrapperspb.String("echo"))
	cancel()
	if err != nil {
		t.Fatalf("Ask echo: %v", err)
	}
	if got := resp.(*wrapperspb.StringValue).GetValue(); got != "pong" {
		t.Fatalf("response = %q, want pong", got)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	_, err = Ask(ctx, target, wrapperspb.String("slow"))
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
	// The reply arrives after the timeout and must be ignored.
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

	// A name target that is not bound fails locally and never enters a
	// transport-level wait.
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	_, err = Ask(ctx, rt.NameTarget("missing"), wrapperspb.String("x"))
	cancel()
	if err == nil {
		t.Fatal("Ask for unbound name succeeded")
	}
}

func TestMonitorDeliversDownAndStopsWithIncarnation(t *testing.T) {
	rt := NewRuntime("node-a", nil, NoopMetrics{})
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
		t.Fatal("Monitor returned false for two local actors")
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
		t.Fatalf("DOWN = %#v, want ref=%d target=%v reason=panic", msg.Payload, ref, targetRef)
	}

	// A monitor fires once for one incarnation: a restarted numeric target is
	// a different ActorRef and does not reuse the old monitor.
	newID := rt.NextActorID()
	newMB := rt.NewMailbox("target", rt.Epoch())
	defer newMB.Close()
	rt.RegisterLocal(newID, "target", "target", newMB, StateRunning)
	rt.RemoveLocal(newID, "shutdown")
	if observerMB.Depth() != 0 {
		t.Fatalf("monitor followed a restart: observer depth = %d", observerMB.Depth())
	}

	// Demonitor suppresses DOWN, and removing the observer removes its monitors.
	id2 := rt.NextActorID()
	mb2 := rt.NewMailbox("t2", rt.Epoch())
	rt.RegisterLocal(id2, "t2", "t2", mb2, StateRunning)
	m2, ok := rt.Monitor(observerID, id2)
	if !ok {
		t.Fatal("second Monitor failed")
	}
	if !rt.Demonitor(m2) {
		t.Fatal("Demonitor returned false")
	}
	rt.RemoveLocal(id2, "shutdown")
	if observerMB.Depth() != 0 {
		t.Fatalf("demonitored actor delivered DOWN (depth %d)", observerMB.Depth())
	}
	id3 := rt.NextActorID()
	mb3 := rt.NewMailbox("t3", rt.Epoch())
	rt.RegisterLocal(id3, "t3", "t3", mb3, StateRunning)
	if _, ok := rt.Monitor(observerID, id3); !ok {
		t.Fatal("third Monitor failed")
	}
	rt.RemoveLocal(observerID, "shutdown")
	rt.RemoveLocal(id3, "shutdown")
	rt.monMu.Lock()
	left := len(rt.monitors)
	rt.monMu.Unlock()
	if left != 0 {
		t.Fatalf("%d monitors leaked after observer death", left)
	}
}

func TestLoopRecoversPanicAndReturnsCrash(t *testing.T) {
	rt := NewRuntime("node-a", nil, NoopMetrics{})
	id := rt.NextActorID()
	epoch := rt.Epoch()
	mb := rt.NewMailbox("boom", epoch)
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
	Tell(rt.Target(rt.LocalRef(id)), wrapperspb.String("go"))
	select {
	case crash := <-crashes:
		if crash == nil {
			t.Fatal("loop returned nil crash after panic")
		}
		if crash.ActorID != id || crash.Epoch != epoch || crash.Reason != "panic" {
			t.Fatalf("crash = %+v", crash)
		}
	case <-time.After(time.Second):
		t.Fatal("panic did not terminate the loop")
	}
}
