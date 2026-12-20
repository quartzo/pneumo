package actor

import (
	"context"
	"sync"
	"testing"
	"time"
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

func consumeAll(ctx context.Context, ac *ActorContext) error {
	for {
		msg, err := ac.Next(ctx)
		if err != nil {
			return nil
		}
		ac.Consume(msg)
	}
}

func startTestActor(t *testing.T, rt *Runtime, name, typ string, behavior func(context.Context, *ActorContext) error) ActorRef {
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
		Runtime:   rt,
		Behavior:  behavior,
		Metrics:   NoopMetrics{},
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
		Tell(rt.NameTarget("sink"), "x")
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
	Tell(rt.Target(ref), "old")
	if newMB.Depth() != 0 {
		t.Fatalf("old ref delivered to new mailbox")
	}
	Tell(rt.NameTarget("sink"), "new")
	if newMB.Depth() != 1 {
		t.Fatalf("name target depth = %d, want 1", newMB.Depth())
	}
}

func TestActorCanBindMultipleWellKnownNames(t *testing.T) {
	rt := newTestRuntime()
	ref := startTestActor(t, rt, "worker-0", "worker", consumeAll)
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
	msg, err := observerMB.Next(ctx)
	cancel()
	if err != nil {
		t.Fatalf("observer did not receive DOWN: %v", err)
	}
	observerMB.Consume(msg)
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
			Runtime:   rt,
			Behavior: func(ctx context.Context, ac *ActorContext) error {
				if _, err := ac.Next(ctx); err != nil {
					return nil
				}
				panic("injected failure")
			},
			Metrics: NoopMetrics{},
		}
		crashes <- loop.Run(context.Background())
	}()
	Tell(rt.NameTarget("boom"), "go")
	// No name registry is installed in this runtime; use the fixed target.
	Tell(rt.Target(rt.LocalRef(id)), "go")
	select {
	case crash := <-crashes:
		if crash == nil || crash.ActorID != id || crash.Reason != "panic" {
			t.Fatalf("crash = %+v", crash)
		}
	case <-time.After(time.Second):
		t.Fatal("panic did not terminate the loop")
	}
}

func TestActorNextConsumeImplicitSave(t *testing.T) {
	rt := newTestRuntime()
	replies := make(chan string, 8)
	replyID := rt.NextActorID()
	replyMB := rt.NewMailbox("reply", rt.Epoch())
	rt.RegisterLocal(replyID, "reply", "reply", replyMB, StateRunning)
	defer replyMB.Close()
	go func() {
		for {
			msg, err := replyMB.Next(context.Background())
			if err != nil {
				return
			}
			replies <- msg.Payload.(string)
			replyMB.Consume(msg)
		}
	}()

	startTestActor(t, rt, "selective", "selective", func(ctx context.Context, ac *ActorContext) error {
		for {
			msg, err := ac.Next(ctx)
			if err != nil {
				return nil
			}
			value, ok := msg.Payload.(string)
			if !ok || value != "want" {
				continue // implicit save; checked again after consume resets cursor
			}
			Tell(rt.Target(rt.LocalRef(replyID)), "got:"+value)
			ac.Consume(msg)
		}
	})
	Tell(rt.NameTarget("selective"), "skip1")
	Tell(rt.NameTarget("selective"), "want")
	Tell(rt.NameTarget("selective"), "skip2")
	select {
	case got := <-replies:
		if got != "got:want" {
			t.Fatalf("reply = %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("selective actor did not handle matching message")
	}
}
