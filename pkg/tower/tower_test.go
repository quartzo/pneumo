package tower

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	"pneumo/pkg/registry"
)

type restartRecord struct {
	actorType string
	reason    string
}

type recordingMetrics struct {
	mu       sync.Mutex
	restarts []restartRecord
}

func (m *recordingMetrics) MailboxDepthChanged(string, string, int)                {}
func (m *recordingMetrics) MessageProcessed(string, string, string, time.Duration) {}
func (m *recordingMetrics) TransportSent(string, string)                           {}
func (m *recordingMetrics) ActorRestarted(_, actorType, reason string) {
	m.mu.Lock()
	m.restarts = append(m.restarts, restartRecord{actorType: actorType, reason: reason})
	m.mu.Unlock()
}

func (m *recordingMetrics) restartReasons() map[string]int {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]int)
	for _, r := range m.restarts {
		out[r.actorType+"/"+r.reason]++
	}
	return out
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestTower(t *testing.T, cfgText string, factories map[string]actor.Factory, metrics actor.Metrics, now func() time.Time) (*Tower, *actor.Runtime) {
	t.Helper()
	cfg, err := ParseConfig(cfgText)
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	if metrics == nil {
		metrics = actor.NoopMetrics{}
	}
	rt := actor.NewRuntime(7, 1042, cfg.NodeID, nil, metrics)
	nameRegistry := registry.NewService(rt)
	rt.SetNameRegistry(nameRegistry)
	t.Cleanup(nameRegistry.Close)
	tw, err := New(Options{
		Config:    cfg,
		Runtime:   rt,
		Metrics:   metrics,
		Bus:       observability.NewEventBus(),
		Factories: factories,
		Logger:    quietLogger(),
		Now:       now,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return tw, rt
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func snap(tw *Tower, id string) (ActorSnapshot, bool) {
	for _, a := range tw.Snapshot() {
		if a.ActorName == id {
			return a, true
		}
	}
	return ActorSnapshot{}, false
}

func baseNodeConfig(body string) string {
	return fmt.Sprintf(`node_id = "n1"
metrics_addr = "127.0.0.1:0"
drain_timeout = "1s"
boot_timeout = "2s"
%s`, body)
}

func flakyFactories(t *testing.T, created map[string]int, mu *sync.Mutex) map[string]actor.Factory {
	t.Helper()
	return map[string]actor.Factory{
		"flaky": func(bc actor.BuildContext) (actor.Definition, error) {
			mu.Lock()
			created[bc.ActorName]++
			mu.Unlock()
			return actor.Definition{
				Handler: actor.HandlerFunc(func(_ context.Context, msg *actor.Message) (proto.Message, error) {
					if v, ok := msg.Payload.(*wrapperspb.StringValue); ok && v.GetValue() == "panic" {
						panic("injected failure")
					}
					return nil, nil
				}),
			}, nil
		},
	}
}

func TestOneForOneRestartsOnlyCrashedActor(t *testing.T) {
	cfg := baseNodeConfig(`
[[supervisor]]
id = "sup"
strategy = "one_for_one"
max_restarts = 5
window = "1m"

[[actor]]
id = "a"
type = "flaky"
supervisor = "sup"
node = "n1"

[[actor]]
id = "b"
type = "flaky"
supervisor = "sup"
node = "n1"
`)
	created := map[string]int{}
	var mu sync.Mutex
	metrics := &recordingMetrics{}
	tw, rt := newTestTower(t, cfg, flakyFactories(t, created, &mu), metrics, nil)
	if err := tw.Boot(context.Background()); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer tw.Shutdown()
	waitFor(t, "actors running", func() bool {
		a, ok1 := snap(tw, "a")
		b, ok2 := snap(tw, "b")
		return ok1 && ok2 && a.State == "running" && b.State == "running"
	})
	beforeA, _ := snap(tw, "a")
	beforeB, _ := snap(tw, "b")
	_, events := tw.Bus().Subscribe(32)

	actor.Tell(rt.NameTarget("a"), wrapperspb.String("panic"))
	waitFor(t, "a restarted", func() bool {
		a, ok := snap(tw, "a")
		return ok && a.State == "running" && a.Restarts == 1 && a.ActorID > beforeA.ActorID
	})
	afterA, _ := snap(tw, "a")
	afterB, _ := snap(tw, "b")
	if afterA.NodeInstanceID != beforeA.NodeInstanceID {
		t.Fatalf("node instance changed on actor restart: before=%d after=%d", beforeA.NodeInstanceID, afterA.NodeInstanceID)
	}
	if afterB.ActorID != beforeB.ActorID || afterB.Restarts != 0 {
		t.Fatalf("healthy actor b changed: before=%+v after=%+v", beforeB, afterB)
	}
	mu.Lock()
	ca, cb := created["a"], created["b"]
	mu.Unlock()
	if ca != 2 || cb != 1 {
		t.Fatalf("factory calls a=%d b=%d, want 2 and 1", ca, cb)
	}

	var down, started bool
	for len(events) > 0 {
		ev := <-events
		if d := ev.GetActorDown(); d != nil && d.ActorName == "a" && d.ActorId == uint64(beforeA.ActorID) && d.GetNodeInstanceId() == beforeA.NodeInstanceID && d.Reason == "panic" {
			down = true
		}
		if s := ev.GetActorStarted(); s != nil && s.ActorName == "a" && s.ActorId == uint64(afterA.ActorID) && s.GetNodeInstanceId() == afterA.NodeInstanceID {
			started = true
		}
	}
	if !down || !started {
		t.Fatalf("events down=%v started=%v, want ActorDown(old numeric ID) and ActorStarted(new numeric ID)", down, started)
	}
	reasons := metrics.restartReasons()
	if reasons["flaky/panic"] != 1 || len(reasons) != 1 {
		t.Fatalf("restart metrics = %v, want one panic restart", reasons)
	}
}

func TestRestForOneRestartsCrashedAndLaterSiblings(t *testing.T) {
	cfg := baseNodeConfig(`
[[supervisor]]
id = "sup"
strategy = "rest_for_one"
max_restarts = 5
window = "1m"

[[actor]]
id = "a"
type = "flaky"
supervisor = "sup"
node = "n1"

[[actor]]
id = "b"
type = "flaky"
supervisor = "sup"
node = "n1"

[[actor]]
id = "c"
type = "flaky"
supervisor = "sup"
node = "n1"
`)
	created := map[string]int{}
	var mu sync.Mutex
	metrics := &recordingMetrics{}
	tw, rt := newTestTower(t, cfg, flakyFactories(t, created, &mu), metrics, nil)
	if err := tw.Boot(context.Background()); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer tw.Shutdown()
	waitFor(t, "actors running", func() bool {
		a, ok1 := snap(tw, "a")
		b, ok2 := snap(tw, "b")
		c, ok3 := snap(tw, "c")
		return ok1 && ok2 && ok3 && a.State == "running" && b.State == "running" && c.State == "running"
	})
	beforeA, _ := snap(tw, "a")
	beforeB, _ := snap(tw, "b")
	beforeC, _ := snap(tw, "c")

	actor.Tell(rt.NameTarget("b"), wrapperspb.String("panic"))
	waitFor(t, "b and c restarted", func() bool {
		b, ok1 := snap(tw, "b")
		c, ok2 := snap(tw, "c")
		return ok1 && ok2 && b.Restarts == 1 && c.Restarts == 1 && b.State == "running" && c.State == "running"
	})
	afterA, _ := snap(tw, "a")
	afterB, _ := snap(tw, "b")
	afterC, _ := snap(tw, "c")
	if afterA.ActorID != beforeA.ActorID || afterA.Restarts != 0 {
		t.Fatalf("actor before crashed sibling was restarted: before=%+v after=%+v", beforeA, afterA)
	}
	if afterB.ActorID <= beforeB.ActorID || afterC.ActorID <= beforeC.ActorID {
		t.Fatalf("numeric IDs did not advance: b %d->%d c %d->%d", beforeB.ActorID, afterB.ActorID, beforeC.ActorID, afterC.ActorID)
	}
	if afterB.NodeInstanceID != beforeB.NodeInstanceID || afterC.NodeInstanceID != beforeC.NodeInstanceID {
		t.Fatalf("node epoch must not change on actor restart")
	}
	mu.Lock()
	ca, cb, cc := created["a"], created["b"], created["c"]
	mu.Unlock()
	if ca != 1 || cb != 2 || cc != 2 {
		t.Fatalf("factory calls a=%d b=%d c=%d, want 1,2,2", ca, cb, cc)
	}
	reasons := metrics.restartReasons()
	if reasons["flaky/panic"] != 1 || reasons["flaky/rest_for_one"] != 1 {
		t.Fatalf("restart metrics = %v, want panic + rest_for_one", reasons)
	}
}

func TestOneForAllRestartsEveryChild(t *testing.T) {
	cfg := baseNodeConfig(`
[[supervisor]]
id = "sup"
strategy = "one_for_all"
max_restarts = 5
window = "1m"

[[actor]]
id = "a"
type = "flaky"
supervisor = "sup"
node = "n1"

[[actor]]
id = "b"
type = "flaky"
supervisor = "sup"
node = "n1"
`)
	created := map[string]int{}
	var mu sync.Mutex
	metrics := &recordingMetrics{}
	tw, rt := newTestTower(t, cfg, flakyFactories(t, created, &mu), metrics, nil)
	if err := tw.Boot(context.Background()); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer tw.Shutdown()
	waitFor(t, "actors running", func() bool {
		a, ok1 := snap(tw, "a")
		b, ok2 := snap(tw, "b")
		return ok1 && ok2 && a.State == "running" && b.State == "running"
	})
	beforeA, _ := snap(tw, "a")
	beforeB, _ := snap(tw, "b")

	actor.Tell(rt.NameTarget("a"), wrapperspb.String("panic"))
	waitFor(t, "all children restarted", func() bool {
		a, ok1 := snap(tw, "a")
		b, ok2 := snap(tw, "b")
		return ok1 && ok2 && a.State == "running" && b.State == "running" &&
			a.ActorID > beforeA.ActorID && b.ActorID > beforeB.ActorID &&
			a.Restarts == 1 && b.Restarts == 1
	})
	reasons := metrics.restartReasons()
	if reasons["flaky/panic"] != 1 || reasons["flaky/one_for_all"] != 1 {
		t.Fatalf("restart metrics = %v, want panic + one_for_all", reasons)
	}
}

func TestChildSupervisorExhaustionEscalatesToParent(t *testing.T) {
	cfg := baseNodeConfig(`
[[supervisor]]
id = "root"
strategy = "one_for_one"
max_restarts = 3
window = "1m"

[[supervisor]]
id = "sup"
parent = "root"
order = 10
strategy = "one_for_one"
max_restarts = 1
window = "1m"

[[actor]]
id = "a"
type = "flaky"
supervisor = "sup"
node = "n1"

[[actor]]
id = "b"
type = "flaky"
supervisor = "root"
order = 20
node = "n1"
`)
	created := map[string]int{}
	var mu sync.Mutex
	tw, rt := newTestTower(t, cfg, flakyFactories(t, created, &mu), nil, nil)
	if err := tw.Boot(context.Background()); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer tw.Shutdown()
	waitFor(t, "running", func() bool {
		a, ok1 := snap(tw, "a")
		b, ok2 := snap(tw, "b")
		return ok1 && ok2 && a.State == "running" && b.State == "running"
	})
	beforeB, _ := snap(tw, "b")

	actor.Tell(rt.NameTarget("a"), wrapperspb.String("panic"))
	waitFor(t, "first restart inside child supervisor", func() bool {
		a, ok := snap(tw, "a")
		return ok && a.Restarts == 1 && a.State == "running"
	})
	afterFirst, _ := snap(tw, "a")

	// Second crash exhausts the child supervisor budget. The child supervisor
	// terminates; the root supervisor detects that death through Monitor/DOWN
	// and restarts the whole child-supervisor subtree.
	actor.Tell(rt.NameTarget("a"), wrapperspb.String("panic"))
	waitFor(t, "child supervisor restarted by root", func() bool {
		a, ok := snap(tw, "a")
		return ok && a.State == "running" && a.ActorID > afterFirst.ActorID && a.Restarts == 0
	})
	afterEscalation, _ := snap(tw, "a")
	b, _ := snap(tw, "b")
	if afterEscalation.NodeInstanceID != afterFirst.NodeInstanceID {
		t.Fatalf("node instance changed: before=%d after=%d", afterFirst.NodeInstanceID, afterEscalation.NodeInstanceID)
	}
	if b.ActorID != beforeB.ActorID || b.State != "running" || b.Restarts != 0 {
		t.Fatalf("healthy sibling b affected by child supervisor restart: before=%+v after=%+v", beforeB, b)
	}
	mu.Lock()
	calls := created["a"]
	mu.Unlock()
	if calls != 3 {
		t.Fatalf("factory calls for a = %d, want 3 (initial, child restart, escalation restart)", calls)
	}
}

func TestMultipleApplicationsPerHostAreIndependent(t *testing.T) {
	cfg := baseNodeConfig(`
[[supervisor]]
id = "app-a"
strategy = "one_for_one"
max_restarts = 0
window = "1m"

[[supervisor]]
id = "app-b"
strategy = "one_for_one"
max_restarts = 2
window = "1m"

[[actor]]
id = "a"
type = "flaky"
supervisor = "app-a"
node = "n1"

[[actor]]
id = "b"
type = "flaky"
supervisor = "app-b"
node = "n1"
`)
	created := map[string]int{}
	var mu sync.Mutex
	tw, rt := newTestTower(t, cfg, flakyFactories(t, created, &mu), nil, nil)
	if err := tw.Boot(context.Background()); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer tw.Shutdown()
	waitFor(t, "both applications running", func() bool {
		a, ok1 := snap(tw, "a")
		b, ok2 := snap(tw, "b")
		return ok1 && ok2 && a.State == "running" && b.State == "running" && a.ApplicationID == "app-a" && b.ApplicationID == "app-b"
	})
	beforeB, _ := snap(tw, "b")

	// app-a has max_restarts=0, so the first crash terminates its root
	// supervisor. app-b is a separate application and must stay untouched.
	actor.Tell(rt.NameTarget("a"), wrapperspb.String("panic"))
	waitFor(t, "app-a gone", func() bool {
		_, ok := snap(tw, "a")
		return !ok
	})
	b, ok := snap(tw, "b")
	if !ok || b.ActorID != beforeB.ActorID || b.State != "running" || b.Restarts != 0 {
		t.Fatalf("healthy application app-b was affected: before=%+v after=%+v", beforeB, b)
	}

	// app-b still supervises its own children normally.
	actor.Tell(rt.NameTarget("b"), wrapperspb.String("panic"))
	waitFor(t, "app-b restarted its actor", func() bool {
		b, ok := snap(tw, "b")
		return ok && b.State == "running" && b.Restarts == 1 && b.ActorID > beforeB.ActorID
	})
}

func TestRestartWindowSlidesWithClock(t *testing.T) {
	cfg := baseNodeConfig(`
[[supervisor]]
id = "sup"
strategy = "one_for_one"
max_restarts = 1
window = "10s"

[[actor]]
id = "a"
type = "flaky"
supervisor = "sup"
node = "n1"
`)
	created := map[string]int{}
	var mu sync.Mutex
	var nowNanos atomic.Int64
	nowNanos.Store(time.Unix(1_700_000_000, 0).UnixNano())
	now := func() time.Time { return time.Unix(0, nowNanos.Load()) }
	tw, rt := newTestTower(t, cfg, flakyFactories(t, created, &mu), nil, now)
	if err := tw.Boot(context.Background()); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer tw.Shutdown()
	waitFor(t, "running", func() bool {
		a, ok := snap(tw, "a")
		return ok && a.State == "running"
	})

	actor.Tell(rt.NameTarget("a"), wrapperspb.String("panic"))
	waitFor(t, "first restart", func() bool {
		a, ok := snap(tw, "a")
		return ok && a.Restarts == 1 && a.State == "running"
	})
	nowNanos.Add(int64(11 * time.Second))
	actor.Tell(rt.NameTarget("a"), wrapperspb.String("panic"))
	waitFor(t, "second restart after window", func() bool {
		a, ok := snap(tw, "a")
		return ok && a.Restarts == 2 && a.State == "running"
	})
}

func TestBootAndShutdownFollowDependencies(t *testing.T) {
	cfg := baseNodeConfig(`
[[supervisor]]
id = "sup"
strategy = "one_for_one"
max_restarts = 5
window = "1m"

[[actor]]
id = "a"
type = "probe"
supervisor = "sup"
order = 3
depends_on = ["b"]
node = "n1"

[[actor]]
id = "b"
type = "probe"
supervisor = "sup"
order = 2
depends_on = ["c"]
node = "n1"

[[actor]]
id = "c"
type = "probe"
supervisor = "sup"
order = 1
node = "n1"
`)
	var mu sync.Mutex
	var events []string
	record := func(s string) {
		mu.Lock()
		events = append(events, s)
		mu.Unlock()
	}
	factories := map[string]actor.Factory{
		"probe": func(bc actor.BuildContext) (actor.Definition, error) {
			return actor.Definition{
				Handler: actor.HandlerFunc(func(context.Context, *actor.Message) (proto.Message, error) { return nil, nil }),
				Init: func(context.Context) error {
					record("init:" + bc.ActorName)
					return nil
				},
				Stop: func(context.Context) error {
					record("stop:" + bc.ActorName)
					return nil
				},
			}, nil
		},
	}
	tw, _ := newTestTower(t, cfg, factories, nil, nil)
	if err := tw.Boot(context.Background()); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	mu.Lock()
	gotBoot := append([]string(nil), events...)
	mu.Unlock()
	wantBoot := []string{"init:c", "init:b", "init:a"}
	if !reflect.DeepEqual(gotBoot, wantBoot) {
		t.Fatalf("boot order = %v, want %v", gotBoot, wantBoot)
	}
	for _, id := range []string{"a", "b", "c"} {
		if s, ok := snap(tw, id); !ok || s.State != "running" {
			t.Fatalf("actor %s after boot = %+v, %v", id, s, ok)
		}
	}

	tw.Shutdown()
	mu.Lock()
	gotAll := append([]string(nil), events...)
	mu.Unlock()
	wantAll := []string{"init:c", "init:b", "init:a", "stop:a", "stop:b", "stop:c"}
	if !reflect.DeepEqual(gotAll, wantAll) {
		t.Fatalf("lifecycle order = %v, want %v", gotAll, wantAll)
	}
}

func TestDependentWaitsForInitAndStartingState(t *testing.T) {
	cfg := baseNodeConfig(`
[[supervisor]]
id = "sup"
strategy = "one_for_one"
max_restarts = 5
window = "1m"

[[actor]]
id = "a"
type = "gated"
supervisor = "sup"
order = 2
depends_on = ["b"]
node = "n1"

[[actor]]
id = "b"
type = "gated"
supervisor = "sup"
order = 1
node = "n1"
`)
	release := make(chan struct{})
	var mu sync.Mutex
	created := map[string]int{}
	factories := map[string]actor.Factory{
		"gated": func(bc actor.BuildContext) (actor.Definition, error) {
			mu.Lock()
			created[bc.ActorName]++
			mu.Unlock()
			def := actor.Definition{
				Handler: actor.HandlerFunc(func(context.Context, *actor.Message) (proto.Message, error) { return nil, nil }),
			}
			if bc.ActorName == "b" {
				def.Init = func(ctx context.Context) error {
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			}
			return def, nil
		},
	}
	tw, _ := newTestTower(t, cfg, factories, nil, nil)
	bootDone := make(chan error, 1)
	go func() { bootDone <- tw.Boot(context.Background()) }()
	defer tw.Shutdown()

	waitFor(t, "b starting", func() bool {
		b, ok := snap(tw, "b")
		return ok && b.State == "starting"
	})
	if s, ok := snap(tw, "a"); ok {
		t.Fatalf("dependent a became visible before b initialized: %+v", s)
	}
	close(release)
	select {
	case err := <-bootDone:
		if err != nil {
			t.Fatalf("Boot: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Boot did not finish")
	}
	waitFor(t, "both running", func() bool {
		a, ok1 := snap(tw, "a")
		b, ok2 := snap(tw, "b")
		return ok1 && ok2 && a.State == "running" && b.State == "running"
	})
	mu.Lock()
	ca, cb := created["a"], created["b"]
	mu.Unlock()
	if ca != 1 || cb != 1 {
		t.Fatalf("factory calls a=%d b=%d", ca, cb)
	}
}
