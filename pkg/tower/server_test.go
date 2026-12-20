package tower

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	towerpb "pneumo/pkg/pb/tower"
	"pneumo/pkg/registry"
	"pneumo/pkg/transport"
)

func startMiniredis(t *testing.T) string {
	t.Helper()
	mr := miniredis.RunT(t)
	return "redis://" + mr.Addr()
}

func TestTowerActorOverRedisTransport(t *testing.T) {
	redisURL := startMiniredis(t)
	cfg, err := ParseConfig(fmt.Sprintf(`node_id = "n1"
redis_url = %q
metrics_addr = "127.0.0.1:0"
drain_timeout = "1s"

[[supervisor]]
id = "sup"
strategy = "one_for_one"
max_restarts = 2
window = "1m"

[[actor]]
id = "a"
type = "probe"
supervisor = "sup"
node = "n1"
`, redisURL))
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	realm, err := transport.DefaultRedisRealm(redisURL)
	if err != nil {
		t.Fatalf("RedisRealm: %v", err)
	}
	const nodeInstance = uint64(1042)
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURL, Realm: realm, NodeInstance: nodeInstance, NodeAlias: "n1", Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("NewRedis: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := tr.Start(ctx); err != nil {
		t.Fatalf("transport Start: %v", err)
	}
	defer tr.Close()

	rt := actor.NewRuntime(realm, nodeInstance, "n1", tr, actor.NoopMetrics{})
	nameRegistry := registry.NewService(rt)
	rt.SetNameRegistry(nameRegistry)
	defer nameRegistry.Close()
	factories := map[string]actor.Factory{
		"probe": func(actor.BuildContext) (actor.Definition, error) {
			return actor.Definition{
				Handler: actor.HandlerFunc(func(_ context.Context, msg *actor.Message) (proto.Message, error) {
					if v, ok := msg.Payload.(*wrapperspb.StringValue); ok && v.GetValue() == "panic" {
						panic("boom")
					}
					return nil, nil
				}),
			}, nil
		},
	}
	tw, err := New(Options{
		Config:    cfg,
		Runtime:   rt,
		Bus:       observability.NewEventBus(),
		Factories: factories,
		Logger:    quietLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tw.Boot(ctx); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer tw.Shutdown()
	waitFor(t, "actor running", func() bool {
		a, ok := snap(tw, "a")
		return ok && a.State == "running"
	})

	// The CLI is a temporary actor node in the same Redis realm. It resolves
	// the node alias and the Tower actor through the normal registry service.
	tree, err := GetTree(ctx, redisURL, "n1")
	if err != nil {
		t.Fatalf("GetTree: %v", err)
	}
	if len(tree.GetActors()) != 1 {
		t.Fatalf("unexpected tree: %+v", tree)
	}
	a := tree.GetActors()[0]
	if tree.GetNodeId() != "n1" || a.GetActorName() != "a" || a.GetApplicationId() != "sup" ||
		a.GetActorType() != "probe" || a.GetSupervisorId() != "sup" || a.GetActorId() == 0 ||
		a.GetNodeInstanceId() != nodeInstance || a.GetRealmId() != realm {
		t.Fatalf("unexpected tree node: %+v", tree)
	}

	subCtx, stopSub := context.WithCancel(context.Background())
	events := make(chan *towerpb.TowerEvent, 256)
	subDone := make(chan error, 1)
	go func() {
		subDone <- WatchEvents(subCtx, redisURL, "n1", func(ev *towerpb.TowerEvent) error {
			events <- ev
			return nil
		})
	}()
	probe := &towerpb.TowerEvent{Event: &towerpb.TowerEvent_TransportMode{
		TransportMode: &towerpb.TransportMode{NodeId: "test", Mode: "probe"},
	}}
	subDeadline := time.Now().Add(3 * time.Second)
	for subscribed := false; !subscribed; {
		if time.Now().After(subDeadline) {
			t.Fatal("observer did not receive probe event")
		}
		tw.publish(probe)
		select {
		case ev := <-events:
			subscribed = ev.GetTransportMode().GetMode() == "probe"
		case <-time.After(10 * time.Millisecond):
		}
	}

	actor.Tell(rt.NameTarget("a"), wrapperspb.String("panic"))
	var sawDown, sawStarted bool
	eventDeadline := time.Now().Add(3 * time.Second)
	for !(sawDown && sawStarted) {
		if time.Now().After(eventDeadline) {
			t.Fatalf("missing supervision events: down=%v started=%v", sawDown, sawStarted)
		}
		select {
		case ev := <-events:
			if d := ev.GetActorDown(); d != nil && d.GetActorName() == "a" && d.GetActorId() == a.GetActorId() && d.GetReason() == "panic" {
				sawDown = true
			}
			if s := ev.GetActorStarted(); s != nil && s.GetActorName() == "a" {
				if s.GetActorId() != 0 && s.GetActorId() != a.GetActorId() {
					sawStarted = true
				}
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out receiving events: down=%v started=%v", sawDown, sawStarted)
		}
	}
	stopSub()
	select {
	case <-subDone:
	case <-time.After(3 * time.Second):
		t.Fatal("WatchEvents did not stop after context cancellation")
	}
}
