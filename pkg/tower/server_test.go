package tower

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	towerpb "pneumo/pkg/pb/tower"
	"pneumo/pkg/registry"
	"pneumo/pkg/transport"
)

func reserveUDPAddr(t *testing.T) string {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve UDP: %v", err)
	}
	addr := pc.LocalAddr().String()
	_ = pc.Close()
	return addr
}

func TestTowerActorOverNormalActorTransport(t *testing.T) {
	addr := reserveUDPAddr(t)
	cfg, err := ParseConfig(fmt.Sprintf(`node_id = "n1"
listen_addr = %q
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
`, addr))
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}

	tr, err := transport.NewQUIC(transport.QUICConfig{NodeID: "n1", ListenAddr: addr})
	if err != nil {
		t.Fatalf("NewQUIC: %v", err)
	}
	rt := actor.NewRuntime("n1", tr, actor.NoopMetrics{})
	nameRegistry := registry.NewService()
	rt.SetNameRegistry(nameRegistry)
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := tr.Start(ctx); err != nil {
		t.Fatalf("transport Start: %v", err)
	}
	defer tr.Close()
	defer nameRegistry.Close()
	if err := tw.Boot(ctx); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer tw.Shutdown()
	waitFor(t, "actor running", func() bool {
		a, ok := snap(tw, "a")
		return ok && a.State == "running"
	})

	// The CLI is just a temporary actor node. It discovers the Tower actor
	// through the normal name registry; there is no dedicated control port.
	tree, err := GetTree(ctx, addr)
	if err != nil {
		t.Fatalf("GetTree: %v", err)
	}
	if len(tree.GetActors()) != 1 {
		t.Fatalf("unexpected tree: %+v", tree)
	}
	a := tree.GetActors()[0]
	if tree.GetNodeId() != "n1" || a.GetActorName() != "a" || a.GetApplicationId() != "sup" ||
		a.GetActorType() != "probe" || a.GetSupervisorId() != "sup" || a.GetActorId() == 0 {
		t.Fatalf("unexpected tree node: %+v", tree)
	}

	// WatchEventsRequest is a normal message to the Tower actor mailbox; each
	// TowerEvent is then delivered with Tell to the observer's mailbox. Publish
	// a probe until the watcher is registered, then verify real supervision
	// events arrive.
	subCtx, stopSub := context.WithCancel(context.Background())
	events := make(chan *towerpb.TowerEvent, 256)
	subDone := make(chan error, 1)
	go func() {
		subDone <- WatchEvents(subCtx, addr, func(ev *towerpb.TowerEvent) error {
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
