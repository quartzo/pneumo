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

func TestRunServesGetTreeAndWatchEventsOverQUIC(t *testing.T) {
	addr := reserveUDPAddr(t)
	cfg, err := ParseConfig(fmt.Sprintf(`node_id = "n1"
listen_addr = "127.0.0.1:0"
metrics_addr = "127.0.0.1:0"
tower_addr = %q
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
	rt := actor.NewRuntime(cfg.NodeID, nil, actor.NoopMetrics{})
	nameRegistry := registry.NewService()
	defer nameRegistry.Close()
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
	runDone := make(chan error, 1)
	go func() { runDone <- tw.Run(ctx) }()

	// GetTree is the same Tower QUIC protocol used by the CLI.
	var tree *towerpb.GetTreeResponse
	deadline := time.Now().Add(3 * time.Second)
	for {
		callCtx, callCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		resp, err := GetTree(callCtx, addr)
		callCancel()
		if err == nil && len(resp.GetActors()) == 1 && resp.GetActors()[0].GetState() == "running" {
			tree = resp
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("GetTree did not report running actor: resp=%v err=%v", resp, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	a := tree.GetActors()[0]
	if tree.GetNodeId() != "n1" || a.GetActorName() != "a" || a.GetActorId() == 0 || a.GetActorType() != "probe" || a.GetSupervisorId() != "sup" {
		t.Fatalf("unexpected tree: %+v", tree)
	}
	if a.GetEpoch() == 0 || a.GetRestarts() != 0 {
		t.Fatalf("unexpected actor fields: %+v", a)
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
			t.Fatal("subscription did not receive probe event")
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
				// The initial ActorStarted was published before subscribe;
				// only a new numeric ActorID proves the restart arrived.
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

	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not stop after context cancellation")
	}
}
