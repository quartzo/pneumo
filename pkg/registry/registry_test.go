package registry

import (
	"context"
	"testing"
	"time"

	"pneumo/pkg/actor"
	"pneumo/pkg/registryapi"
	"pneumo/pkg/wire"
)

func newTestService(t *testing.T) (*actor.Runtime, *Service) {
	t.Helper()
	rt := actor.NewRuntime(7, 1042, "node-a", nil, actor.NoopMetrics{})
	s := NewService(rt)
	rt.SetNameRegistry(s)
	t.Cleanup(s.Close)
	return rt, s
}

func ref(realm, node uint64, id actor.ActorID) actor.ActorRef {
	return actor.ActorRef{Realm: realm, Node: node, ActorID: id}
}

func TestServiceMapsLocalNamesToImmutableActorRefs(t *testing.T) {
	rt, s := newTestService(t)

	r1 := ref(7, 1042, 10)
	changed := s.Changed()
	s.BindLocal("worker-0", r1, "worker")
	select {
	case <-changed:
	default:
		t.Fatal("name binding did not notify Changed")
	}
	got, ok := s.Resolve("worker-0")
	if !ok || got != r1 {
		t.Fatalf("Resolve = %v, %v; want %v", got, ok, r1)
	}

	r2 := rt.LocalRef(11)
	s.BindLocal("worker-0", r2, "worker")
	got, ok = s.Resolve("worker-0")
	if !ok || got != r2 {
		t.Fatalf("after rebind Resolve = %v, %v; want %v", got, ok, r2)
	}
	s.UnbindLocal("worker-0", r1)
	if got, ok := s.Resolve("worker-0"); !ok || got != r2 {
		t.Fatalf("stale unbind removed binding: %v, %v", got, ok)
	}
	s.UnbindLocal("worker-0", r2)
	if _, ok := s.Resolve("worker-0"); ok {
		t.Fatal("binding still present after unbind")
	}
}

func TestServiceAnswersLookupMessages(t *testing.T) {
	rt, s := newTestService(t)
	local := rt.LocalRef(42)
	s.BindLocal("worker-0", local, "worker")

	replyID := rt.NextActorID()
	replyMB := rt.NewMailbox("reply", rt.Epoch())
	rt.RegisterLocal(replyID, "", "reply", replyMB, actor.StateRunning)
	defer replyMB.Close()

	lookup := func(name string) *registryapi.LookupNameResponse {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		actor.Tell(rt.Target(rt.LocalRef(actor.SystemRegistryActorID)), &registryapi.LookupNameRequest{
			Name:    name,
			ReplyTo: &wire.Address{Realm: rt.Realm(), Node: rt.NodeInstance(), Actor: uint64(replyID)},
		})
		msg, err := replyMB.Next(ctx)
		if err != nil {
			t.Fatalf("lookup %q: %v", name, err)
		}
		replyMB.Consume(msg)
		resp, ok := msg.Payload.(*registryapi.LookupNameResponse)
		if !ok {
			t.Fatalf("lookup %q response = %#v", name, msg.Payload)
		}
		return resp
	}

	resp := lookup("worker-0")
	if !resp.GetFound() || resp.GetRealm() != local.Realm || resp.GetNode() != local.Node || resp.GetActor() != uint64(local.ActorID) {
		t.Fatalf("lookup response = %+v, want %v", resp, local)
	}
	if resp := lookup("missing"); resp.GetFound() {
		t.Fatalf("missing lookup = %+v, want found=false", resp)
	}
}
