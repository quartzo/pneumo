package registry

import (
	"context"
	"testing"
	"time"

	"pneumo/pkg/actor"
	registrypb "pneumo/pkg/pb/registry"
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

	registryRef := rt.LocalRef(actor.SystemRegistryActorID)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	msg, err := actor.Ask(ctx, rt.Target(registryRef), &registrypb.LookupNameRequest{Name: "worker-0"})
	if err != nil {
		t.Fatalf("lookup Ask: %v", err)
	}
	resp, ok := msg.(*registrypb.LookupNameResponse)
	if !ok || !resp.GetFound() {
		t.Fatalf("lookup response = %#v", msg)
	}
	if resp.GetRealm() != local.Realm || resp.GetNode() != local.Node || resp.GetActor() != uint64(local.ActorID) {
		t.Fatalf("lookup response = %+v, want %v", resp, local)
	}

	msg, err = actor.Ask(ctx, rt.Target(registryRef), &registrypb.LookupNameRequest{Name: "missing"})
	if err != nil {
		t.Fatalf("lookup missing Ask: %v", err)
	}
	if resp, ok := msg.(*registrypb.LookupNameResponse); !ok || resp.GetFound() {
		t.Fatalf("missing lookup = %#v, want found=false", msg)
	}
}
