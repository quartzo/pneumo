package registry

import (
	"testing"

	"pneumo/pkg/actor"
)

func ref(node string, epoch uint64, id actor.ActorID) actor.ActorRef {
	return actor.ActorRef{NodeID: node, Epoch: epoch, ActorID: id}
}

func TestServiceMapsNamesToImmutableActorRefs(t *testing.T) {
	s := NewService()
	defer s.Close()

	r1 := ref("node-a", 7, 10)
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

	// Restart of the same actor: same name, new numeric ID, same node Epoch.
	r2 := ref("node-a", 7, 11)
	s.BindLocal("worker-0", r2, "worker")
	got, ok = s.Resolve("worker-0")
	if !ok || got != r2 {
		t.Fatalf("after rebind Resolve = %v, %v; want %v", got, ok, r2)
	}
	if got == r1 {
		t.Fatal("name still points to the old ActorRef")
	}

	// Unbinding with the stale ref must not remove the new binding.
	s.UnbindLocal("worker-0", r1)
	if got, ok := s.Resolve("worker-0"); !ok || got != r2 {
		t.Fatalf("stale unbind removed binding: %v, %v", got, ok)
	}
	s.UnbindLocal("worker-0", r2)
	if _, ok := s.Resolve("worker-0"); ok {
		t.Fatal("binding still present after unbind")
	}
}

func TestServiceReplicationOwnershipAndPeerCleanup(t *testing.T) {
	s := NewService()
	defer s.Close()

	local := ref("node-a", 1, 5)
	remote := ref("node-b", 9, 5) // same numeric ID on another node is a different ref
	s.BindLocal("aggregator", local, "aggregator")
	s.BindRemote("aggregator", remote, "aggregator")
	if got, _ := s.Resolve("aggregator"); got != local {
		t.Fatalf("remote bind stole a locally owned name: got %v, want %v", got, local)
	}

	worker := ref("node-b", 9, 20)
	s.BindRemote("worker-0", worker, "worker")
	newWorker := ref("node-b", 9, 21)
	s.BindRemote("worker-0", newWorker, "worker")
	if got, _ := s.Resolve("worker-0"); got != newWorker {
		t.Fatalf("same-owner rebind = %v, want %v", got, newWorker)
	}

	s.ClearNode("node-b")
	if _, ok := s.Resolve("worker-0"); ok {
		t.Fatal("peer cleanup left remote binding behind")
	}
	if got, ok := s.Resolve("aggregator"); !ok || got != local {
		t.Fatalf("peer cleanup removed local binding: %v, %v", got, ok)
	}
}
