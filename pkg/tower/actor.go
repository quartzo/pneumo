package tower

import (
	"context"

	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	towerpb "pneumo/pkg/pb/tower"
)

// The Tower control surface is a normal system actor in the node runtime. It
// has its own mailbox and loop and is registered under the well-known name
// "__tower" in the ordinary name registry. Requests, watch registration and
// lifecycle events are all actor messages; there is no dedicated RPC endpoint.
// Responses and events leave through ordinary Tell calls to the requester or
// observer ActorRef.

type towerEventMsg struct {
	event *towerpb.TowerEvent
}

func (t *Tower) startAPIActor() {
	id := t.rt.NextActorID()
	mb := t.rt.NewMailbox("tower", t.rt.Epoch())
	ctx, cancel := context.WithCancel(context.Background())
	t.apiID = id
	t.apiMailbox = mb
	t.apiCancel = cancel
	t.apiDone = make(chan struct{})
	t.watchers = make(map[actor.ActorRef]struct{})
	t.rt.RegisterLocal(id, towerActorName, "tower", mb, actor.StateStarting)
	t.rt.SetLocalState(id, actor.StateRunning)

	loop := &actor.Loop{
		ActorID:   id,
		ActorType: "tower",
		NodeID:    t.cfg.NodeID,
		Mailbox:   mb,
		Handler:   actor.HandlerFunc(t.handleTowerMessage),
		Metrics:   t.metrics,
	}
	go func() {
		defer close(t.apiDone)
		_ = loop.Run(ctx)
	}()
}

func (t *Tower) stopAPIActor() {
	t.apiStopOnce.Do(func() {
		if t.apiCancel == nil {
			return
		}
		t.apiCancel()
		t.apiMailbox.Close()
		<-t.apiDone
		t.rt.RemoveLocal(t.apiID, "shutdown")
	})
}

func (t *Tower) handleTowerMessage(_ context.Context, msg *actor.Message) (proto.Message, error) {
	switch payload := msg.Payload.(type) {
	case *towerpb.GetTreeRequest:
		ref, ok := actorRefFromAddress(payload.GetReplyTo())
		if !ok {
			return nil, nil
		}
		resp := t.treeResponse()
		resp.CorrelationId = payload.GetCorrelationId()
		actor.Tell(t.rt.Target(ref), resp)

	case *towerpb.WatchEventsRequest:
		if ref, ok := actorRefFromAddress(payload.GetObserver()); ok {
			t.watchers[ref] = struct{}{}
		}

	case *towerpb.UnwatchEventsRequest:
		if ref, ok := actorRefFromAddress(payload.GetObserver()); ok {
			delete(t.watchers, ref)
		}

	case *towerEventMsg:
		for ref := range t.watchers {
			actor.Tell(t.rt.Target(ref), payload.event)
		}

	}
	return nil, nil
}

// enqueueTowerEvent delivers a lifecycle event to the Tower actor mailbox.
// The actor then forwards it with Tell to every registered observer.
func (t *Tower) enqueueTowerEvent(ev *towerpb.TowerEvent) {
	if t.apiMailbox == nil {
		return
	}
	t.apiMailbox.Deliver(&actor.Message{
		Target:  t.rt.LocalRef(t.apiID),
		Type:    "tower.event",
		Payload: &towerEventMsg{event: ev},
	})
}

func actorRefFromAddress(a *towerpb.ActorAddress) (actor.ActorRef, bool) {
	if a == nil || a.GetRealm() == 0 || a.GetNode() == 0 || a.GetActor() == 0 {
		return actor.ActorRef{}, false
	}
	return actor.ActorRef{
		Realm:   a.GetRealm(),
		Node:    a.GetNode(),
		ActorID: actor.ActorID(a.GetActor()),
	}, true
}

func actorAddressFromRef(ref actor.ActorRef) *towerpb.ActorAddress {
	return &towerpb.ActorAddress{
		Realm: ref.Realm,
		Node:  ref.Node,
		Actor: uint64(ref.ActorID),
	}
}
