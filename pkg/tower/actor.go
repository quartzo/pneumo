package tower

import (
	"context"

	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	towerpb "pneumo/pkg/pb/tower"
)

// The Tower control surface is a system actor. It has its own mailbox and
// loop; requests, watch registration and lifecycle events are all messages.
// Responses and events leave it through ordinary Tell calls to the requester
// or observer ActorRef.

type towerEventMsg struct {
	event *towerpb.TowerEvent
}

type towerDropObserverMsg struct {
	ref actor.ActorRef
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
	t.rt.RegisterLocal(id, "", "tower", mb, actor.StateRunning)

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

	case *towerDropObserverMsg:
		delete(t.watchers, payload.ref)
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
		TargetActorID: t.apiID,
		TargetEpoch:   t.rt.Epoch(),
		Type:          "tower.event",
		Payload:       &towerEventMsg{event: ev},
	})
}

// dropObserver removes a watcher that is no longer reachable, for example
// because its external session closed.
func (t *Tower) dropObserver(ref actor.ActorRef) {
	if t.apiMailbox == nil {
		return
	}
	t.apiMailbox.Deliver(&actor.Message{
		TargetActorID: t.apiID,
		TargetEpoch:   t.rt.Epoch(),
		Type:          "tower.drop_observer",
		Payload:       &towerDropObserverMsg{ref: ref},
	})
}

func actorRefFromAddress(a *towerpb.ActorAddress) (actor.ActorRef, bool) {
	if a == nil || a.GetNodeId() == "" || a.GetEpoch() == 0 || a.GetActorId() == 0 {
		return actor.ActorRef{}, false
	}
	return actor.ActorRef{
		NodeID:  a.GetNodeId(),
		Epoch:   a.GetEpoch(),
		ActorID: actor.ActorID(a.GetActorId()),
	}, true
}

func actorAddressFromRef(ref actor.ActorRef) *towerpb.ActorAddress {
	return &towerpb.ActorAddress{
		NodeId:  ref.NodeID,
		Epoch:   ref.Epoch,
		ActorId: uint64(ref.ActorID),
	}
}
