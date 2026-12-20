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

type towerDropPeerMsg struct {
	nodeID string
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

	case *towerDropPeerMsg:
		for ref := range t.watchers {
			if ref.NodeID == payload.nodeID {
				delete(t.watchers, ref)
			}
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
		TargetActorID: t.apiID,
		TargetEpoch:   t.rt.Epoch(),
		Type:          "tower.event",
		Payload:       &towerEventMsg{event: ev},
	})
}

// dropPeerObservers is invoked through the runtime peer-down hook. Remote
// observers on a disconnected node are no longer reachable; local observers
// are unaffected.
func (t *Tower) dropPeerObservers(nodeID string) {
	if t.apiMailbox == nil {
		return
	}
	t.apiMailbox.Deliver(&actor.Message{
		TargetActorID: t.apiID,
		TargetEpoch:   t.rt.Epoch(),
		Type:          "tower.drop_peer",
		Payload:       &towerDropPeerMsg{nodeID: nodeID},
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
