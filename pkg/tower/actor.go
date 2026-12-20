package tower

import (
	"context"

	"pneumo/pkg/actor"
	"pneumo/pkg/towerapi"
	"pneumo/pkg/wire"
)

// The Tower control surface is a normal system actor in the node runtime. It
// has its own mailbox and loop and is registered under the well-known name
// "__tower" in the ordinary name registry. Requests, watch registration and
// lifecycle events are all actor messages; there is no dedicated RPC endpoint.
// Responses and events leave through ordinary Tell calls to the requester or
// observer ActorRef.

type towerEventMsg struct {
	event *towerapi.TowerEvent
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
		Runtime:   t.rt,
		Metrics:   t.metrics,
		Behavior: func(ctx context.Context, ac *actor.ActorContext) error {
			for {
				msg, err := ac.Next(ctx)
				if err != nil {
					return nil
				}
				t.handleTowerMessage(msg)
				ac.Consume(msg)
			}
		},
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

func (t *Tower) handleTowerMessage(msg *actor.Message) {
	if ev, ok := msg.Payload.(*towerEventMsg); ok {
		for ref := range t.watchers {
			actor.Tell(t.rt.Target(ref), ev.event)
		}
		return
	}
	req, err := wire.DecodePayload[*towerapi.TowerRequest](msg.Payload)
	if err != nil {
		return
	}
	switch req.Op {
	case "get_tree":
		ref, ok := actorRefFromAddress(req.ReplyTo)
		if !ok {
			return
		}
		resp := t.treeResponse()
		resp.CorrelationId = req.CorrelationId
		actor.Tell(t.rt.Target(ref), resp)
	case "watch":
		if ref, ok := actorRefFromAddress(req.Observer); ok {
			t.watchers[ref] = struct{}{}
		}
	case "unwatch":
		if ref, ok := actorRefFromAddress(req.Observer); ok {
			delete(t.watchers, ref)
		}
	}
	return
}

// enqueueTowerEvent delivers a lifecycle event to the Tower actor mailbox.
// The actor then forwards it with Tell to every registered observer.
func (t *Tower) enqueueTowerEvent(ev *towerapi.TowerEvent) {
	if t.apiMailbox == nil {
		return
	}
	t.apiMailbox.Deliver(&actor.Message{
		Target: t.rt.LocalRef(t.apiID),

		Payload: &towerEventMsg{event: ev},
	})
}

func actorRefFromAddress(a *wire.Address) (actor.ActorRef, bool) {
	if a == nil || a.Realm == 0 || a.Node == 0 || a.Actor == 0 {
		return actor.ActorRef{}, false
	}
	return actor.ActorRef{
		Realm:   a.Realm,
		Node:    a.Node,
		ActorID: actor.ActorID(a.Actor),
	}, true
}

func actorAddressFromRef(ref actor.ActorRef) *wire.Address {
	return &wire.Address{
		Realm: ref.Realm,
		Node:  ref.Node,
		Actor: uint64(ref.ActorID),
	}
}
