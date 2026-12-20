package tower

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"

	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	towerpb "pneumo/pkg/pb/tower"
	"pneumo/pkg/registry"
	"pneumo/pkg/transport"
)

// The CLI is a temporary actor node. It uses the same QUIC actor transport as
// every other node, resolves the Tower actor through the ordinary replicated
// name registry ("__tower"), and receives responses/events in its own mailbox.
// There is no dedicated Tower endpoint, session gateway or RPC framing.

type clientNode struct {
	rt              *actor.Runtime
	tr              *transport.QUIC
	names           *registry.Service
	mailbox         *actor.Mailbox
	observerRef     actor.ActorRef
	loopCancel      context.CancelFunc
	loopDone        chan struct{}
	transportCancel context.CancelFunc
	closeOnce       sync.Once
}

func newClientNode(ctx context.Context, addr string, onMessage func(*actor.Message)) (*clientNode, error) {
	nodeID, err := randomNodeID()
	if err != nil {
		return nil, err
	}
	tr, err := transport.NewQUIC(transport.QUICConfig{NodeID: nodeID})
	if err != nil {
		return nil, err
	}
	rt := actor.NewRuntime(nodeID, tr, actor.NoopMetrics{})
	names := registry.NewService()
	rt.SetNameRegistry(names)

	transportCtx, cancelTransport := context.WithCancel(context.Background())
	if err := tr.Start(transportCtx); err != nil {
		names.Close()
		cancelTransport()
		return nil, err
	}

	observerID := rt.NextActorID()
	mb := rt.NewMailbox("observer", rt.Epoch())
	rt.RegisterLocal(observerID, "", "observer", mb, actor.StateStarting)
	rt.SetLocalState(observerID, actor.StateRunning)
	obsRef := rt.LocalRef(observerID)

	loopCtx, cancelLoop := context.WithCancel(context.Background())
	loop := &actor.Loop{
		ActorID:   observerID,
		ActorType: "observer",
		NodeID:    nodeID,
		Mailbox:   mb,
		Handler: actor.HandlerFunc(func(_ context.Context, msg *actor.Message) (proto.Message, error) {
			onMessage(msg)
			return nil, nil
		}),
		Metrics: actor.NoopMetrics{},
	}
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		_ = loop.Run(loopCtx)
	}()

	n := &clientNode{
		rt:              rt,
		tr:              tr,
		names:           names,
		mailbox:         mb,
		observerRef:     obsRef,
		loopCancel:      cancelLoop,
		loopDone:        loopDone,
		transportCancel: cancelTransport,
	}

	if _, err := tr.Dial(ctx, addr); err != nil {
		n.close()
		return nil, err
	}
	if err := waitForTower(ctx, rt); err != nil {
		n.close()
		return nil, err
	}
	return n, nil
}

func (n *clientNode) close() {
	n.closeOnce.Do(func() {
		_ = n.tr.Close()
		n.loopCancel()
		n.mailbox.Close()
		<-n.loopDone
		n.names.Close()
		n.transportCancel()
	})
}

func waitForTower(ctx context.Context, rt *actor.Runtime) error {
	for {
		changed := rt.NamesChanged()
		if _, ok := rt.ResolveName(towerActorName); ok {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return fmt.Errorf("tower: waiting for %s name: %w", towerActorName, ctx.Err())
		}
	}
}

func randomNodeID() (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("tower: generate ephemeral node id: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

func newCorrelationID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "0"
	}
	return hex.EncodeToString(b[:])
}

// GetTree sends a GetTreeRequest to the Tower system actor through the normal
// actor transport, with this ephemeral node's observer ActorRef as reply_to,
// then waits for the matching GetTreeResponse in its mailbox.
func GetTree(ctx context.Context, addr string) (*towerpb.GetTreeResponse, error) {
	if addr == "" {
		addr = DefaultListenAddr
	}
	correlationID := newCorrelationID()
	responses := make(chan *towerpb.GetTreeResponse, 1)
	node, err := newClientNode(ctx, addr, func(msg *actor.Message) {
		if resp, ok := msg.Payload.(*towerpb.GetTreeResponse); ok && resp.GetCorrelationId() == correlationID {
			select {
			case responses <- resp:
			default:
			}
		}
	})
	if err != nil {
		return nil, err
	}
	defer node.close()

	towerRef, ok := node.rt.ResolveName(towerActorName)
	if !ok {
		return nil, fmt.Errorf("tower: %s name is not bound", towerActorName)
	}
	req := &towerpb.GetTreeRequest{
		ReplyTo:       actorAddressFromRef(node.observerRef),
		CorrelationId: correlationID,
	}
	actor.Tell(node.rt.Target(towerRef), req)
	select {
	case resp := <-responses:
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// WatchEvents asks the Tower actor to send TowerEvents to this node's observer
// mailbox. There is no subscription stream: the handler consumes ordinary
// messages delivered to the mailbox until ctx ends or handler returns an error.
func WatchEvents(ctx context.Context, addr string, handle func(*towerpb.TowerEvent) error) error {
	if addr == "" {
		addr = DefaultListenAddr
	}
	events := make(chan *towerpb.TowerEvent)
	node, err := newClientNode(ctx, addr, func(msg *actor.Message) {
		ev, ok := msg.Payload.(*towerpb.TowerEvent)
		if !ok {
			return
		}
		select {
		case events <- ev:
		case <-ctx.Done():
		}
	})
	if err != nil {
		return err
	}
	defer node.close()

	towerRef, ok := node.rt.ResolveName(towerActorName)
	if !ok {
		return fmt.Errorf("tower: %s name is not bound", towerActorName)
	}
	actor.Tell(node.rt.Target(towerRef), &towerpb.WatchEventsRequest{Observer: actorAddressFromRef(node.observerRef)})
	for {
		select {
		case ev := <-events:
			if err := handle(ev); err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
