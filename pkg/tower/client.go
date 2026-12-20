package tower

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	towerpb "pneumo/pkg/pb/tower"
	"pneumo/pkg/transport"
)

// The CLI is a temporary actor node in the same Redis realm. It has its own
// numeric mailbox identity, subscribes to its observer mailbox and reply
// inbox through the Redis transport, and resolves node aliases and the Tower
// actor on demand through the owner node's local registry.

type clientNode struct {
	rt              *actor.Runtime
	tr              *transport.Redis
	mailbox         *actor.Mailbox
	observerRef     actor.ActorRef
	loopCancel      context.CancelFunc
	loopDone        chan struct{}
	transportCancel context.CancelFunc
	closeOnce       sync.Once
}

func newClientNode(redisURL string, onMessage func(*actor.Message)) (*clientNode, error) {
	realm, err := transport.DefaultRedisRealm(redisURL)
	if err != nil {
		return nil, err
	}
	nodeInstance := transport.RandomNodeInstanceID()
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL:          redisURL,
		Realm:        realm,
		NodeInstance: nodeInstance,
	})
	if err != nil {
		return nil, err
	}
	baseCtx, cancelBase := context.WithCancel(context.Background())
	if err := tr.Start(baseCtx); err != nil {
		cancelBase()
		return nil, err
	}
	rt := actor.NewRuntime(realm, nodeInstance, "cli", tr, actor.NoopMetrics{})

	observerID := rt.NextActorID()
	mb := rt.NewMailbox("observer", rt.Epoch())
	rt.RegisterLocal(observerID, "", "observer", mb, actor.StateStarting)
	rt.SetLocalState(observerID, actor.StateRunning)
	obsRef := rt.LocalRef(observerID)

	loopCtx, cancelLoop := context.WithCancel(context.Background())
	loop := &actor.Loop{
		ActorID:   observerID,
		ActorType: "observer",
		NodeID:    "cli",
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

	return &clientNode{
		rt:              rt,
		tr:              tr,
		mailbox:         mb,
		observerRef:     obsRef,
		loopCancel:      cancelLoop,
		loopDone:        loopDone,
		transportCancel: cancelBase,
	}, nil
}

func (n *clientNode) close() {
	n.closeOnce.Do(func() {
		_ = n.tr.Close()
		n.loopCancel()
		n.mailbox.Close()
		<-n.loopDone
		n.transportCancel()
	})
}

func (n *clientNode) resolveTower(ctx context.Context, nodeAlias string) (actor.Target, error) {
	target, ok := actor.ResolveTarget(ctx, n.rt.RemoteNameTarget(nodeAlias, towerActorName))
	if !ok {
		return nil, fmt.Errorf("tower: could not resolve %s on node %s", towerActorName, nodeAlias)
	}
	return target, nil
}

func newCorrelationID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// ListNodes returns the node alias -> node instance directory stored in Redis.
func ListNodes(ctx context.Context, redisURL string) (map[string]uint64, error) {
	if redisURL == "" {
		redisURL = transport.DefaultRedisURL
	}
	realm, err := transport.DefaultRedisRealm(redisURL)
	if err != nil {
		return nil, err
	}
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL:          redisURL,
		Realm:        realm,
		NodeInstance: transport.RandomNodeInstanceID(),
	})
	if err != nil {
		return nil, err
	}
	baseCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := tr.Start(baseCtx); err != nil {
		return nil, err
	}
	defer tr.Close()
	return tr.ListNodes(ctx)
}

// GetTree asks the Tower actor on nodeAlias for its snapshot using ordinary
// actor messages: GetTreeRequest carries this CLI node's observer ActorRef as
// reply_to, and GetTreeResponse arrives in the observer mailbox.
func GetTree(ctx context.Context, redisURL, nodeAlias string) (*towerpb.GetTreeResponse, error) {
	if redisURL == "" {
		redisURL = transport.DefaultRedisURL
	}
	correlationID := newCorrelationID()
	responses := make(chan *towerpb.GetTreeResponse, 1)
	node, err := newClientNode(redisURL, func(msg *actor.Message) {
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

	towerTarget, err := node.resolveTower(ctx, nodeAlias)
	if err != nil {
		return nil, err
	}
	actor.Tell(towerTarget, &towerpb.GetTreeRequest{
		ReplyTo:       actorAddressFromRef(node.observerRef),
		CorrelationId: correlationID,
	})
	select {
	case resp := <-responses:
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// WatchEvents asks the Tower actor on nodeAlias to send TowerEvents to this
// node's observer mailbox.
func WatchEvents(ctx context.Context, redisURL, nodeAlias string, handle func(*towerpb.TowerEvent) error) error {
	if redisURL == "" {
		redisURL = transport.DefaultRedisURL
	}
	events := make(chan *towerpb.TowerEvent)
	node, err := newClientNode(redisURL, func(msg *actor.Message) {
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
	towerTarget, err := node.resolveTower(ctx, nodeAlias)
	if err != nil {
		node.close()
		return err
	}
	defer func() {
		actor.Tell(towerTarget, &towerpb.UnwatchEventsRequest{Observer: actorAddressFromRef(node.observerRef)})
		time.Sleep(20 * time.Millisecond) // best-effort publish before closing
		node.close()
	}()

	actor.Tell(towerTarget, &towerpb.WatchEventsRequest{Observer: actorAddressFromRef(node.observerRef)})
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
