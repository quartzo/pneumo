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
	nodecontrolpb "pneumo/pkg/pb/nodecontrol"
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
		Handler: actor.HandlerFunc(func(_ context.Context, msg *actor.Message) error {
			onMessage(msg)
			return nil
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

// ---- Tower controller client ------------------------------------------------

// adminCall sends a nodecontrol request with an explicit ReplyTarget pointing
// to a temporary local mailbox, then waits for the controller response sent
// via ordinary Tell. Request/reply metadata lives in the nodecontrol protocol,
// not in the transport envelope.
func adminCall(ctx context.Context, redisURL, identity string, build func(*nodecontrolpb.ReplyTarget) proto.Message) (proto.Message, error) {
	if redisURL == "" {
		redisURL = transport.DefaultRedisURL
	}
	if identity == "" {
		var err error
		identity, err = transport.DefaultRedisIdentity(redisURL)
		if err != nil {
			return nil, err
		}
	}
	realm, err := transport.RedisRealmFromIdentity(identity)
	if err != nil {
		return nil, err
	}
	nodeInstance := transport.RandomNodeInstanceID()
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURL, Identity: identity, Realm: realm, NodeInstance: nodeInstance,
	})
	if err != nil {
		return nil, err
	}
	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	if err := tr.Start(baseCtx); err != nil {
		return nil, err
	}
	defer tr.Close()
	rt := actor.NewRuntime(realm, nodeInstance, "cli-admin", tr, actor.NoopMetrics{})
	replyID := rt.NextActorID()
	replyMB := rt.NewMailbox("admin-reply", rt.Epoch())
	rt.RegisterLocal(replyID, "", "admin-reply", replyMB, actor.StateRunning)
	defer func() {
		replyMB.Close()
		rt.RemoveLocal(replyID, "admin")
	}()
	req := build(&nodecontrolpb.ReplyTarget{Realm: realm, Node: nodeInstance, Actor: uint64(replyID)})
	actor.Tell(rt.Target(actor.SystemControllerRef(realm)), req)
	msg, err := replyMB.Dequeue(ctx)
	if err != nil {
		return nil, err
	}
	return msg.Payload.(proto.Message), nil
}

// NodeLaunchOptions are optional ad-hoc overrides applied over the node TOML.
type NodeLaunchOptions struct {
	WorkDir string
	Env     map[string]string
	User    string
	Group   string
}

// StartNodeAdHoc sends a StartNodeRequest to the realm Tower controller. The
// Tower parses the node TOML, allocates node_instance_id, and starts the node.
func StartNodeAdHoc(ctx context.Context, cfg *Config, configTOML string) (*nodecontrolpb.StartNodeResponse, error) {
	return StartNodeAdHocWithOptions(ctx, cfg, configTOML, NodeLaunchOptions{})
}

// StartNodeAdHocWithOptions is StartNodeAdHoc with per-launch workdir/env
// overrides.
func StartNodeAdHocWithOptions(ctx context.Context, cfg *Config, configTOML string, opts NodeLaunchOptions) (*nodecontrolpb.StartNodeResponse, error) {
	msg, err := adminCall(ctx, cfg.RedisURL, cfg.RedisIdentity, func(reply *nodecontrolpb.ReplyTarget) proto.Message {
		return &nodecontrolpb.StartNodeRequest{
			ConfigToml: configTOML,
			WorkDir:    opts.WorkDir,
			Env:        opts.Env,
			User:       opts.User,
			Group:      opts.Group,
			ReplyTo:    reply,
		}
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*nodecontrolpb.StartNodeResponse)
	if !ok {
		return nil, fmt.Errorf("tower: unexpected start response %T", msg)
	}
	return resp, nil
}

func StopNodeAdHoc(ctx context.Context, redisURL, identity, alias string) (*nodecontrolpb.StopNodeResponse, error) {
	msg, err := adminCall(ctx, redisURL, identity, func(reply *nodecontrolpb.ReplyTarget) proto.Message {
		return &nodecontrolpb.StopNodeRequest{NodeId: alias, ReplyTo: reply}
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*nodecontrolpb.StopNodeResponse)
	if !ok {
		return nil, fmt.Errorf("tower: unexpected stop response %T", msg)
	}
	return resp, nil
}

// StartNode asks the Tower to start a node from its stored policy by alias.
func StartNode(ctx context.Context, redisURL, identity, nodeID string) (*nodecontrolpb.StartNodeResponse, error) {
	msg, err := adminCall(ctx, redisURL, identity, func(reply *nodecontrolpb.ReplyTarget) proto.Message {
		return &nodecontrolpb.StartNodeRequest{NodeId: nodeID, ReplyTo: reply}
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*nodecontrolpb.StartNodeResponse)
	if !ok {
		return nil, fmt.Errorf("tower: unexpected start response %T", msg)
	}
	return resp, nil
}

// NodePolicy carries optional persistent policy overrides for node enable.
// Zero fields keep the existing value (or the default for a new entry).
type NodePolicy struct {
	Restart     string
	MaxRestarts int32
	Window      time.Duration
	Backoff     time.Duration
	MaxBackoff  time.Duration
	WorkDir     string
	Env         map[string]string
	User        string
	Group       string
}

// EnableNode persists the enabled/auto-start policy for a node using default
// restart policy values. When configTOML is non-empty it also stores the node
// definition; startNow starts the node immediately if it is not already
// running.
func EnableNode(ctx context.Context, redisURL, identity, nodeID, configTOML string, startNow bool) (*nodecontrolpb.PolicyResponse, error) {
	return EnableNodePolicy(ctx, redisURL, identity, nodeID, configTOML, NodePolicy{}, startNow)
}

// EnableNodePolicy is EnableNode with explicit restart policy configuration.
func EnableNodePolicy(ctx context.Context, redisURL, identity, nodeID, configTOML string, policy NodePolicy, startNow bool) (*nodecontrolpb.PolicyResponse, error) {
	msg, err := adminCall(ctx, redisURL, identity, func(reply *nodecontrolpb.ReplyTarget) proto.Message {
		return &nodecontrolpb.EnableNodeRequest{
			NodeId:       nodeID,
			ConfigToml:   configTOML,
			StartNow:     startNow,
			Restart:      policy.Restart,
			MaxRestarts:  policy.MaxRestarts,
			WindowMs:     policy.Window.Milliseconds(),
			BackoffMs:    policy.Backoff.Milliseconds(),
			MaxBackoffMs: policy.MaxBackoff.Milliseconds(),
			WorkDir:      policy.WorkDir,
			Env:          policy.Env,
			User:         policy.User,
			Group:        policy.Group,
			ReplyTo:      reply,
		}
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*nodecontrolpb.PolicyResponse)
	if !ok {
		return nil, fmt.Errorf("tower: unexpected enable response %T", msg)
	}
	return resp, nil
}

// DisableNode persists the disabled policy for a node. stopNow stops a
// running node immediately.
func DisableNode(ctx context.Context, redisURL, identity, nodeID string, stopNow bool) (*nodecontrolpb.PolicyResponse, error) {
	msg, err := adminCall(ctx, redisURL, identity, func(reply *nodecontrolpb.ReplyTarget) proto.Message {
		return &nodecontrolpb.DisableNodeRequest{
			NodeId: nodeID, StopNow: stopNow, ReplyTo: reply,
		}
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*nodecontrolpb.PolicyResponse)
	if !ok {
		return nil, fmt.Errorf("tower: unexpected disable response %T", msg)
	}
	return resp, nil
}

func ListControllerNodes(ctx context.Context, redisURL, identity string) (*nodecontrolpb.ListNodeStatusesResponse, error) {
	msg, err := adminCall(ctx, redisURL, identity, func(reply *nodecontrolpb.ReplyTarget) proto.Message {
		return &nodecontrolpb.ListNodeStatusesRequest{ReplyTo: reply}
	})
	if err != nil {
		return nil, err
	}
	resp, ok := msg.(*nodecontrolpb.ListNodeStatusesResponse)
	if !ok {
		return nil, fmt.Errorf("tower: unexpected list response %T", msg)
	}
	return resp, nil
}
