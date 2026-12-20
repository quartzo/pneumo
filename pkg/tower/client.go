package tower

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"pneumo/pkg/actor"
	nodecontrolpb "pneumo/pkg/nodecontrol"
	"pneumo/pkg/towerapi"
	"pneumo/pkg/transport"
	"pneumo/pkg/wire"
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
		Runtime:   rt,
		Metrics:   actor.NoopMetrics{},
		Behavior: func(ctx context.Context, ac *actor.ActorContext) error {
			for {
				msg, err := ac.Next(ctx)
				if err != nil {
					return nil
				}
				onMessage(msg)
				ac.Consume(msg)
			}
		},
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
// actor messages: the request carries this CLI node's observer address as
// reply_to, and GetTreeResponse arrives in the observer mailbox.
func GetTree(ctx context.Context, redisURL, nodeAlias string) (*towerapi.GetTreeResponse, error) {
	if redisURL == "" {
		redisURL = transport.DefaultRedisURL
	}
	correlationID := newCorrelationID()
	responses := make(chan *towerapi.GetTreeResponse, 1)
	node, err := newClientNode(redisURL, func(msg *actor.Message) {
		resp, err := wire.DecodePayload[*towerapi.GetTreeResponse](msg.Payload)
		if err != nil || resp.GetCorrelationId() != correlationID {
			return
		}
		select {
		case responses <- resp:
		default:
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
	actor.Tell(towerTarget, &towerapi.TowerRequest{
		Op:            "get_tree",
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
func WatchEvents(ctx context.Context, redisURL, nodeAlias string, handle func(*towerapi.TowerEvent) error) error {
	if redisURL == "" {
		redisURL = transport.DefaultRedisURL
	}
	events := make(chan *towerapi.TowerEvent)
	node, err := newClientNode(redisURL, func(msg *actor.Message) {
		ev, err := wire.DecodePayload[*towerapi.TowerEvent](msg.Payload)
		if err != nil {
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
		actor.Tell(towerTarget, &towerapi.TowerRequest{Op: "unwatch", Observer: actorAddressFromRef(node.observerRef)})
		time.Sleep(20 * time.Millisecond) // best-effort publish before closing
		node.close()
	}()

	actor.Tell(towerTarget, &towerapi.TowerRequest{Op: "watch", Observer: actorAddressFromRef(node.observerRef)})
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

// adminCall sends a nodecontrol request with an explicit reply address pointing
// to a temporary local mailbox, then waits for the controller response sent
// via ordinary Tell. Request/reply metadata lives in the nodecontrol protocol,
// not in the transport envelope.
func adminCall[T any](ctx context.Context, redisURL, identity string, build func(*wire.Address) any) (T, error) {
	var zero T
	if redisURL == "" {
		redisURL = transport.DefaultRedisURL
	}
	if identity == "" {
		var err error
		identity, err = transport.DefaultRedisIdentity(redisURL)
		if err != nil {
			return zero, err
		}
	}
	realm, err := transport.RedisRealmFromIdentity(identity)
	if err != nil {
		return zero, err
	}
	nodeInstance := transport.RandomNodeInstanceID()
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURL, Identity: identity, Realm: realm, NodeInstance: nodeInstance,
	})
	if err != nil {
		return zero, err
	}
	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()
	if err := tr.Start(baseCtx); err != nil {
		return zero, err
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
	reply := &wire.Address{Realm: realm, Node: nodeInstance, Actor: uint64(replyID)}
	req := build(reply)
	actor.Tell(rt.Target(actor.SystemControllerRef(realm)), req)
	msg, err := replyMB.Next(ctx)
	if err != nil {
		return zero, err
	}
	resp, err := wire.DecodePayload[T](msg.Payload)
	replyMB.Consume(msg)
	if err != nil {
		return zero, err
	}
	return resp, nil
}

// NodeLaunchOptions are optional ad-hoc overrides applied over the node TOML.
type NodeLaunchOptions struct {
	WorkDir string
	Env     map[string]string
	User    string
	Group   string
}

// StartNodeAdHoc sends a StartNode request to the realm Tower controller. The
// Tower parses the node TOML, allocates node_instance_id, and starts the node.
func StartNodeAdHoc(ctx context.Context, cfg *Config, configTOML string) (*nodecontrolpb.StartNodeResponse, error) {
	return StartNodeAdHocWithOptions(ctx, cfg, configTOML, NodeLaunchOptions{})
}

// StartNodeAdHocWithOptions is StartNodeAdHoc with per-launch overrides.
func StartNodeAdHocWithOptions(ctx context.Context, cfg *Config, configTOML string, opts NodeLaunchOptions) (*nodecontrolpb.StartNodeResponse, error) {
	return adminCall[*nodecontrolpb.StartNodeResponse](ctx, cfg.RedisURL, cfg.RedisIdentity, func(reply *wire.Address) any {
		req := nodecontrolpb.NewStartNode(reply)
		req.ConfigToml = configTOML
		req.WorkDir = opts.WorkDir
		req.Env = opts.Env
		req.User = opts.User
		req.Group = opts.Group
		return req
	})
}

func StopNodeAdHoc(ctx context.Context, redisURL, identity, alias string) (*nodecontrolpb.StopNodeResponse, error) {
	return adminCall[*nodecontrolpb.StopNodeResponse](ctx, redisURL, identity, func(reply *wire.Address) any {
		return nodecontrolpb.NewStopNode(alias, reply)
	})
}

// StartNode asks the Tower to start a node from its stored policy by alias.
func StartNode(ctx context.Context, redisURL, identity, nodeID string) (*nodecontrolpb.StartNodeResponse, error) {
	return adminCall[*nodecontrolpb.StartNodeResponse](ctx, redisURL, identity, func(reply *wire.Address) any {
		req := nodecontrolpb.NewStartNode(reply)
		req.NodeId = nodeID
		return req
	})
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
// restart policy values.
func EnableNode(ctx context.Context, redisURL, identity, nodeID, configTOML string, startNow bool) (*nodecontrolpb.PolicyResponse, error) {
	return EnableNodePolicy(ctx, redisURL, identity, nodeID, configTOML, NodePolicy{}, startNow)
}

// EnableNodePolicy is EnableNode with explicit restart policy configuration.
func EnableNodePolicy(ctx context.Context, redisURL, identity, nodeID, configTOML string, policy NodePolicy, startNow bool) (*nodecontrolpb.PolicyResponse, error) {
	return adminCall[*nodecontrolpb.PolicyResponse](ctx, redisURL, identity, func(reply *wire.Address) any {
		req := nodecontrolpb.NewEnableNode(reply)
		req.NodeId = nodeID
		req.ConfigToml = configTOML
		req.StartNow = startNow
		req.Restart = policy.Restart
		req.MaxRestarts = policy.MaxRestarts
		req.WindowMs = policy.Window.Milliseconds()
		req.BackoffMs = policy.Backoff.Milliseconds()
		req.MaxBackoffMs = policy.MaxBackoff.Milliseconds()
		req.WorkDir = policy.WorkDir
		req.Env = policy.Env
		req.User = policy.User
		req.Group = policy.Group
		return req
	})
}

// DisableNode persists the disabled policy for a node. stopNow stops a
// running node immediately.
func DisableNode(ctx context.Context, redisURL, identity, nodeID string, stopNow bool) (*nodecontrolpb.PolicyResponse, error) {
	return adminCall[*nodecontrolpb.PolicyResponse](ctx, redisURL, identity, func(reply *wire.Address) any {
		return nodecontrolpb.NewDisableNode(nodeID, stopNow, reply)
	})
}

func ListControllerNodes(ctx context.Context, redisURL, identity string) (*nodecontrolpb.ListNodeStatusesResponse, error) {
	return adminCall[*nodecontrolpb.ListNodeStatusesResponse](ctx, redisURL, identity, func(reply *wire.Address) any {
		return nodecontrolpb.NewListNodes(reply)
	})
}
