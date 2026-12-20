package actor

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"
)

// ErrUnknownMessage is returned by generated adapters for message types they
// do not handle.
var ErrUnknownMessage = errorString("actor: unknown message type")

type errorString string

func (e errorString) Error() string { return string(e) }

// ActorID is the runtime identity of one actor incarnation. It is allocated
// monotonically by the owning node and is never a well-known name.
type ActorID uint64

const (
	// SystemRegistryActorID is the reserved ActorID of the node-local registry
	// system actor. Remote nodes ask the owner node's registry to resolve names.
	SystemRegistryActorID ActorID = 1
	// SystemReplyActorID is the reserved ActorID that receives Ask replies for
	// a node. Replies are matched by correlation ID.
	SystemReplyActorID ActorID = 2
	// SystemDirectoryActorID is the reserved ActorID, in the realm system
	// namespace (node instance 0), of the discovery directory actor.
	SystemDirectoryActorID ActorID = 3
	// SystemTowerControllerActorID is the reserved realm system actor that
	// authorizes node launches (policy and ad-hoc).
	SystemTowerControllerActorID ActorID = 4
)

// ActorRef is the immutable numeric mailbox identity:
// (Redis/Tower realm, node instance, actor incarnation).
type ActorRef struct {
	Realm   uint64
	Node    uint64
	ActorID ActorID
}

func (r ActorRef) IsZero() bool { return r.Realm == 0 && r.Node == 0 && r.ActorID == 0 }

func (r ActorRef) String() string {
	return fmt.Sprintf("%016x/%016x/%d", r.Realm, r.Node, r.ActorID)
}

// Target is what typed clients send to: a fixed ActorRef, a local well-known
// name, or a node-qualified remote name resolved on demand.
type Target interface {
	Resolve() (ActorRef, bool)
	runtime() *Runtime
}

type fixedTarget struct {
	rt  *Runtime
	ref ActorRef
}

func (f fixedTarget) Resolve() (ActorRef, bool) { return f.ref, true }
func (f fixedTarget) runtime() *Runtime         { return f.rt }

type nameTarget struct {
	rt   *Runtime
	name string
}

func (n nameTarget) Resolve() (ActorRef, bool) { return n.rt.ResolveName(n.name) }
func (n nameTarget) runtime() *Runtime         { return n.rt }

// remoteNameTarget is a node-qualified name. It has no synchronous resolution
// and no cache: ResolveTarget asks the owner node's registry on demand.
type remoteNameTarget struct {
	rt        *Runtime
	nodeAlias string
	name      string
}

func (n remoteNameTarget) Resolve() (ActorRef, bool) { return ActorRef{}, false }
func (n remoteNameTarget) runtime() *Runtime         { return n.rt }
func (n remoteNameTarget) resolveContext(ctx context.Context) (ActorRef, bool) {
	ref, err := n.rt.lookupRemoteName(ctx, n.nodeAlias, n.name)
	return ref, err == nil
}

// State is the lifecycle state published in snapshots and registrations.
type State string

const (
	StateStarting State = "starting"
	StateRunning  State = "running"
	StateDraining State = "draining"
	StateCrashed  State = "crashed"
)

// Message is a decoded delivery. For user actors Payload is a protobuf
// message; system actors such as the registry may use internal values.
type Message struct {
	Target        ActorRef
	Type          string
	Payload       any
	Sender        ActorRef
	CorrelationID string
	ReplyTo       ActorRef
}

// Handler processes one delivery. Returning a response only has an effect when
// the delivery carries a correlation ID and reply address (Ask).
type Handler interface {
	Handle(ctx context.Context, msg *Message) (proto.Message, error)
}

// HandlerFunc adapts a function to Handler. Background-only actors can use a
// handler that ignores deliveries.
type HandlerFunc func(ctx context.Context, msg *Message) (proto.Message, error)

func (f HandlerFunc) Handle(ctx context.Context, msg *Message) (proto.Message, error) {
	return f(ctx, msg)
}

// Metrics is the subset of observability owned by the actor runtime.
type Metrics interface {
	MailboxDepthChanged(nodeID, actorType string, delta int)
	MessageProcessed(nodeID, actorType, msgType string, took time.Duration)
	ActorRestarted(nodeID, actorType, reason string)
	TransportSent(nodeID, mode string)
}

// NoopMetrics is useful in tests and embedded uses without Prometheus.
type NoopMetrics struct{}

func (NoopMetrics) MailboxDepthChanged(string, string, int)                {}
func (NoopMetrics) MessageProcessed(string, string, string, time.Duration) {}
func (NoopMetrics) ActorRestarted(string, string, string)                  {}
func (NoopMetrics) TransportSent(string, string)                           {}

type senderKey struct{}

// WithSender attaches the sender actor ID to a handler context. Generated Ask
// clients use it to populate the sender address.
func WithSender(ctx context.Context, sender ActorID) context.Context {
	return context.WithValue(ctx, senderKey{}, sender)
}

func SenderFromContext(ctx context.Context) ActorID {
	s, _ := ctx.Value(senderKey{}).(ActorID)
	return s
}

// BuildContext is passed to actor factories. Deps contains targets for every
// instance of each declaration named in depends_on.
type BuildContext struct {
	ActorID   ActorID
	ActorName string
	ActorType string
	NodeID    string
	Index     int
	Params    any
	Deps      map[string][]Target

	// WorkDir is the absolute node working directory. Env is the node's
	// effective environment snapshot (Tower process environment merged with
	// node-specific overrides). Both are node-scoped; nodes share one process.
	WorkDir string
	Env     map[string]string
}

// Definition is the lifecycle surface a factory provides to the Tower.
type Definition struct {
	Handler Handler
	Init    func(ctx context.Context) error
	Stop    func(ctx context.Context) error
}

type Factory func(BuildContext) (Definition, error)

// NameRegistry is the node-local registry system actor. It maps well-known
// names of actors on this node to their current ActorRef. There is no
// replicated registry and no remote cache.
type NameRegistry interface {
	Resolve(name string) (ActorRef, bool)
	Changed() <-chan struct{}
	BindLocal(name string, ref ActorRef, actorType string)
	UnbindLocal(name string, ref ActorRef)
}
