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

// ActorRef is the immutable address of one incarnation: node, node
// incarnation (Epoch) and numeric mailbox ID. A restarted actor gets a new
// ActorID; stale references simply stop resolving.
type ActorRef struct {
	NodeID  string
	Epoch   uint64
	ActorID ActorID
}

func (r ActorRef) String() string {
	return fmt.Sprintf("%s/%d/%d", r.NodeID, r.Epoch, r.ActorID)
}

// Target is what typed clients send to: either a fixed ActorRef or a
// well-known name resolved through the registry service at send time.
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

// State is the lifecycle state published in snapshots and registrations.
type State string

const (
	StateStarting State = "starting"
	StateRunning  State = "running"
	StateDraining State = "draining"
	StateCrashed  State = "crashed"
)

func parseState(s string) (State, bool) {
	switch State(s) {
	case StateStarting, StateRunning, StateDraining, StateCrashed:
		return State(s), true
	default:
		return "", false
	}
}

// Message is a decoded delivery. For user actors Payload is a protobuf
// message; system actors such as the name registry may use internal values.
type Message struct {
	TargetActorID ActorID
	TargetEpoch   uint64
	Type          string
	Payload       any
	SenderID      ActorID
	CorrelationID string
	ReplyTo       ActorID
	// ReplyNode is the node that registered the pending Ask. It is derived
	// from the session the request arrived on, not from the envelope.
	ReplyNode string
}

// Handler processes one delivery. Returning a response only has an effect when
// the delivery carries a correlation ID and reply address (Ask).
type Handler interface {
	Handle(ctx context.Context, msg *Message) (proto.Message, error)
}

// Sink receives deliveries for a local entry instead of a local Mailbox. It
// is used for actors hosted outside the process (for example a CLI observer
// attached through the gateway) while keeping a normal cluster ActorRef.
type Sink interface {
	Deliver(msg *Message) bool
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
// clients use it to populate sender_actor_id.
func WithSender(ctx context.Context, sender ActorID) context.Context {
	return context.WithValue(ctx, senderKey{}, sender)
}

func SenderFromContext(ctx context.Context) ActorID {
	s, _ := ctx.Value(senderKey{}).(ActorID)
	return s
}

// BuildContext is passed to actor factories. Params is the actor's TOML
// params table, left undecoded so the core does not know actor-specific
// configuration. Deps contains name targets for every instance of each
// declaration named in depends_on; resolving them at send time follows a
// restart to the new ActorID.
type BuildContext struct {
	ActorID   ActorID
	ActorName string
	ActorType string
	NodeID    string
	Index     int
	Params    any
	Deps      map[string][]Target
}

// Definition is the lifecycle surface a factory provides to the Tower.
type Definition struct {
	Handler Handler
	Init    func(ctx context.Context) error
	Stop    func(ctx context.Context) error
}

type Factory func(BuildContext) (Definition, error)

// NameRegistry is the special system actor/service that maps well-known names
// to the current ActorRef. Bind/Unbind calls are local or replicated state
// updates; Resolve reads a consistent snapshot without a message round trip.
type NameRegistry interface {
	Resolve(name string) (ActorRef, bool)
	Changed() <-chan struct{}
	BindLocal(name string, ref ActorRef, actorType string)
	UnbindLocal(name string, ref ActorRef)
	BindRemote(name string, ref ActorRef, actorType string)
	UnbindRemote(name string, ref ActorRef)
	ClearNode(nodeID string)
}
