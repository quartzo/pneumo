// Package transport defines the node-to-node transport boundary. Local
// deliveries never use this interface; they take the in-memory fast path in
// the actor runtime.
package transport

import (
	"context"

	envelopepb "pneumo/pkg/pb/envelope"
)

const (
	ModeInMemory = "in_memory"
	ModeQUIC     = "quic"
)

// Callbacks are invoked by a transport. Implementations must never block on
// the callback: the runtime callback only appends to an unbounded mailbox,
// updates the registry, or enqueues control work.
type Callbacks struct {
	OnEnvelope func(peerNodeID string, env *envelopepb.Envelope)
	OnControl  func(peerNodeID string, msg *envelopepb.ControlMessage)
	OnPeerUp   func(peerNodeID string)
	OnPeerDown func(peerNodeID string)
}

// Transport sends envelopes to peers. Send and SendControl are fire-and-forget:
// they enqueue without waiting for the network and return false only to report
// that no active session was available, never to apply backpressure.
type Transport interface {
	Start(ctx context.Context) error
	Send(nodeID string, env *envelopepb.Envelope) bool
	SendControl(nodeID string, msg *envelopepb.ControlMessage) bool
	BroadcastControl(msg *envelopepb.ControlMessage)
	SetCallbacks(Callbacks)
	Mode() string
	Close() error
}
