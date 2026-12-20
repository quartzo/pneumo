// Package transport defines the actor envelope bus. The v0 implementation is
// Redis Pub/Sub; local deliveries never use this interface and take the
// in-memory fast path in the actor runtime.
package transport

import (
	"context"

	envelopepb "pneumo/pkg/pb/envelope"
)

const (
	ModeInMemory = "in_memory"
	ModeRedis    = "redis"
)

// DefaultRedisURL is the implicit Redis/Tower realm when none is configured.
const DefaultRedisURL = "redis://127.0.0.1:6379"

// Callbacks are invoked by a transport. OnEnvelope is called from the Redis
// subscriber goroutine; the runtime callback only enqueues into the local
// unbounded mailbox or resolves a pending Ask.
type Callbacks struct {
	OnEnvelope func(env *envelopepb.Envelope)
}

// Transport publishes envelopes to the Redis realm and manages per-mailbox
// subscriptions. Send is fire-and-forget: it enqueues into the directed actor
// pair's unbounded queue and never waits for Redis.
type Transport interface {
	Start(ctx context.Context) error
	Send(env *envelopepb.Envelope) bool
	Subscribe(target *envelopepb.ActorAddress) error
	Unsubscribe(target *envelopepb.ActorAddress)
	ResolveNode(ctx context.Context, alias string) (realm, node uint64, err error)
	ListNodes(ctx context.Context) (map[string]uint64, error)
	InternRoute(rawURL string) error
	SetCallbacks(Callbacks)
	Mode() string
	Close() error
}
