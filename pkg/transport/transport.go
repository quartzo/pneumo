// Package transport defines the actor envelope bus. The v0 implementation is
// Redis Pub/Sub; local deliveries never use this interface and take the
// in-memory fast path in the actor runtime.
package transport

import (
	"context"
)

const (
	ModeInMemory = "in_memory"
	ModeRedis    = "redis"
)

// DefaultRedisURL is the implicit Redis/Tower realm when none is configured.
const DefaultRedisURL = "redis://127.0.0.1:6379"

// Callbacks are invoked by a transport. OnEnvelope is called from the Redis
// subscriber goroutine with the target node instance (0 for realm system
// actors), the target actor mailbox and the raw CBOR payload unpacked from the
// binary frame.
type Callbacks struct {
	OnEnvelope func(node, actor uint64, payload []byte)
}

// Transport publishes framed CBOR payloads to the destination node's Redis
// channel. Send is fire-and-forget: it enqueues into the node's single
// unbounded publish queue and never waits for Redis.
type Transport interface {
	Start(ctx context.Context) error
	Send(realm, node, actor uint64, payload []byte) bool
	SubscribeNode(node uint64) error
	ResolveNode(ctx context.Context, alias string) (realm, node uint64, err error)
	ListNodes(ctx context.Context) (map[string]uint64, error)
	InternRoute(rawURL string) error
	SetCallbacks(Callbacks)
	Mode() string
	Close() error
}
