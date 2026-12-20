package transport

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	envelopepb "pneumo/pkg/pb/envelope"
)

func waitChan[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		var zero T
		t.Fatalf("timed out waiting for %s", what)
		return zero
	}
}

func TestRedisIdentityCanonicalURL(t *testing.T) {
	r1, a1, err := RedisIdentity("redis://Redis.Example:6379/0")
	if err != nil {
		t.Fatal(err)
	}
	r2, a2, err := RedisIdentity("rediss://user:pass@redis.example/2")
	if err != nil {
		t.Fatal(err)
	}
	if r1 != r2 || a1 != "redis.example:6379" || a1 != a2 {
		t.Fatalf("canonical identity mismatch: %d/%s vs %d/%s", r1, a1, r2, a2)
	}
	r3, _, err := RedisIdentity("redis://redis.example:6380")
	if err != nil {
		t.Fatal(err)
	}
	if r3 == r1 {
		t.Fatal("different ports produced the same realm")
	}
}

func TestRedisNodeChannelAndSingleOutboundQueue(t *testing.T) {
	mr := miniredis.RunT(t)
	url := "redis://" + mr.Addr()
	realm, err := DefaultRedisRealm(url)
	if err != nil {
		t.Fatal(err)
	}
	a, err := NewRedis(RedisConfig{URL: url, Realm: realm, NodeInstance: 11, NodeAlias: "node-a"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewRedis(RedisConfig{URL: url, Realm: realm, NodeInstance: 22, NodeAlias: "node-b"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer b.Close()

	type received struct {
		node uint64
		env  *envelopepb.Envelope
	}
	envs := make(chan received, 64)
	b.SetCallbacks(Callbacks{OnEnvelope: func(node uint64, env *envelopepb.Envelope) {
		envs <- received{node: node, env: env}
	}})
	if err := b.SubscribeNode(22); err != nil {
		t.Fatalf("subscribe node: %v", err)
	}
	// Subscribing the node channel is idempotent and does not create per-actor
	// mailboxes/channels.
	if err := b.SubscribeNode(22); err != nil {
		t.Fatalf("repeat subscribe node: %v", err)
	}

	makeEnv := func(actor uint64, payload string) *envelopepb.Envelope {
		return &envelopepb.Envelope{
			Actor:   actor,
			MsgType: "test.Message",
			Payload: []byte(payload),
		}
	}
	for i, actor := range []uint64{42, 43, 44} {
		payload := "m" + string(rune('0'+i))
		if !a.Send(realm, 22, makeEnv(actor, payload)) {
			t.Fatal("Send returned false")
		}
		got := waitChan(t, "node envelope", envs)
		if got.node != 22 || got.env.GetActor() != actor || string(got.env.GetPayload()) != payload {
			t.Fatalf("received = node %d env %v", got.node, got.env)
		}
	}

	// A burst of messages to different target actors uses the same node queue
	// and preserves enqueue order in publication.
	const burst = 50
	for i := 0; i < burst; i++ {
		if !a.Send(realm, 22, makeEnv(uint64(100+i), "b"+strconv.Itoa(i))) {
			t.Fatal("burst Send returned false")
		}
	}
	for i := 0; i < burst; i++ {
		got := waitChan(t, "burst envelope", envs)
		wantActor, wantPayload := uint64(100+i), "b"+strconv.Itoa(i)
		if got.node != 22 || got.env.GetActor() != wantActor || string(got.env.GetPayload()) != wantPayload {
			t.Fatalf("burst[%d] = node %d actor %d payload %q, want actor %d payload %q",
				i, got.node, got.env.GetActor(), string(got.env.GetPayload()), wantActor, wantPayload)
		}
	}

	// Node directory maps alias -> node instance.
	gotRealm, gotB, err := a.ResolveNode(ctx, "node-b")
	if err != nil || gotRealm != realm || gotB != 22 {
		t.Fatalf("ResolveNode = %d, %d, %v", gotRealm, gotB, err)
	}
	nodes, err := a.ListNodes(ctx)
	if err != nil || nodes["node-a"] != 11 || nodes["node-b"] != 22 {
		t.Fatalf("ListNodes = %v, %v", nodes, err)
	}

	// Different untrusted/unknown realm is dropped locally.
	if a.Send(realm+1, 22, makeEnv(42, "foreign")) {
		t.Fatal("Send accepted an envelope for an unknown realm")
	}
}

func TestRedisCrossRealmConversation(t *testing.T) {
	mrA, mrB := miniredis.RunT(t), miniredis.RunT(t)
	urlA, urlB := "redis://"+mrA.Addr(), "redis://"+mrB.Addr()
	realmA, err := DefaultRedisRealm(urlA)
	if err != nil {
		t.Fatal(err)
	}
	realmB, err := DefaultRedisRealm(urlB)
	if err != nil {
		t.Fatal(err)
	}
	a, err := NewRedis(RedisConfig{
		URL: urlA, Realm: realmA, NodeInstance: 11, NodeAlias: "node-a",
		Peers: map[string]string{"node-b": urlB},
	})
	if err != nil {
		t.Fatal(err)
	}
	// B has no configured route back to A; it interns the route explicitly
	// (for example via realm discovery) before replying.
	b, err := NewRedis(RedisConfig{URL: urlB, Realm: realmB, NodeInstance: 22, NodeAlias: "node-b"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer b.Close()

	envsB := make(chan *envelopepb.Envelope, 4)
	b.SetCallbacks(Callbacks{OnEnvelope: func(node uint64, env *envelopepb.Envelope) {
		if node == 22 {
			envsB <- env
		}
	}})
	if err := b.SubscribeNode(22); err != nil {
		t.Fatal(err)
	}
	envsA := make(chan *envelopepb.Envelope, 4)
	a.SetCallbacks(Callbacks{OnEnvelope: func(node uint64, env *envelopepb.Envelope) {
		if node == 11 {
			envsA <- env
		}
	}})
	if err := a.SubscribeNode(11); err != nil {
		t.Fatal(err)
	}
	if !a.Send(realmB, 22, &envelopepb.Envelope{Actor: 42, MsgType: "test.Request", Payload: []byte("req")}) {
		t.Fatal("cross-realm Send returned false")
	}
	got := waitChan(t, "cross-realm envelope", envsB)
	if got.GetActor() != 42 {
		t.Fatalf("request envelope = %v", got)
	}
	if err := b.InternRoute(urlA); err != nil {
		t.Fatal(err)
	}
	if !b.Send(realmA, 11, &envelopepb.Envelope{Actor: 2, MsgType: "test.Response", Payload: []byte("resp")}) {
		t.Fatal("reply to learned realm returned false")
	}
	reply := waitChan(t, "reply at origin", envsA)
	if reply.GetActor() != 2 || string(reply.GetPayload()) != "resp" {
		t.Fatalf("reply envelope = %v", reply)
	}
}
