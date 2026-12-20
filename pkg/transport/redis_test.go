package transport

import (
	"context"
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

func TestRedisDeliversEnvelopesAndUsesPairQueues(t *testing.T) {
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

	targetB := &envelopepb.ActorAddress{Realm: realm, Node: 22, Actor: 42}
	envs := make(chan *envelopepb.Envelope, 16)
	b.SetCallbacks(Callbacks{OnEnvelope: func(env *envelopepb.Envelope) { envs <- env }})
	if err := b.Subscribe(targetB); err != nil {
		t.Fatalf("subscribe target: %v", err)
	}

	makeEnv := func(sender uint64, corr string) *envelopepb.Envelope {
		return &envelopepb.Envelope{
			Target:        targetB,
			Sender:        &envelopepb.ActorAddress{Realm: realm, Node: 11, Actor: sender},
			MsgType:       "test.Message",
			Payload:       []byte{1},
			CorrelationId: corr,
		}
	}
	for i := 1; i <= 2; i++ {
		if !a.Send(makeEnv(7, "same")) {
			t.Fatal("Send same pair returned false")
		}
		got := waitChan(t, "same-pair envelope", envs)
		if got.GetCorrelationId() != "same" || got.GetSender().GetActor() != 7 {
			t.Fatalf("envelope = %v", got)
		}
	}
	a.mu.Lock()
	_, first := a.pairs[pubKey{
		src: pubAddress{realm: realm, node: 11, actor: 7},
		dst: pubAddress{realm: realm, node: 22, actor: 42},
	}]
	count1 := len(a.pairs)
	a.mu.Unlock()
	if !first || count1 != 1 {
		t.Fatalf("pair queues = %d, first present=%v; want 1", count1, first)
	}
	if !a.Send(makeEnv(8, "other")) {
		t.Fatal("Send other pair returned false")
	}
	waitChan(t, "other-pair envelope", envs)
	a.mu.Lock()
	count2 := len(a.pairs)
	a.mu.Unlock()
	if count2 != 2 {
		t.Fatalf("pair queues = %d, want 2", count2)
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
	foreign := makeEnv(9, "foreign")
	foreign.Target = &envelopepb.ActorAddress{Realm: realm + 1, Node: 22, Actor: 42}
	if a.Send(foreign) {
		t.Fatal("Send accepted an envelope for an unknown realm")
	}
}

func TestRedisCrossRealmRouteHintAllowsReply(t *testing.T) {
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
	// B is deliberately not configured with a route back to A; it must learn
	// the origin route from the cross-realm hint.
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

	targetB := &envelopepb.ActorAddress{Realm: realmB, Node: 22, Actor: 42}
	replyA := &envelopepb.ActorAddress{Realm: realmA, Node: 11, Actor: 2}
	envsB := make(chan *envelopepb.Envelope, 4)
	b.SetCallbacks(Callbacks{OnEnvelope: func(env *envelopepb.Envelope) { envsB <- env }})
	if err := b.Subscribe(targetB); err != nil {
		t.Fatal(err)
	}
	envsA := make(chan *envelopepb.Envelope, 4)
	a.SetCallbacks(Callbacks{OnEnvelope: func(env *envelopepb.Envelope) { envsA <- env }})
	if err := a.Subscribe(replyA); err != nil {
		t.Fatal(err)
	}
	if !a.Send(&envelopepb.Envelope{
		Target:        targetB,
		Sender:        &envelopepb.ActorAddress{Realm: realmA, Node: 11, Actor: 7},
		ReplyTo:       replyA,
		MsgType:       "test.Request",
		CorrelationId: "r1",
	}) {
		t.Fatal("cross-realm Send returned false")
	}
	got := waitChan(t, "cross-realm envelope", envsB)
	if len(got.GetRouteHints()) == 0 {
		t.Fatal("cross-realm envelope carried no route hint")
	}
	// B learned realmA -> urlA from the hint and can now publish a reply.
	if _, ok := b.routeFor(realmA); !ok {
		t.Fatal("receiver did not intern the origin route hint")
	}
	if !b.Send(&envelopepb.Envelope{
		Target:        replyA,
		Sender:        targetB,
		MsgType:       "test.Response",
		CorrelationId: "r1",
	}) {
		t.Fatal("reply to hinted realm returned false")
	}
	reply := waitChan(t, "reply at origin", envsA)
	if reply.GetCorrelationId() != "r1" || reply.GetTarget().GetRealm() != realmA {
		t.Fatalf("reply envelope = %v", reply)
	}
}
