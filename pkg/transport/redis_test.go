package transport

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"pneumo/pkg/wire"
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
		node    uint64
		actor   uint64
		payload []byte
	}
	envs := make(chan received, 64)
	b.SetCallbacks(Callbacks{OnEnvelope: func(node, actor uint64, payload []byte) {
		envs <- received{node: node, actor: actor, payload: append([]byte(nil), payload...)}
	}})
	if err := b.SubscribeNode(22); err != nil {
		t.Fatalf("subscribe node: %v", err)
	}
	if err := b.SubscribeNode(22); err != nil {
		t.Fatalf("repeat subscribe node: %v", err)
	}

	for i, actor := range []uint64{42, 43, 44} {
		payload := []byte("m" + strconv.Itoa(i))
		if !a.Send(realm, 22, actor, payload) {
			t.Fatal("Send returned false")
		}
		got := waitChan(t, "node frame", envs)
		if got.node != 22 || got.actor != actor || string(got.payload) != string(payload) {
			t.Fatalf("received = node %d actor %d payload %q", got.node, got.actor, got.payload)
		}
	}

	// Verify actual wire framing: 8-byte big-endian actor + CBOR payload bytes.
	rawPayload, err := wire.Marshal(map[string]any{"id": "task-1"})
	if err != nil {
		t.Fatal(err)
	}
	if !a.Send(realm, 22, 99, rawPayload) {
		t.Fatal("Send framed payload returned false")
	}
	got := waitChan(t, "framed envelope", envs)
	if got.actor != 99 {
		t.Fatalf("framed actor = %d, want 99", got.actor)
	}
	doc, err := wire.DecodeAny(got.payload)
	if err != nil {
		t.Fatalf("payload is not CBOR: %v", err)
	}
	if m, ok := doc.(map[string]any); !ok || m["id"] != "task-1" {
		t.Fatalf("decoded payload = %#v", doc)
	}

	const burst = 50
	for i := 0; i < burst; i++ {
		payload := []byte("b" + strconv.Itoa(i))
		if !a.Send(realm, 22, uint64(100+i), payload) {
			t.Fatal("burst Send returned false")
		}
	}
	for i := 0; i < burst; i++ {
		got := waitChan(t, "burst frame", envs)
		wantActor, wantPayload := uint64(100+i), "b"+strconv.Itoa(i)
		if got.node != 22 || got.actor != wantActor || string(got.payload) != wantPayload {
			t.Fatalf("burst[%d] = node %d actor %d payload %q, want actor %d payload %q",
				i, got.node, got.actor, got.payload, wantActor, wantPayload)
		}
	}

	gotRealm, gotB, err := a.ResolveNode(ctx, "node-b")
	if err != nil || gotRealm != realm || gotB != 22 {
		t.Fatalf("ResolveNode = %d, %d, %v", gotRealm, gotB, err)
	}
	nodes, err := a.ListNodes(ctx)
	if err != nil || nodes["node-a"] != 11 || nodes["node-b"] != 22 {
		t.Fatalf("ListNodes = %v, %v", nodes, err)
	}
	if a.Send(realm+1, 22, 42, []byte("foreign")) {
		t.Fatal("Send accepted a frame for an unknown realm")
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

	type frame struct {
		actor   uint64
		payload []byte
	}
	envsB := make(chan frame, 4)
	b.SetCallbacks(Callbacks{OnEnvelope: func(node, actor uint64, payload []byte) {
		if node == 22 {
			envsB <- frame{actor: actor, payload: payload}
		}
	}})
	if err := b.SubscribeNode(22); err != nil {
		t.Fatal(err)
	}
	envsA := make(chan frame, 4)
	a.SetCallbacks(Callbacks{OnEnvelope: func(node, actor uint64, payload []byte) {
		if node == 11 {
			envsA <- frame{actor: actor, payload: payload}
		}
	}})
	if err := a.SubscribeNode(11); err != nil {
		t.Fatal(err)
	}
	if !a.Send(realmB, 22, 42, []byte("req")) {
		t.Fatal("cross-realm Send returned false")
	}
	got := waitChan(t, "cross-realm frame", envsB)
	if got.actor != 42 || string(got.payload) != "req" {
		t.Fatalf("request frame = %+v", got)
	}
	if err := b.InternRoute(urlA); err != nil {
		t.Fatal(err)
	}
	if !b.Send(realmA, 11, 2, []byte("resp")) {
		t.Fatal("reply to learned realm returned false")
	}
	reply := waitChan(t, "reply at origin", envsA)
	if reply.actor != 2 || string(reply.payload) != "resp" {
		t.Fatalf("reply frame = %+v", reply)
	}
}
