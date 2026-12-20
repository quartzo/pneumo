package tower

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	"pneumo/pkg/registry"
	"pneumo/pkg/transport"
)

func startRealmNode(t *testing.T, alias, redisURL string, seeds []string, nodeInstance uint64) (*Tower, *transport.Redis) {
	t.Helper()
	cfg, err := ParseConfig(fmt.Sprintf(`node_id = %q
redis_url = %q
metrics_addr = "127.0.0.1:0"
discovery_seeds = %q
`, alias, redisURL, seeds))
	if err != nil {
		t.Fatalf("ParseConfig %s: %v", alias, err)
	}
	realm, err := transport.RedisRealmFromIdentity(cfg.RedisIdentity)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURL, Identity: cfg.RedisIdentity, Realm: realm,
		NodeInstance: nodeInstance, NodeAlias: alias, Seeds: seeds, Logger: quietLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := tr.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	rt := actor.NewRuntime(realm, nodeInstance, alias, tr, actor.NoopMetrics{})
	reg := registry.NewService(rt)
	t.Cleanup(reg.Close)
	rt.SetNameRegistry(reg)
	tw, err := New(Options{Config: cfg, Runtime: rt, Bus: observability.NewEventBus(), Logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := tw.Boot(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tw.Shutdown)
	return tw, tr
}

func TestDirectoryActorFullStateDiscovery(t *testing.T) {
	mrA, mrB := miniredis.RunT(t), miniredis.RunT(t)
	urlA, urlB := "redis://"+mrA.Addr(), "redis://"+mrB.Addr()
	realmA, _ := transport.DefaultRedisRealm(urlA)
	realmB, _ := transport.DefaultRedisRealm(urlB)

	// Only A knows B as a seed. B must learn A from the full DirectoryState
	// pushed by A and reply/propagate back without any configured peer.
	_, trA := startRealmNode(t, "node-a", urlA, []string{urlB}, 101)
	_, trB := startRealmNode(t, "node-b", urlB, nil, 202)

	waitFor(t, "A learns B via directory gossip", func() bool {
		for _, realm := range trA.KnownRealms() {
			if realm == realmB {
				return true
			}
		}
		return false
	})
	waitFor(t, "B learns A from A's DirectoryState", func() bool {
		for _, realm := range trB.KnownRealms() {
			if realm == realmA {
				return true
			}
		}
		return false
	})
	time.Sleep(20 * time.Millisecond)
}
