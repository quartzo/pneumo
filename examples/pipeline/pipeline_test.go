package pipeline

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"pneumo/pkg/actor"
	"pneumo/pkg/observability"
	pipelinepb "pneumo/pkg/pb/pipeline"
	"pneumo/pkg/registry"
	"pneumo/pkg/tower"
	"pneumo/pkg/transport"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func askCompleted(t *testing.T, rt *actor.Runtime, target actor.Target, want uint64) (received, completed uint64) {
	t.Helper()
	replyID := rt.NextActorID()
	replyMB := rt.NewMailbox("stats-reply", rt.Epoch())
	rt.RegisterLocal(replyID, "", "stats-reply", replyMB, actor.StateRunning)
	defer func() {
		replyMB.Close()
		rt.RemoveLocal(replyID, "test")
	}()
	agg := pipelinepb.NewAggregatorRef(target)
	deadline := time.Now().Add(6 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		agg.TellSnapshot(&pipelinepb.StatsRequest{
			ReplyRealm: rt.Realm(),
			ReplyNode:  rt.NodeInstance(),
			ReplyActor: uint64(replyID),
		})
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		msg, err := replyMB.Dequeue(ctx)
		cancel()
		if err == nil {
			snap, ok := msg.Payload.(*pipelinepb.StatsSnapshot)
			if !ok {
				lastErr = fmt.Errorf("unexpected stats reply %T", msg.Payload)
				continue
			}
			received, completed = snap.GetReceived(), snap.GetCompleted()
			if completed >= want {
				return received, completed
			}
		} else {
			lastErr = err
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("aggregator completed=%d received=%d, want >= %d (last error: %v)", completed, received, want, lastErr)
	return received, completed
}

func TestPipelineMonolithConfigRunsSameActorsAndRestartsWorkers(t *testing.T) {
	cfg, err := tower.LoadConfig("pneumo.monolith.toml")
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	rt := actor.NewRuntime(1, 1042, cfg.NodeID, nil, actor.NoopMetrics{})
	nameRegistry := registry.NewService(rt)
	defer nameRegistry.Close()
	rt.SetNameRegistry(nameRegistry)
	tw, err := tower.New(tower.Options{
		Config:    cfg,
		Runtime:   rt,
		Bus:       observability.NewEventBus(),
		Factories: Factories(),
		Logger:    quietLogger(),
	})
	if err != nil {
		t.Fatalf("tower.New: %v", err)
	}
	if err := tw.Boot(context.Background()); err != nil {
		t.Fatalf("Boot: %v", err)
	}
	defer tw.Shutdown()

	// 120 tasks, panic at indices 17, 34, 51, 68, 85, 102, 119: seven lost
	// tasks, 113 completed results.
	received, completed := askCompleted(t, rt, rt.NameTarget("aggregator"), 113)
	if received != 113 || completed != 113 {
		t.Fatalf("snapshot = received %d completed %d, want 113/113", received, completed)
	}

	restarted := 0
	for _, s := range tw.Snapshot() {
		if s.ActorType == "worker" && s.Restarts > 0 && s.State == "running" {
			restarted++
		}
	}
	if restarted == 0 {
		t.Fatal("no worker restarted after injected panics")
	}
}

func nodeAConfig(redisURL, peerURL string) string {
	return fmt.Sprintf(`node_id = "node-a"
redis_url = %q
metrics_addr = "127.0.0.1:0"
drain_timeout = "2s"
boot_timeout = "8s"

[[peers]]
node_id = "node-b"
redis_url = %q

[[supervisor]]
id = "root"
strategy = "one_for_one"
max_restarts = 10
window = "1m"

[[supervisor]]
id = "ingest"
parent = "root"
order = 30
strategy = "one_for_one"
max_restarts = 10
window = "1m"

[[actor]]
id = "aggregator"
type = "aggregator"
supervisor = "root"
order = 10
instances = 1
node = "node-a"

[actor.params]
summary_interval = "100ms"

[[actor]]
id = "worker"
type = "worker"
depends_on = ["aggregator"]
instances = 3
node = "node-b"

[[actor]]
id = "router"
type = "router"
supervisor = "ingest"
order = 10
depends_on = ["worker"]
instances = 1
node = "node-a"

[[actor]]
id = "source"
type = "source"
supervisor = "ingest"
order = 20
depends_on = ["router"]
instances = 1
node = "node-a"

[actor.params]
burst = 40
interval = "2ms"
panic_every = 0
`, redisURL, peerURL)
}

func nodeBConfig(redisURL, peerURL string) string {
	return fmt.Sprintf(`node_id = "node-b"
redis_url = %q
metrics_addr = "127.0.0.1:0"
drain_timeout = "2s"
boot_timeout = "8s"

[[peers]]
node_id = "node-a"
redis_url = %q

[[supervisor]]
id = "workers"
strategy = "rest_for_one"
max_restarts = 10
window = "1m"

[[actor]]
id = "aggregator"
type = "aggregator"
instances = 1
node = "node-a"

[[actor]]
id = "worker"
type = "worker"
supervisor = "workers"
depends_on = ["aggregator"]
instances = 3
node = "node-b"
`, redisURL, peerURL)
}

func TestPipelineDistributedOverRedisWithSameActors(t *testing.T) {
	mrA := miniredis.RunT(t)
	mrB := miniredis.RunT(t)
	redisURLA := "redis://" + mrA.Addr()
	redisURLB := "redis://" + mrB.Addr()
	cfgA, err := tower.ParseConfig(nodeAConfig(redisURLA, redisURLB))
	if err != nil {
		t.Fatalf("ParseConfig A: %v", err)
	}
	cfgB, err := tower.ParseConfig(nodeBConfig(redisURLB, redisURLA))
	if err != nil {
		t.Fatalf("ParseConfig B: %v", err)
	}
	realmA, err := transport.DefaultRedisRealm(redisURLA)
	if err != nil {
		t.Fatalf("realm A: %v", err)
	}
	realmB, err := transport.DefaultRedisRealm(redisURLB)
	if err != nil {
		t.Fatalf("realm B: %v", err)
	}
	nodeInstA := transport.RandomNodeInstanceID()
	nodeInstB := transport.RandomNodeInstanceID()
	qA, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURLA, Realm: realmA, NodeInstance: nodeInstA, NodeAlias: "node-a",
		Peers: map[string]string{"node-b": redisURLB}, Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("NewRedis A: %v", err)
	}
	qB, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURLB, Realm: realmB, NodeInstance: nodeInstB, NodeAlias: "node-b",
		Peers: map[string]string{"node-a": redisURLA}, Logger: quietLogger(),
	})
	if err != nil {
		t.Fatalf("NewRedis B: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := qA.Start(ctx); err != nil {
		t.Fatalf("Start A: %v", err)
	}
	if err := qB.Start(ctx); err != nil {
		t.Fatalf("Start B: %v", err)
	}
	defer qA.Close()
	defer qB.Close()
	rtA := actor.NewRuntime(realmA, nodeInstA, "node-a", qA, actor.NoopMetrics{})
	rtB := actor.NewRuntime(realmB, nodeInstB, "node-b", qB, actor.NoopMetrics{})
	regA, regB := registry.NewService(rtA), registry.NewService(rtB)
	defer regA.Close()
	defer regB.Close()
	rtA.SetNameRegistry(regA)
	rtB.SetNameRegistry(regB)
	twA, err := tower.New(tower.Options{Config: cfgA, Runtime: rtA, Bus: observability.NewEventBus(), Factories: Factories(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("tower.New A: %v", err)
	}
	twB, err := tower.New(tower.Options{Config: cfgB, Runtime: rtB, Bus: observability.NewEventBus(), Factories: Factories(), Logger: quietLogger()})
	if err != nil {
		t.Fatalf("tower.New B: %v", err)
	}
	t.Cleanup(func() {
		twB.Shutdown()
		twA.Shutdown()
	})

	bootCtx, cancelBoot := context.WithTimeout(ctx, 8*time.Second)
	defer cancelBoot()
	errs := make(chan error, 2)
	go func() { errs <- twA.Boot(bootCtx) }()
	go func() { errs <- twB.Boot(bootCtx) }()
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatalf("distributed Boot: %v", err)
			}
		case <-time.After(9 * time.Second):
			t.Fatal("distributed Boot timed out")
		}
	}

	received, completed := askCompleted(t, rtA, rtA.NameTarget("aggregator"), 40)
	if received != 40 || completed != 40 {
		t.Fatalf("distributed snapshot = received %d completed %d, want 40/40", received, completed)
	}
	for _, s := range twB.Snapshot() {
		if s.ActorType == "worker" && s.State != "running" {
			t.Fatalf("remote worker not running: %+v", s)
		}
	}
	// Stop workers before their remote Aggregator, then stop node-a.
	twB.Shutdown()
	twA.Shutdown()
}
