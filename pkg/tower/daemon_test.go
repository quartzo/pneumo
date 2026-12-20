package tower

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/protobuf/proto"

	"pneumo/pkg/actor"
	nodecontrolpb "pneumo/pkg/pb/nodecontrol"
	"pneumo/pkg/transport"
)

func TestTowerDaemonAuthorizesAdHocNodeLaunch(t *testing.T) {
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	identity, err := transport.DefaultRedisIdentity(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	host := &HostConfig{RedisURL: redisURL, RedisIdentity: identity}
	daemon, err := NewDaemon(host, map[string]actor.Factory{}, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- daemon.Run(ctx) }()
	select {
	case <-daemon.Ready():
	case <-time.After(3 * time.Second):
		t.Fatal("daemon did not become ready")
	}

	nodeTOML := fmt.Sprintf(`node_id = "n1"
redis_url = %q
metrics_addr = "127.0.0.1:0"
boot_timeout = "5s"
`, redisURL)

	callCtx, callCancel := context.WithTimeout(context.Background(), 8*time.Second)
	resp, err := StartNodeAdHoc(callCtx, &Config{RedisURL: redisURL, RedisIdentity: identity}, nodeTOML)
	callCancel()
	if err != nil {
		t.Fatalf("StartNodeAdHoc: %v", err)
	}
	if !resp.GetOk() || resp.GetNodeId() != "n1" || resp.GetNodeInstance() == 0 {
		t.Fatalf("start response = %+v", resp)
	}
	instance := resp.GetNodeInstance()

	nodes, err := ListNodes(context.Background(), redisURL)
	if err != nil || nodes["n1"] != instance {
		t.Fatalf("node directory = %v, %v; want n1=%d", nodes, err, instance)
	}
	tree, err := GetTree(context.Background(), redisURL, "n1")
	if err != nil || tree.GetNodeId() != "n1" {
		t.Fatalf("GetTree = %v, %v", tree, err)
	}

	// A node cannot be launched twice under the same alias.
	dupCtx, dupCancel := context.WithTimeout(context.Background(), 5*time.Second)
	dup, err := StartNodeAdHoc(dupCtx, &Config{RedisURL: redisURL, RedisIdentity: identity}, nodeTOML)
	dupCancel()
	if err != nil {
		t.Fatalf("duplicate StartNodeAdHoc transport error: %v", err)
	}
	if dup.GetOk() {
		t.Fatal("duplicate node launch was accepted")
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	stopped, err := StopNodeAdHoc(stopCtx, redisURL, identity, "n1")
	stopCancel()
	if err != nil || !stopped.GetOk() {
		t.Fatalf("StopNodeAdHoc = %v, %v", stopped, err)
	}
	nodes, err = ListNodes(context.Background(), redisURL)
	if err != nil || nodes["n1"] != 0 {
		t.Fatalf("node n1 still registered after stop: %v, %v", nodes, err)
	}
	stopCtx, stopCancel = context.WithTimeout(context.Background(), 5*time.Second)
	again, err := StopNodeAdHoc(stopCtx, redisURL, identity, "n1")
	stopCancel()
	if err != nil || again.GetOk() {
		t.Fatalf("second stop = %v, %v; want ok=false", again, err)
	}

	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("daemon Run: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("daemon did not stop")
	}
}

func startDaemonForTest(t *testing.T, host *HostConfig) (func(), <-chan error) {
	t.Helper()
	return startDaemonWithFactories(t, host, map[string]actor.Factory{})
}

func startDaemonWithFactories(t *testing.T, host *HostConfig, factories map[string]actor.Factory) (func(), <-chan error) {
	t.Helper()
	daemon, err := NewDaemon(host, factories, quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Run(ctx) }()
	select {
	case <-daemon.Ready():
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("daemon did not become ready")
	}
	stop := func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("daemon Run: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("daemon did not stop")
		}
	}
	return stop, done
}

func controllerStatus(t *testing.T, redisURL, identity, alias string) *nodecontrolpb.NodeStatus {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := ListControllerNodes(ctx, redisURL, identity)
	if err != nil {
		t.Fatalf("ListControllerNodes: %v", err)
	}
	for _, node := range resp.GetNodes() {
		if node.GetNodeId() == alias {
			return node
		}
	}
	return nil
}

func TestTowerDaemonPersistentEnableDisablePolicy(t *testing.T) {
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	hostPath := filepath.Join(t.TempDir(), "tower.toml")
	if err := os.WriteFile(hostPath, []byte(fmt.Sprintf("redis_url = %q\n", redisURL)), 0o600); err != nil {
		t.Fatal(err)
	}
	host, err := LoadHostConfig(hostPath)
	if err != nil {
		t.Fatal(err)
	}
	identity := host.RedisIdentity
	nodeTOML := fmt.Sprintf(`node_id = "n1"
redis_url = %q
metrics_addr = "127.0.0.1:0"
boot_timeout = "5s"
`, redisURL)

	stop, _ := startDaemonForTest(t, host)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, identity, "", nodeTOML, NodePolicy{
		Restart:     nodeRestartAlways,
		MaxRestarts: 3,
		Window:      90 * time.Second,
		Backoff:     2 * time.Second,
		MaxBackoff:  10 * time.Second,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() || !enabled.GetEnabled() || enabled.GetNodeId() != "n1" {
		t.Fatalf("EnableNode = %v, %v", enabled, err)
	}
	status := controllerStatus(t, redisURL, identity, "n1")
	if status == nil || !status.GetRunning() || !status.GetAutoStart() || status.GetNodeInstance() == 0 {
		t.Fatalf("status after enable = %v", status)
	}
	if status.GetRestart() != nodeRestartAlways || status.GetMaxRestarts() != 3 || status.GetState() != nodeStateRunning {
		t.Fatalf("status policy fields after enable = %v", status)
	}
	instance := status.GetNodeInstance()

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	stopped, err := StopNodeAdHoc(stopCtx, redisURL, identity, "n1")
	stopCancel()
	if err != nil || !stopped.GetOk() {
		t.Fatalf("stop = %v, %v", stopped, err)
	}
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || status.GetRunning() || !status.GetAutoStart() || status.GetNodeInstance() != 0 {
		t.Fatalf("status after stop = %v", status)
	}

	// Restarting the Tower re-applies the persisted auto-start policy.
	stop()
	stop, _ = startDaemonForTest(t, host)
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || !status.GetRunning() || !status.GetAutoStart() || status.GetNodeInstance() == 0 {
		t.Fatalf("status after daemon restart = %v", status)
	}
	if status.GetRestart() != nodeRestartAlways || status.GetMaxRestarts() != 3 {
		t.Fatalf("restart policy not persisted across daemon restart: %v", status)
	}
	if status.GetNodeInstance() == instance {
		t.Fatalf("restart reused node_instance %d", instance)
	}

	// Disable with stop_now persists the disabled state.
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	disabled, err := DisableNode(ctx, redisURL, identity, "n1", true)
	cancel()
	if err != nil || !disabled.GetOk() || disabled.GetEnabled() {
		t.Fatalf("DisableNode = %v, %v", disabled, err)
	}
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || status.GetRunning() || status.GetAutoStart() {
		t.Fatalf("status after disable = %v", status)
	}

	// Enabling an already stored node does not need its config again.
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	reenabled, err := EnableNode(ctx, redisURL, identity, "n1", "", false)
	cancel()
	if err != nil || !reenabled.GetOk() || !reenabled.GetEnabled() {
		t.Fatalf("EnableNode stored = %v, %v", reenabled, err)
	}
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || status.GetRunning() || !status.GetAutoStart() {
		t.Fatalf("status after re-enable = %v", status)
	}

	// Disable again and verify the disabled policy survives a full restart.
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	disabled, err = DisableNode(ctx, redisURL, identity, "n1", true)
	cancel()
	if err != nil || !disabled.GetOk() {
		t.Fatalf("second DisableNode = %v, %v", disabled, err)
	}
	stop()
	stop, _ = startDaemonForTest(t, host)
	status = controllerStatus(t, redisURL, identity, "n1")
	if status == nil || status.GetRunning() || status.GetAutoStart() {
		t.Fatalf("status after disabled restart = %v", status)
	}
	stop()
}

func TestActorCanManageNodesThroughTowerController(t *testing.T) {
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	identity, err := transport.DefaultRedisIdentity(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	host := &HostConfig{RedisURL: redisURL, RedisIdentity: identity}
	stopDaemon, _ := startDaemonForTest(t, host)
	defer stopDaemon()

	realm, err := transport.RedisRealmFromIdentity(identity)
	if err != nil {
		t.Fatal(err)
	}
	appInstance := transport.RandomNodeInstanceID()
	appTr, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURL, Identity: identity, Realm: realm,
		NodeInstance: appInstance, NodeAlias: "manager-node",
	})
	if err != nil {
		t.Fatal(err)
	}
	trCtx, trCancel := context.WithCancel(context.Background())
	if err := appTr.Start(trCtx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = appTr.Close()
		trCancel()
	}()
	appRt := actor.NewRuntime(realm, appInstance, "manager-node", appTr, actor.NoopMetrics{})

	mgmtID := appRt.NextActorID()
	mb := appRt.NewMailbox("manager", appRt.Epoch())
	appRt.RegisterLocal(mgmtID, "", "manager", mb, actor.StateStarting)
	appRt.SetLocalState(mgmtID, actor.StateRunning)
	loopCtx, loopCancel := context.WithCancel(context.Background())
	loop := &actor.Loop{
		ActorID: mgmtID, ActorType: "manager", NodeID: "manager-node",
		Mailbox: mb, Metrics: actor.NoopMetrics{}, Reply: appRt.SendReply,
		Handler: actor.HandlerFunc(func(ctx context.Context, msg *actor.Message) (proto.Message, error) {
			req, ok := msg.Payload.(proto.Message)
			if !ok {
				return nil, nil
			}
			return AskController(ctx, appRt, req)
		}),
	}
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		_ = loop.Run(loopCtx)
	}()
	cleanupLoop := func() {
		loopCancel()
		mb.Close()
		<-loopDone
	}
	defer cleanupLoop()

	mgmtTarget := appRt.Target(appRt.LocalRef(mgmtID))
	nodeTOML := fmt.Sprintf(`node_id = "managed-by-actor"
redis_url = %q
metrics_addr = "127.0.0.1:0"
boot_timeout = "5s"
`, redisURL)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	msg, err := actor.Ask(ctx, mgmtTarget, &nodecontrolpb.EnableNodeRequest{ConfigToml: nodeTOML, StartNow: true})
	cancel()
	if err != nil {
		t.Fatalf("actor Ask enable: %v", err)
	}
	enabled, ok := msg.(*nodecontrolpb.PolicyResponse)
	if !ok || !enabled.GetOk() || !enabled.GetEnabled() {
		t.Fatalf("actor enable response = %v", msg)
	}
	status := controllerStatus(t, redisURL, identity, "managed-by-actor")
	if status == nil || !status.GetRunning() || !status.GetAutoStart() {
		t.Fatalf("status after actor enable = %v", status)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	msg, err = actor.Ask(ctx, mgmtTarget, &nodecontrolpb.ListNodeStatusesRequest{})
	cancel()
	if err != nil {
		t.Fatalf("actor Ask status: %v", err)
	}
	list, ok := msg.(*nodecontrolpb.ListNodeStatusesResponse)
	if !ok || len(list.GetNodes()) != 1 || !list.GetNodes()[0].GetRunning() {
		t.Fatalf("actor status response = %v", msg)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	msg, err = actor.Ask(ctx, mgmtTarget, &nodecontrolpb.DisableNodeRequest{NodeId: "managed-by-actor", StopNow: true})
	cancel()
	if err != nil {
		t.Fatalf("actor Ask disable: %v", err)
	}
	disabled, ok := msg.(*nodecontrolpb.PolicyResponse)
	if !ok || !disabled.GetOk() || disabled.GetEnabled() {
		t.Fatalf("actor disable response = %v", msg)
	}
	status = controllerStatus(t, redisURL, identity, "managed-by-actor")
	if status == nil || status.GetRunning() || status.GetAutoStart() {
		t.Fatalf("status after actor disable = %v", status)
	}
}

func TestNodeBackoffDelayExponentialAndCap(t *testing.T) {
	base, max := time.Second, 5*time.Second
	cases := []struct {
		failures int
		want     time.Duration
	}{
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 5 * time.Second},
		{10, 5 * time.Second},
	}
	for _, tc := range cases {
		if got := nodeBackoffDelay(base, max, tc.failures); got != tc.want {
			t.Fatalf("nodeBackoffDelay(%d) = %s, want %s", tc.failures, got, tc.want)
		}
	}
}

func crasherFactories() map[string]actor.Factory {
	return map[string]actor.Factory{
		"crasher": func(actor.BuildContext) (actor.Definition, error) {
			return actor.Definition{
				Handler: actor.HandlerFunc(func(context.Context, *actor.Message) (proto.Message, error) {
					panic("boom")
				}),
			}, nil
		},
	}
}

func crasherNodeTOML(redisURL, alias string) string {
	return fmt.Sprintf(`node_id = %q
redis_url = %q
metrics_addr = "127.0.0.1:0"
boot_timeout = "5s"

[[supervisor]]
id = "root"
strategy = "one_for_one"
max_restarts = 0
window = "30s"

[[actor]]
id = "crasher"
type = "crasher"
supervisor = "root"
`, alias, redisURL)
}

func newClientRuntime(t *testing.T, redisURL, identity string) *actor.Runtime {
	t.Helper()
	realm, err := transport.RedisRealmFromIdentity(identity)
	if err != nil {
		t.Fatal(err)
	}
	instance := transport.RandomNodeInstanceID()
	tr, err := transport.NewRedis(transport.RedisConfig{
		URL: redisURL, Identity: identity, Realm: realm,
		NodeInstance: instance, NodeAlias: "test-client",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := tr.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = tr.Close()
		cancel()
	})
	return actor.NewRuntime(realm, instance, "test-client", tr, actor.NoopMetrics{})
}

func triggerNodeCrash(t *testing.T, rt *actor.Runtime, nodeAlias, actorName string) {
	t.Helper()
	var target actor.Target
	deadline := time.Now().Add(2 * time.Second)
	for target == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		tg, ok := actor.ResolveTarget(ctx, rt.RemoteNameTarget(nodeAlias, actorName))
		cancel()
		if ok {
			target = tg
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("could not resolve %s/%s", nodeAlias, actorName)
		}
		time.Sleep(5 * time.Millisecond)
	}
	actor.Tell(target, &nodecontrolpb.ListNodeStatusesRequest{})
}

func startCrasherDaemon(t *testing.T) (redisURL, identity string, stop func()) {
	t.Helper()
	mr := miniredis.RunT(t)
	redisURL = "redis://" + mr.Addr()
	var err error
	identity, err = transport.DefaultRedisIdentity(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	host := &HostConfig{RedisURL: redisURL, RedisIdentity: identity}
	daemon, err := NewDaemon(host, crasherFactories(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Run(ctx) }()
	select {
	case <-daemon.Ready():
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("daemon did not become ready")
	}
	stop = func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("daemon Run: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("daemon did not stop")
		}
	}
	return redisURL, identity, stop
}

func TestNodeRestartBackoffAndCrashLoop(t *testing.T) {
	redisURL, identity, stopDaemon := startCrasherDaemon(t)
	defer stopDaemon()
	client := newClientRuntime(t, redisURL, identity)
	nodeTOML := crasherNodeTOML(redisURL, "crashy")

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, identity, "", nodeTOML, NodePolicy{
		Restart:     nodeRestartOnFailure,
		MaxRestarts: 2,
		Window:      5 * time.Second,
		Backoff:     150 * time.Millisecond,
		MaxBackoff:  400 * time.Millisecond,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() || !enabled.GetEnabled() {
		t.Fatalf("EnableNodePolicy = %v, %v", enabled, err)
	}

	status := controllerStatus(t, redisURL, identity, "crashy")
	if status == nil || !status.GetRunning() || status.GetState() != nodeStateRunning {
		t.Fatalf("initial status = %v", status)
	}
	first := status.GetNodeInstance()
	if status.GetRestart() != nodeRestartOnFailure || status.GetMaxRestarts() != 2 {
		t.Fatalf("status policy fields = %v", status)
	}

	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "first node failure in backoff", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateBackoff && s.GetConsecutiveFailures() == 1 && !s.GetRunning()
	})
	waitFor(t, "first automatic restart", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetNodeInstance() != first && s.GetRestarts() == 1
	})

	second := controllerStatus(t, redisURL, identity, "crashy").GetNodeInstance()
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "second node failure in backoff", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateBackoff && s.GetConsecutiveFailures() == 2 && !s.GetRunning()
	})
	waitFor(t, "second automatic restart", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetNodeInstance() != second && s.GetRestarts() == 2
	})

	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "crash loop", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateCrashLoop && s.GetConsecutiveFailures() == 3 && !s.GetRunning()
	})
	time.Sleep(300 * time.Millisecond)
	status = controllerStatus(t, redisURL, identity, "crashy")
	if status == nil || status.GetRunning() || status.GetState() != nodeStateCrashLoop || status.GetNextRestartInMs() != 0 {
		t.Fatalf("crash_loop status changed = %v", status)
	}

	// Manual start resets the consecutive failure counter and leaves crash_loop.
	startCtx, startCancel := context.WithTimeout(context.Background(), 8*time.Second)
	started, err := StartNode(startCtx, redisURL, identity, "crashy")
	startCancel()
	if err != nil || !started.GetOk() {
		t.Fatalf("StartNode after crash_loop = %v, %v", started, err)
	}
	status = controllerStatus(t, redisURL, identity, "crashy")
	if status == nil || !status.GetRunning() || status.GetState() != nodeStateRunning || status.GetConsecutiveFailures() != 0 {
		t.Fatalf("status after manual start = %v", status)
	}
}

func TestNodeRestartStabilityWindowResetsFailures(t *testing.T) {
	redisURL, identity, stopDaemon := startCrasherDaemon(t)
	defer stopDaemon()
	client := newClientRuntime(t, redisURL, identity)
	nodeTOML := crasherNodeTOML(redisURL, "crashy")

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, identity, "", nodeTOML, NodePolicy{
		Restart:     nodeRestartOnFailure,
		MaxRestarts: 1,
		Window:      120 * time.Millisecond,
		Backoff:     40 * time.Millisecond,
		MaxBackoff:  100 * time.Millisecond,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() {
		t.Fatalf("EnableNodePolicy = %v, %v", enabled, err)
	}
	first := controllerStatus(t, redisURL, identity, "crashy").GetNodeInstance()
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "first restart", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetNodeInstance() != first
	})
	waitFor(t, "failure counter reset after stable window", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetConsecutiveFailures() == 0
	})
	second := controllerStatus(t, redisURL, identity, "crashy").GetNodeInstance()
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "restart allowed again after reset", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && (s.GetState() == nodeStateBackoff || s.GetState() == nodeStateRunning)
	})
	waitFor(t, "second restart after reset", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning() && s.GetNodeInstance() != second && s.GetState() == nodeStateRunning
	})
}

func TestNodeRestartNeverAndStopCancelsPendingRestart(t *testing.T) {
	redisURL, identity, stopDaemon := startCrasherDaemon(t)
	defer stopDaemon()
	client := newClientRuntime(t, redisURL, identity)
	nodeTOML := crasherNodeTOML(redisURL, "crashy")

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, identity, "", nodeTOML, NodePolicy{
		Restart: nodeRestartNever,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() {
		t.Fatalf("EnableNodePolicy = %v, %v", enabled, err)
	}
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "failed state with restart never", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateFailed && !s.GetRunning()
	})
	time.Sleep(120 * time.Millisecond)
	if s := controllerStatus(t, redisURL, identity, "crashy"); s == nil || s.GetState() != nodeStateFailed || s.GetRunning() {
		t.Fatalf("restart=never node changed state = %v", s)
	}

	// Switch to on_failure and stop the node while it is in backoff; the
	// pending restart must be canceled.
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err = EnableNodePolicy(ctx, redisURL, identity, "crashy", "", NodePolicy{
		Restart:    nodeRestartOnFailure,
		Backoff:    150 * time.Millisecond,
		MaxBackoff: 300 * time.Millisecond,
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() {
		t.Fatalf("re-enable = %v, %v", enabled, err)
	}
	waitFor(t, "node running again", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetRunning()
	})
	triggerNodeCrash(t, client, "crashy", "crasher")
	waitFor(t, "backoff pending", func() bool {
		s := controllerStatus(t, redisURL, identity, "crashy")
		return s != nil && s.GetState() == nodeStateBackoff
	})
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	stopped, err := StopNodeAdHoc(stopCtx, redisURL, identity, "crashy")
	stopCancel()
	if err != nil || !stopped.GetOk() {
		t.Fatalf("StopNodeAdHoc in backoff = %v, %v", stopped, err)
	}
	time.Sleep(300 * time.Millisecond)
	if s := controllerStatus(t, redisURL, identity, "crashy"); s == nil || s.GetRunning() || s.GetState() != nodeStateStopped {
		t.Fatalf("status after canceled backoff = %v", s)
	}
}

func probeFactories(built chan<- actor.BuildContext) map[string]actor.Factory {
	return map[string]actor.Factory{
		"envprobe": func(bc actor.BuildContext) (actor.Definition, error) {
			built <- bc
			return actor.Definition{
				Handler: actor.HandlerFunc(func(context.Context, *actor.Message) (proto.Message, error) {
					return nil, nil
				}),
			}, nil
		},
	}
}

func probeNodeTOML(redisURL, alias, workDir string, env map[string]string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "node_id = %q\nredis_url = %q\nmetrics_addr = \"127.0.0.1:0\"\nboot_timeout = \"5s\"\n", alias, redisURL)
	if workDir != "" {
		fmt.Fprintf(&b, "work_dir = %q\n", workDir)
	}
	if len(env) > 0 {
		b.WriteString("\n[env]\n")
		keys := make([]string, 0, len(env))
		for k := range env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(&b, "%s = %q\n", k, env[k])
		}
	}
	b.WriteString(`
[[supervisor]]
id = "root"
strategy = "one_for_one"
max_restarts = 5
window = "30s"

[[actor]]
id = "probe"
type = "envprobe"
supervisor = "root"
`)
	return b.String()
}

func waitBuildContext(t *testing.T, built <-chan actor.BuildContext) actor.BuildContext {
	t.Helper()
	select {
	case bc := <-built:
		return bc
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for actor BuildContext")
		return actor.BuildContext{}
	}
}

func TestNodeWorkDirAndEnvFromConfigAndAdHocOverrides(t *testing.T) {
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	identity, err := transport.DefaultRedisIdentity(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	built := make(chan actor.BuildContext, 4)
	stop, _ := startDaemonWithFactories(t, &HostConfig{RedisURL: redisURL, RedisIdentity: identity}, probeFactories(built))
	defer stop()

	t.Setenv("PNEUMO_TEST_INHERITED", "from-process")
	dirConfig, dirOverride := t.TempDir(), t.TempDir()
	nodeTOML := probeNodeTOML(redisURL, "probey", dirConfig, map[string]string{
		"FROM_CONFIG": "yes",
		"SHARED":      "config",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	resp, err := StartNodeAdHocWithOptions(ctx, &Config{RedisURL: redisURL, RedisIdentity: identity}, nodeTOML, NodeLaunchOptions{
		WorkDir: dirOverride,
		Env: map[string]string{
			"FROM_REQUEST": "yes",
			"SHARED":       "request",
		},
	})
	cancel()
	if err != nil || !resp.GetOk() {
		t.Fatalf("StartNodeAdHocWithOptions = %v, %v", resp, err)
	}
	bc := waitBuildContext(t, built)
	if bc.WorkDir != dirOverride {
		t.Fatalf("BuildContext.WorkDir = %q, want %q", bc.WorkDir, dirOverride)
	}
	wantEnv := map[string]string{
		"FROM_CONFIG":           "yes",
		"FROM_REQUEST":          "yes",
		"SHARED":                "request",
		"PNEUMO_TEST_INHERITED": "from-process",
	}
	for key, want := range wantEnv {
		if got := bc.Env[key]; got != want {
			t.Fatalf("BuildContext.Env[%q] = %q, want %q", key, got, want)
		}
	}

	// Without overrides the node TOML work_dir and [env] are used.
	ctx, cancel = context.WithTimeout(context.Background(), 8*time.Second)
	resp, err = StartNodeAdHocWithOptions(ctx, &Config{RedisURL: redisURL, RedisIdentity: identity},
		strings.Replace(nodeTOML, `node_id = "probey"`, `node_id = "probey2"`, 1), NodeLaunchOptions{})
	cancel()
	if err != nil || !resp.GetOk() {
		t.Fatalf("StartNodeAdHocWithOptions config-only = %v, %v", resp, err)
	}
	bc = waitBuildContext(t, built)
	if bc.WorkDir != dirConfig {
		t.Fatalf("BuildContext.WorkDir = %q, want %q", bc.WorkDir, dirConfig)
	}
	if bc.Env["FROM_CONFIG"] != "yes" || bc.Env["SHARED"] != "config" {
		t.Fatalf("BuildContext.Env config-only = %v", bc.Env)
	}
}

func TestNodeWorkDirAndEnvPolicyPersistence(t *testing.T) {
	mr := miniredis.RunT(t)
	redisURL := "redis://" + mr.Addr()
	hostPath := filepath.Join(t.TempDir(), "tower.toml")
	if err := os.WriteFile(hostPath, []byte(fmt.Sprintf("redis_url = %q\n", redisURL)), 0o600); err != nil {
		t.Fatal(err)
	}
	host, err := LoadHostConfig(hostPath)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	nodeTOML := probeNodeTOML(redisURL, "persisted", "", nil)

	built := make(chan actor.BuildContext, 4)
	stop, _ := startDaemonWithFactories(t, host, probeFactories(built))
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	enabled, err := EnableNodePolicy(ctx, redisURL, host.RedisIdentity, "", nodeTOML, NodePolicy{
		WorkDir: dir,
		Env:     map[string]string{"PERSISTED_ENV": "one", "SECOND_ENV": "two"},
	}, true)
	cancel()
	if err != nil || !enabled.GetOk() {
		t.Fatalf("EnableNodePolicy = %v, %v", enabled, err)
	}
	bc := waitBuildContext(t, built)
	if bc.WorkDir != dir || bc.Env["PERSISTED_ENV"] != "one" || bc.Env["SECOND_ENV"] != "two" {
		t.Fatalf("first BuildContext = workdir %q env %v", bc.WorkDir, bc.Env)
	}

	stop()
	host2, err := LoadHostConfig(hostPath)
	if err != nil {
		t.Fatal(err)
	}
	built2 := make(chan actor.BuildContext, 4)
	stop2, _ := startDaemonWithFactories(t, host2, probeFactories(built2))
	defer stop2()
	bc2 := waitBuildContext(t, built2)
	if bc2.WorkDir != dir || bc2.Env["PERSISTED_ENV"] != "one" || bc2.Env["SECOND_ENV"] != "two" {
		t.Fatalf("persisted BuildContext = workdir %q env %v", bc2.WorkDir, bc2.Env)
	}
}

func TestNodeWorkDirMustExist(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	_, err := ParseConfig(fmt.Sprintf(`node_id = "n"
redis_url = "redis://127.0.0.1:6379"
metrics_addr = "127.0.0.1:0"
work_dir = %q
`, missing))
	if err == nil {
		t.Fatal("ParseConfig accepted a nonexistent work_dir")
	}
}
